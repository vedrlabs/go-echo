package go_echo

import (
	"fmt"
	"net"
	"sync"
	"sync/atomic"
)

// Server 同端口或分端口同时监听 TCP + UDP 的 echo 服务端（一服务多客户端）。
// TCP login 成功后按 orgID 建连接表，可用 SendTCP* 按 orgID 主动推送。
type Server struct {
	tcpPort int
	udpPort int

	handler ServerHandler

	ln  net.Listener
	udp *net.UDPConn

	mu      sync.Mutex
	started bool
	closed  atomic.Bool
	wg      sync.WaitGroup

	peersMu sync.RWMutex
	peers   map[byte]*Peer // orgID -> 已 login 的 TCP peer
}

// NewServer 创建服务端。监听 0.0.0.0；tcpPort 与 udpPort 相同即为同端口双协议。
func NewServer(tcpPort, udpPort int) *Server {
	return &Server{
		tcpPort: tcpPort,
		udpPort: udpPort,
		peers:   make(map[byte]*Peer),
	}
}

// SetHandler 设置服务端业务回调，Start 前设置。
func (s *Server) SetHandler(h ServerHandler) {
	s.handler = h
}

// Start 非阻塞启动 TCP Accept 与 UDP 读循环。
func (s *Server) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return nil
	}
	if s.handler == nil {
		return ErrNoHandler
	}

	ln, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", s.tcpPort))
	if err != nil {
		return err
	}
	udpAddr, err := net.ResolveUDPAddr("udp", fmt.Sprintf("0.0.0.0:%d", s.udpPort))
	if err != nil {
		_ = ln.Close()
		return err
	}
	udp, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		_ = ln.Close()
		return err
	}

	s.ln = ln
	s.udp = udp
	s.closed.Store(false)
	s.started = true

	s.wg.Add(2)
	go s.acceptLoop()
	go s.udpLoop()
	return nil
}

// Close 停止监听并等待后台循环结束。
func (s *Server) Close() error {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return nil
	}
	s.closed.Store(true)
	ln, udp := s.ln, s.udp
	s.ln, s.udp = nil, nil
	s.started = false
	s.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}
	if udp != nil {
		_ = udp.Close()
	}
	s.wg.Wait()

	s.peersMu.Lock()
	s.peers = make(map[byte]*Peer)
	s.peersMu.Unlock()
	return nil
}

// SendTCPReq 向已 login 的 orgID 对应 TCP 连接发送请求。
func (s *Server) SendTCPReq(orgID byte, res []byte, needReply bool, v any) error {
	p, err := s.peerOf(orgID)
	if err != nil {
		return err
	}
	return p.SendTCPReq(orgID, res, needReply, v)
}

// SendTCPResp 向已 login 的 orgID 对应 TCP 连接发送应答。
func (s *Server) SendTCPResp(orgID byte, res []byte, seq uint16, v any) error {
	p, err := s.peerOf(orgID)
	if err != nil {
		return err
	}
	return p.SendTCPResp(orgID, res, seq, v)
}

// SendTCPFrame 向已 login 的 orgID 对应 TCP 连接发送 Frame。
func (s *Server) SendTCPFrame(orgID byte, f *Frame) error {
	p, err := s.peerOf(orgID)
	if err != nil {
		return err
	}
	return p.SendTCPFrame(f)
}

func (s *Server) peerOf(orgID byte) (*Peer, error) {
	s.peersMu.RLock()
	p := s.peers[orgID]
	s.peersMu.RUnlock()
	if p == nil {
		return nil, ErrOrgOffline
	}
	return p, nil
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	ln := s.ln
	udp := s.udp
	for {
		conn, err := ln.Accept()
		if err != nil {
			if s.closed.Load() {
				return
			}
			if s.handler != nil {
				_ = s.handler.OnError(&Peer{}, err)
			}
			continue
		}
		p := &Peer{tcp: conn, udp: udp}
		if s.handler != nil {
			s.handler.OnTCPConnect(p)
		}
		s.wg.Add(1)
		go s.serveTCP(p)
	}
}

func (s *Server) serveTCP(p *Peer) {
	defer s.wg.Done()
	defer func() {
		s.unbindPeer(p)
		_ = p.tcp.Close()
		if s.handler != nil {
			s.handler.OnDisconnect(p)
		}
	}()

	f := New()
	for {
		if s.closed.Load() {
			return
		}
		err := f.DecodeReader(p.tcp)
		if err != nil {
			if s.closed.Load() {
				return
			}
			if s.handler != nil && s.handler.OnError(p, err) {
				return
			}
			continue
		}

		if isLoginReq(f) {
			if !s.handleLogin(p, f) {
				return // 拒绝或非法 login：断开
			}
			continue
		}
		// 业务禁止使用 login
		if _, res, _ := f.Message(); string(res) == ResLogin {
			if s.handler != nil {
				_ = s.handler.OnError(p, ErrBadLogin)
			}
			return
		}
		dispatchFrame(s.handler, p, f, true)
	}
}

// handleLogin 处理内置 login。返回 false 表示应断开连接。
func (s *Server) handleLogin(p *Peer, f *Frame) bool {
	orgID, _, data := f.Message()
	if len(data) != 0 || !f.IsReq() {
		if s.handler != nil {
			_ = s.handler.OnError(p, ErrBadLogin)
		}
		_ = s.writeLoginResp(p, orgID, f.Seq(), LoginCodeFail)
		return false
	}
	seq := f.Seq()

	if s.handler == nil || !s.handler.OnLogin(p, orgID) {
		// 拒绝：回 500，不入表，随后断开 TCP。
		_ = s.writeLoginResp(p, orgID, seq, LoginCodeFail)
		return false
	}

	// 顶号绑定
	s.peersMu.Lock()
	old := s.peers[orgID]
	p.orgID = orgID
	p.bound = true
	s.peers[orgID] = p
	s.peersMu.Unlock()

	if old != nil && old != p && old.tcp != nil {
		_ = old.tcp.Close() // 旧连接退出时 unbindPeer 不会误删新 peer
	}

	if err := s.writeLoginResp(p, orgID, seq, LoginCodeOK); err != nil {
		return false
	}
	return true
}

func (s *Server) writeLoginResp(p *Peer, orgID byte, seq uint16, code int) error {
	raw, err := encodeLoginResp(orgID, seq, code)
	if err != nil {
		return err
	}
	return p.writeTCP(raw)
}

func (s *Server) unbindPeer(p *Peer) {
	if p == nil || !p.bound {
		return
	}
	s.peersMu.Lock()
	if s.peers[p.orgID] == p {
		delete(s.peers, p.orgID)
	}
	p.bound = false
	s.peersMu.Unlock()
}

func (s *Server) orgOnline(orgID byte) bool {
	s.peersMu.Lock()
	defer s.peersMu.Unlock()
	return s.peers[orgID] != nil
}

func (s *Server) udpLoop() {
	defer s.wg.Done()
	udp := s.udp
	buf := make([]byte, maxDataLen+maxResLen+64)
	f := New()
	for {
		if s.closed.Load() {
			return
		}
		n, addr, err := udp.ReadFromUDP(buf)
		if err != nil {
			if s.closed.Load() {
				return
			}
			p := &Peer{udp: udp}
			if s.handler != nil {
				_ = s.handler.OnError(p, err)
			}
			continue
		}
		p := &Peer{udp: udp, udpTo: addr}
		if err := f.Decode(buf[:n]); err != nil {
			if s.handler != nil {
				_ = s.handler.OnError(p, err)
			}
			continue
		}
		orgID, res, _ := f.Message()
		if string(res) == ResLogin {
			// UDP 不接受 login
			if s.handler != nil {
				_ = s.handler.OnError(p, ErrBadLogin)
			}
			continue
		}
		// 仅已 TCP login 的 org 可走 UDP 业务
		if !s.orgOnline(orgID) {
			continue
		}
		dispatchFrame(s.handler, p, f, false)
	}
}
