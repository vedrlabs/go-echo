package go_echo

import (
	"encoding/json"
	"errors"
	"net"
	"sync"
)

var (
	ErrNotTCP      = errors.New("echo peer: tcp not available")
	ErrNotUDP      = errors.New("echo peer: udp not available")
	ErrNoHandler   = errors.New("echo: handler not set")
	ErrNilPeer     = errors.New("echo peer: nil")
	ErrReservedRes = errors.New("echo: res is reserved (login)")
	ErrOrgOffline  = errors.New("echo server: org not online")
	ErrBadLogin    = errors.New("echo server: bad login frame")
)

// Peer 表示一个可发送的对端视图（TCP 连接和/或 UDP 地址）。
type Peer struct {
	tcp     net.Conn
	udp     net.PacketConn
	udpTo   net.Addr
	writeMu sync.Mutex

	orgID byte // login 绑定后的组织 ID（仅服务端 TCP 连接表使用）
	bound bool // 是否已 login 绑定
}

// RemoteAddr 返回对端地址：优先 TCP，否则 UDP 目标地址。
func (p *Peer) RemoteAddr() net.Addr {
	if p == nil {
		return nil
	}
	if p.tcp != nil {
		return p.tcp.RemoteAddr()
	}
	return p.udpTo
}

// OrgID 返回 login 绑定的组织 ID；未绑定则 ok=false。
func (p *Peer) OrgID() (orgID byte, ok bool) {
	if p == nil || !p.bound {
		return 0, false
	}
	return p.orgID, true
}

// SendTCPReq 经 TCP 发送请求（内部临时 New Frame 编码）。
func (p *Peer) SendTCPReq(orgID byte, res []byte, needReply bool, v any) error {
	if err := checkBusinessRes(res); err != nil {
		return err
	}
	raw, err := encodeReq(orgID, res, needReply, v)
	if err != nil {
		return err
	}
	return p.writeTCP(raw)
}

// SendTCPResp 经 TCP 发送应答，seq 由调用方传入（通常来自回调）。
func (p *Peer) SendTCPResp(orgID byte, res []byte, seq uint16, v any) error {
	if err := checkBusinessRes(res); err != nil {
		return err
	}
	raw, err := encodeResp(orgID, res, seq, v)
	if err != nil {
		return err
	}
	return p.writeTCP(raw)
}

// SendUDPReq 经 UDP 发送请求。
func (p *Peer) SendUDPReq(orgID byte, res []byte, needReply bool, v any) error {
	if err := checkBusinessRes(res); err != nil {
		return err
	}
	raw, err := encodeReq(orgID, res, needReply, v)
	if err != nil {
		return err
	}
	return p.writeUDP(raw)
}

// SendUDPResp 经 UDP 发送应答。
func (p *Peer) SendUDPResp(orgID byte, res []byte, seq uint16, v any) error {
	if err := checkBusinessRes(res); err != nil {
		return err
	}
	raw, err := encodeResp(orgID, res, seq, v)
	if err != nil {
		return err
	}
	return p.writeUDP(raw)
}

// SendTCPFrame 经 TCP 发送已填好的 Frame（调用 Encode）。
func (p *Peer) SendTCPFrame(f *Frame) error {
	if f == nil {
		return ErrNilFrame
	}
	if _, res, _ := f.Message(); checkBusinessRes(res) != nil {
		return ErrReservedRes
	}
	raw, err := f.Encode()
	if err != nil {
		return err
	}
	return p.writeTCP(raw)
}

// SendUDPFrame 经 UDP 发送已填好的 Frame（调用 Encode）。
func (p *Peer) SendUDPFrame(f *Frame) error {
	if f == nil {
		return ErrNilFrame
	}
	if _, res, _ := f.Message(); checkBusinessRes(res) != nil {
		return ErrReservedRes
	}
	raw, err := f.Encode()
	if err != nil {
		return err
	}
	return p.writeUDP(raw)
}

func (p *Peer) writeTCP(raw []byte) error {
	if p == nil {
		return ErrNilPeer
	}
	if p.tcp == nil {
		return ErrNotTCP
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	_, err := p.tcp.Write(raw)
	return err
}

func (p *Peer) writeUDP(raw []byte) error {
	if p == nil {
		return ErrNilPeer
	}
	if p.udp == nil || p.udpTo == nil {
		return ErrNotUDP
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	_, err := p.udp.WriteTo(raw, p.udpTo)
	return err
}

func encodeReq(orgID byte, res []byte, needReply bool, v any) ([]byte, error) {
	f := New()
	f.AsReq(needReply)
	if err := f.MarshalDataBytes(orgID, res, v); err != nil {
		return nil, err
	}
	return f.Encode()
}

func encodeResp(orgID byte, res []byte, seq uint16, v any) ([]byte, error) {
	f := New()
	f.AsResp(seq)
	if err := f.MarshalDataBytes(orgID, res, v); err != nil {
		return nil, err
	}
	return f.Encode()
}

func encodeLoginReq(orgID byte) ([]byte, error) {
	f := New()
	f.AsReq(true)
	f.BindMessage(orgID, resLoginBytes, nil)
	return f.Encode()
}

func encodeLoginResp(orgID byte, seq uint16, code int) ([]byte, error) {
	f := New()
	f.AsResp(seq)
	if err := f.MarshalDataBytes(orgID, resLoginBytes, code); err != nil {
		return nil, err
	}
	return f.Encode()
}

// parseLoginCode 解析 login 应答 data（JSON 数字功能码）。
func parseLoginCode(data []byte) (code int, ok bool) {
	if err := json.Unmarshal(data, &code); err != nil {
		return 0, false
	}
	return code, true
}

func checkBusinessRes(res []byte) error {
	if string(res) == ResLogin {
		return ErrReservedRes
	}
	return nil
}

func isLoginReq(f *Frame) bool {
	if f == nil || !f.IsReq() {
		return false
	}
	_, res, data := f.Message()
	return string(res) == ResLogin && len(data) == 0
}

func isLoginResp(f *Frame) bool {
	if f == nil || f.IsReq() {
		return false
	}
	_, res, _ := f.Message()
	return string(res) == ResLogin
}
