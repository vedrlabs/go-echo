package go_echo

import (
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const defaultReconnectDelay = time.Second

// Client 同时持有到服务端的 TCP 与 UDP 双通道。
// UDP 仅在收到服务端 login 应答后才打开；login 被拒（TCP 被关）时不会发 UDP。
type Client struct {
	host    string
	tcpPort int
	udpPort int
	orgID   byte

	handler ClientHandler

	mu             sync.Mutex
	peer           *Peer
	tcp            net.Conn
	udp            *net.UDPConn
	udpTo          *net.UDPAddr
	started        bool
	closed         atomic.Bool
	wg             sync.WaitGroup
	reconnectDelay time.Duration
}

// NewClient 创建客户端。host 为服务端地址；tcpPort/udpPort 为服务端端口（可相同）。
// orgID 为客户端组织 ID；TCP 连上（含重连）后库自动发送 res=login 的请求。
func NewClient(host string, tcpPort, udpPort int, orgID byte) *Client {
	return &Client{
		host:           host,
		tcpPort:        tcpPort,
		udpPort:        udpPort,
		orgID:          orgID,
		reconnectDelay: defaultReconnectDelay,
	}
}

// SetHandler 设置客户端业务回调，Start 前设置。
func (c *Client) SetHandler(h ClientHandler) {
	c.handler = h
}

// SetReconnectDelay 设置 OnError 返回 true 后的自动重连间隔。
func (c *Client) SetReconnectDelay(d time.Duration) {
	if d > 0 {
		c.reconnectDelay = d
	}
}

// Start 非阻塞启动：拨号 TCP 并启动读写循环；UDP 在 login 成功后再开。
func (c *Client) Start() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started {
		return nil
	}
	if c.handler == nil {
		return ErrNoHandler
	}
	c.closed.Store(false)
	if err := c.dialLocked(); err != nil {
		return err
	}
	c.started = true
	c.wg.Add(2)
	go c.tcpLoop()
	go c.udpLoop()
	return nil
}

// Close 关闭客户端并停止重连。
func (c *Client) Close() error {
	c.closed.Store(true)
	c.mu.Lock()
	c.started = false
	c.closeConnLocked()
	c.mu.Unlock()
	c.wg.Wait()
	return nil
}

// Peer 返回当前对端视图（可能在重连期间短暂为旧值）；发送请优先用回调里的 peer。
func (c *Client) Peer() *Peer {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peer
}

func (c *Client) dialLocked() error {
	tcpAddr := fmt.Sprintf("%s:%d", c.host, c.tcpPort)
	tcp, err := net.Dial("tcp", tcpAddr)
	if err != nil {
		return err
	}
	c.tcp = tcp
	c.udp = nil
	c.udpTo = nil
	c.peer = &Peer{tcp: tcp} // login 成功前无 UDP，SendUDP* 返回 ErrNotUDP
	if c.handler != nil {
		c.handler.OnTCPConnect(c.peer)
	}
	// 自动 login（needReply=true，data 为空）
	raw, err := encodeLoginReq(c.orgID)
	if err != nil {
		_ = tcp.Close()
		c.tcp, c.peer = nil, nil
		return err
	}
	if _, err := tcp.Write(raw); err != nil {
		_ = tcp.Close()
		c.tcp, c.peer = nil, nil
		return err
	}
	return nil
}

// openUDPLocked 在收到 login 应答后打开 UDP（调用方须持有 c.mu）。
func (c *Client) openUDPLocked() error {
	if c.udp != nil {
		return nil
	}
	udpTo, err := net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", c.host, c.udpPort))
	if err != nil {
		return err
	}
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		return err
	}
	c.udp = udp
	c.udpTo = udpTo
	if c.peer != nil {
		c.peer.udp = udp
		c.peer.udpTo = udpTo
	}
	return nil
}

func (c *Client) closeConnLocked() {
	if c.tcp != nil {
		_ = c.tcp.Close()
		c.tcp = nil
	}
	if c.udp != nil {
		_ = c.udp.Close()
		c.udp = nil
	}
	c.udpTo = nil
	c.peer = nil
}

func (c *Client) tcpLoop() {
	defer c.wg.Done()
	f := New()
	for {
		if c.closed.Load() {
			return
		}
		c.mu.Lock()
		p := c.peer
		tcp := c.tcp
		c.mu.Unlock()
		if tcp == nil || p == nil {
			if !c.reconnect() {
				return
			}
			continue
		}

		err := f.DecodeReader(tcp)
		if err != nil {
			if c.closed.Load() {
				return
			}
			needRe := c.handler != nil && c.handler.OnError(p, err)
			if needRe {
				c.dropTCP(p)
				if !c.reconnect() {
					return
				}
			}
			continue
		}
		if isLoginResp(f) {
			_, _, data := f.Message()
			code, ok := parseLoginCode(data)
			if ok && code == LoginCodeOK {
				c.mu.Lock()
				err := c.openUDPLocked()
				p = c.peer
				c.mu.Unlock()
				if err != nil {
					if c.handler != nil && c.handler.OnError(p, err) {
						c.dropTCP(p)
						if !c.reconnect() {
							return
						}
					}
					continue
				}
			}
			dispatchFrame(c.handler, p, f, true)
			// 500 或非法功能码：服务端会断连；此处不再开 UDP
			continue
		}
		dispatchFrame(c.handler, p, f, true)
	}
}

func (c *Client) udpLoop() {
	defer c.wg.Done()
	buf := make([]byte, maxDataLen+maxResLen+64)
	f := New()
	for {
		if c.closed.Load() {
			return
		}
		c.mu.Lock()
		udp := c.udp
		p := c.peer
		c.mu.Unlock()
		if udp == nil || p == nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		n, _, err := udp.ReadFromUDP(buf)
		if err != nil {
			if c.closed.Load() {
				return
			}
			c.mu.Lock()
			replaced := c.udp != udp
			c.mu.Unlock()
			if replaced {
				continue
			}
			if c.handler != nil && c.handler.OnError(p, err) {
				c.dropTCP(p)
				if !c.reconnect() {
					return
				}
			}
			continue
		}
		if err := f.Decode(buf[:n]); err != nil {
			if c.handler != nil && c.handler.OnError(p, err) {
				c.dropTCP(p)
				if !c.reconnect() {
					return
				}
			}
			continue
		}
		dispatchFrame(c.handler, p, f, false)
	}
}

func (c *Client) dropTCP(p *Peer) {
	c.mu.Lock()
	if c.peer == p || (c.tcp != nil && p != nil && p.tcp == c.tcp) {
		if c.handler != nil && c.tcp != nil {
			c.handler.OnDisconnect(c.peer)
		}
		if c.tcp != nil {
			_ = c.tcp.Close()
			c.tcp = nil
		}
		// login 失败或断线：一并关掉 UDP，避免继续发包
		if c.udp != nil {
			_ = c.udp.Close()
			c.udp = nil
		}
		c.udpTo = nil
		c.peer = nil
	}
	c.mu.Unlock()
}

// reconnect 阻塞直到连上或 Client 已 Close。成功返回 true。
func (c *Client) reconnect() bool {
	for {
		if c.closed.Load() {
			return false
		}
		time.Sleep(c.reconnectDelay)
		if c.closed.Load() {
			return false
		}
		c.mu.Lock()
		if c.tcp != nil {
			c.mu.Unlock()
			return true
		}
		err := c.dialLocked()
		c.mu.Unlock()
		if err == nil {
			return true
		}
		if c.handler != nil {
			_ = c.handler.OnError(&Peer{}, err)
		}
	}
}
