package go_echo

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const defaultReconnectDelay = 5 * time.Second // Connect 失败或断线后的重试间隔

// NewEchoClient 构造客户端。host/port 指向服务端 IPv4 同端口 TCP+UDP。
// slaveId 不可为 0xFF（服务端保留）。pwd、heartBeatTs(1–30 秒) 写入 login_req。
// handler 不能为 nil，Connect 时再检查。此时尚未拨号。
func NewEchoClient(host string, port int, slaveId byte, pwd string, heartBeatTs int64, handler ClientHandler) *EchoClient {
	return &EchoClient{
		host:              host,
		port:              port,
		slaveId:           slaveId,
		pwd:               pwd,
		heartBeatInterval: heartBeatTs,
		handle:            handler,
		frameBuilder:      buildClientFrameBuilder(slaveId),
	}
}

// EchoClient 客户端。Connect 后自动心跳、读循环、断线重连；Close 才停重连。
type EchoClient struct {
	host string // 服务端 IPv4
	port int    // 与服务端 TCP/UDP 同一端口

	slaveId           byte
	pwd               string
	heartBeatInterval int64 // 心跳周期（秒），登录时写入 hb_ts

	stop       context.Context // 用户 Close，停止自动重连
	stopCancel context.CancelFunc
	ctx        context.Context // 当前这一次会话（拆 TCP/UDP 时 cancel）
	cancel     context.CancelFunc

	conn      *net.TCPConn
	reader    *bufio.Reader
	udp       *net.UDPConn // 登录成功后才绑定，源 IP 与 TCP 本机地址相同
	remoteUDP *net.UDPAddr // 服务端 UDP 地址（host:port）

	*frameBuilder

	mu      sync.Mutex     // 保护会话字段，兼作 TCP 写锁（读循环 / 心跳 / 业务发送）
	running bool           // 已有 maintain 在跑，再 Connect 会拒绝
	wg      sync.WaitGroup // Close 等待 maintain 退出

	handle ClientHandler
}

// IsConnected 当前是否已登录且 TCP/UDP 都可用（重连窗口为 false）
func (c *EchoClient) IsConnected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn != nil && c.udp != nil
}

// IsLoggedIn 是否已经登录成功。与 IsConnected 相同：重连窗口为 false。
func (c *EchoClient) IsLoggedIn() bool {
	return c.IsConnected()
}

// stopped 用户是否已 Close（停止自动重连）
func (c *EchoClient) stopped() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stop == nil || c.stop.Err() != nil
}

// setRunning 更新是否已启动（Connect / maintain 退出时）
func (c *EchoClient) setRunning(v bool) {
	c.mu.Lock()
	c.running = v
	c.mu.Unlock()
}

// waitReconnect 等 5 秒再试；若已 Close 返回 true
func (c *EchoClient) waitReconnect() bool {
	c.mu.Lock()
	stop := c.stop
	c.mu.Unlock()
	if stop == nil {
		return true
	}
	select {
	case <-stop.Done():
		return true
	case <-time.After(defaultReconnectDelay):
		return c.stopped()
	}
}

// Connect 拨号 TCP、登录、绑 UDP，然后启动心跳和读循环。
// 首次拨号/登录失败会每 5 秒重试，直到成功或 Close；成功后断线、读错误、need_re_login 同样自动重连。
// 已在运行则返回错误（不会拆当前会话）；要换连接请先 Close，Close 会等后台循环退出后再返回。
func (c *EchoClient) Connect() (err error) {
	if c.handle == nil {
		return ErrNoHandler
	}
	if c.slaveId == serverSlaveID {
		return ErrSlaveIDReserved
	}
	if c.heartBeatInterval < 1 || c.heartBeatInterval > 30 {
		return ErrInvalidHeartBeat
	}

	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return ErrAlreadyRunning
	}
	c.running = true
	c.stop, c.stopCancel = context.WithCancel(context.Background())
	c.mu.Unlock()

	for {
		if err = c.dialAndLogin(); err == nil {
			break
		}
		if c.waitReconnect() {
			c.setRunning(false)
			return
		}
	}
	c.wg.Add(1)
	go c.maintain()
	return
}

// dialAndLogin 关掉旧会话，拨 TCP、登录、绑 UDP。拨号失败不回调；登录或绑 UDP 失败 OnLoginHandle(false)。
func (c *EchoClient) dialAndLogin() (err error) {
	c.closeSession()

	var addr *net.TCPAddr
	if addr, err = net.ResolveTCPAddr("tcp4", fmt.Sprintf("%s:%d", c.host, c.port)); err != nil {
		return
	}
	var conn *net.TCPConn
	if conn, err = net.DialTCP("tcp4", nil, addr); err != nil {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	c.mu.Lock()
	c.ctx, c.cancel = ctx, cancel
	c.conn = conn
	c.reader = bufio.NewReaderSize(conn, int(maxFrameLength))
	c.mu.Unlock()

	if err = c.login(); err != nil {
		c.closeSession()
		c.handle.OnLoginHandle(false, err.Error())
		return
	}
	if err = c.bindUDP(); err != nil {
		c.closeSession()
		c.handle.OnLoginHandle(false, err.Error())
		return
	}
	c.handle.OnLoginHandle(true, "")
	return
}

// maintain 当前会话读循环结束后，若未 Close 则间隔 5 秒重新登录。
func (c *EchoClient) maintain() {
	defer func() {
		c.setRunning(false)
		c.wg.Done()
	}()
	for {
		c.exec()
		if c.stopped() {
			return
		}
		c.closeSession()
		for {
			if c.waitReconnect() {
				return
			}
			if err := c.dialAndLogin(); err == nil {
				break
			}
		}
	}
}

// exec 当前会话的心跳 + TCP 读循环，出错或 need_re_login 则返回交给 maintain 重连
func (c *EchoClient) exec() {
	c.mu.Lock()
	conn, reader, ctx := c.conn, c.reader, c.ctx
	c.mu.Unlock()
	if conn == nil || reader == nil || ctx == nil {
		return
	}

	stopHB := make(chan struct{})
	defer close(stopHB)
	go c.heartbeatLoop(stopHB)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		err := c.codec.decode(reader)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			default:
			}
			var ner net.Error
			if errors.As(err, &ner) && ner.Timeout() {
				continue
			}
			c.handle.OnErrorHandle(err)
			return
		}
		if !c.codec.isTCPFrame() || !c.codec.isFromServer() {
			c.handle.OnErrorHandle(fmt.Errorf("drop invalid tcp frame topic=%s", c.codec.getTopic()))
			continue
		}
		topic := c.codec.getTopic()
		switch topic {
		case needReLoginReqTopic:
			c.handle.OnErrorHandle(ErrNeedReLogin)
			return
		case heartBeatRespTopic:
			var resp HeartBeatResp
			if json.Unmarshal(c.codec.getData(), &resp) != nil {
				c.handle.OnErrorHandle(fmt.Errorf("invalid heartbeat resp"))
				continue
			}
			if resp.NeedCheckTs {
				c.handle.OnTimeWarnHandle(resp.Ts)
			}
		case loginRespTopic:
			continue // 登录阶段已处理，会话内再收到则忽略
		case controlReqTopic:
			c.handleControlReq()
		default:
			data := append([]byte(nil), c.codec.getData()...)
			seqNum := c.codec.seq
			if c.codec.needReply() {
				if c.codec.isResp() {
					c.handle.OnErrorHandle(fmt.Errorf("drop invalid tcp frame: needReply resp topic=%s", topic))
					continue
				}
				// 服务端主动下发且要求回复：OnTCPReqHandle，按同一 seqNum 回 resp。
				respTopic, resp := c.handle.OnTCPReqHandle(seqNum, topic, data)
				if strings.TrimSpace(respTopic) == "" {
					continue
				}
				ff, fErr := c.buildFrame(false, true, false, true, seqNum, respTopic, resp)
				if fErr != nil {
					c.handle.OnErrorHandle(fErr)
					continue
				}
				if wErr := c.writeTCP(ff); wErr != nil {
					c.handle.OnErrorHandle(wErr)
					if !errors.Is(wErr, ErrNotConnected) {
						c.closeSession()
					}
					return
				}
				continue
			}
			if c.codec.isResp() {
				// 自己 SendTCP(needReply) 的应答。
				c.handle.OnTCPRespHandle(seqNum, topic, data)
			} else {
				// 服务端 SendTCPNoReply 等主动推送。
				c.handle.OnTCPPushHandle(seqNum, topic, data)
			}
		}
	}
}

// heartbeatLoop 按登录时的心跳周期发 hb_req，exec 退出时 stop 被关闭。
func (c *EchoClient) heartbeatLoop(stop <-chan struct{}) {
	ticker := time.NewTicker(time.Duration(c.heartBeatInterval) * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if err := c.sendHeartBeat(); err != nil {
				select {
				case <-stop:
					return
				default:
				}
				if c.stopped() {
					return
				}
				c.handle.OnErrorHandle(err)
				c.closeSession()
				return
			}
		}
	}
}

// sendHeartBeat 发心跳请求；JSON sid 必须与登录 id 一致。
func (c *EchoClient) sendHeartBeat() error {
	payload, err := json.Marshal(&HeartBeatReq{SlaveId: c.slaveId, Ts: time.Now().Unix()})
	if err != nil {
		return err
	}
	ff, err := c.buildFrame(false, true, false, false, c.seq.get(), heartBeatReqTopic, payload)
	if err != nil {
		return err
	}
	return c.writeTCP(ff)
}

// login 发 login_req（帧头 slaveId 与 JSON sid 相同），阻塞直到 login_resp 或超时。
func (c *EchoClient) login() (err error) {
	payload, err := json.Marshal(&LoginReq{
		SlaveId:     c.slaveId,
		Pwd:         c.pwd,
		HeartBeatTs: c.heartBeatInterval,
		Ts:          time.Now().Unix(),
	})
	if err != nil {
		return
	}
	ff, err := c.buildFrame(false, true, true, false, c.seq.get(), loginReqTopic, payload)
	if err != nil {
		return
	}
	if err = c.writeTCP(ff); err != nil {
		return
	}
	if err = c.conn.SetReadDeadline(time.Now().Add(defaultLoginTimeout)); err != nil {
		return
	}
	defer func() { _ = c.conn.SetReadDeadline(time.Time{}) }()

	for {
		select {
		case <-c.ctx.Done():
			return ErrClientClosed
		default:
		}
		if err = c.codec.decode(c.reader); err != nil {
			var ner net.Error
			if errors.As(err, &ner) && ner.Timeout() {
				return ErrLoginTimeout
			}
			return
		}
		if !c.codec.isTCPFrame() || !c.codec.isFromServer() {
			continue
		}
		switch c.codec.getTopic() {
		case needReLoginReqTopic:
			return ErrNeedReLogin
		case loginRespTopic:
			var resp LoginResp
			if err = json.Unmarshal(c.codec.getData(), &resp); err != nil {
				return fmt.Errorf("invalid login resp:%s", err.Error())
			}
			if resp.Code != http.StatusOK {
				if resp.Msg != "" {
					return errors.New(resp.Msg)
				}
				return fmt.Errorf("login failed, code=%d", resp.Code)
			}
			return nil
		default:
			continue
		}
	}
}

// bindUDP 绑在 TCP 本机 IPv4 上，端口随机。服务端用 UDP 源 IP 与登录 TCP IP 比对。
func (c *EchoClient) bindUDP() error {
	tcpAddr, ok := c.conn.LocalAddr().(*net.TCPAddr)
	if !ok {
		return ErrNotTCPAddr
	}
	ip := tcpAddr.IP.To4()
	if ip == nil {
		return ErrOnlyIPv4
	}
	addr, err := net.ResolveUDPAddr("udp4", fmt.Sprintf("%s:0", ip.String()))
	if err != nil {
		return err
	}
	udp, err := net.ListenUDP("udp4", addr)
	if err != nil {
		return err
	}
	remote, err := net.ResolveUDPAddr("udp4", fmt.Sprintf("%s:%d", c.host, c.port))
	if err != nil {
		_ = udp.Close()
		return err
	}
	c.mu.Lock()
	c.udp = udp
	c.remoteUDP = remote
	c.mu.Unlock()
	return nil
}

// handleControlReq 处理服务端 ctrl_req：解 JSON → OnControlHandle；需回复则写 ctrl_resp。
func (c *EchoClient) handleControlReq() {
	needReply := c.codec.needReply()
	seqNum := c.codec.seq
	var cmd controlCmd
	if err := json.Unmarshal(c.codec.getData(), &cmd); err != nil {
		c.handle.OnErrorHandle(fmt.Errorf("invalid control req: %w", err))
		if needReply {
			c.writeControlResp(seqNum, buildControlCmdResp(nil, err))
		}
		return
	}
	if cmd.Retry == 0 {
		cmd.Retry = 1
	}
	handleErr := c.handle.OnControlHandle(cmd.DevType, cmd.DevCode, cmd.Tag, cmd.Retry, cmd.Value)
	if !needReply {
		return
	}
	c.writeControlResp(seqNum, buildControlCmdResp(&cmd, handleErr))
}

// writeControlResp 按同一 seq 回 ctrl_resp；写出失败走 OnError，连接已死则拆会话。
func (c *EchoClient) writeControlResp(seq uint16, resp *controlCmdResp) {
	payload, err := json.Marshal(resp)
	if err != nil {
		c.handle.OnErrorHandle(err)
		return
	}
	ff, err := c.buildFrame(false, true, false, true, seq, controlRespTopic, payload)
	if err != nil {
		c.handle.OnErrorHandle(err)
		return
	}
	if err = c.writeTCP(ff); err != nil {
		c.handle.OnErrorHandle(err)
		if !errors.Is(err, ErrNotConnected) {
			c.closeSession()
		}
	}
}

// isReservedTopic 登录/心跳/登出/控制等由库自己发，业务 Send* 不能占用这些 topic。
func isReservedTopic(topic string) bool {
	switch strings.TrimSpace(topic) {
	case loginReqTopic, loginRespTopic, heartBeatReqTopic, heartBeatRespTopic,
		logoutReqTopic, logoutRespTopic, needReLoginReqTopic, dataSyncTopic,
		controlReqTopic, controlRespTopic:
		return true
	default:
		return false
	}
}

// SendTCP 向服务端发一条业务 TCP 帧。
// needReply=true：服务端走 ReceivedClientReplyMsgHandle 并回包，用返回的 seq 在 OnTCPRespHandle 里对号。
// needReply=false：服务端走 ReceivedClientNoReplyMsgHandle，不回包。
// 未连接或写失败返回 error；login/hb/logout 等内置 topic 返回 reserved topic。
func (c *EchoClient) SendTCP(topic string, data []byte, needReply bool) (seq uint16, err error) {
	if isReservedTopic(topic) {
		return 0, ErrReservedTopic
	}
	seq = c.seq.get()
	// isServer=false, TCP req，slaveId 已在 frameBuilder 里
	ff, err := c.buildFrame(false, true, needReply, false, seq, topic, data)
	if err != nil {
		return 0, err
	}
	if err = c.writeTCP(ff); err != nil {
		return 0, err
	}
	return seq, nil
}

// SyncData 用一条 UDP 上报一批 DataSnap（JSON 数组），topic 固定为 data_sync，不等回复。
// 调用方自己决定攒多少条；空参数或其中有 nil 返回 ErrNilDataSnap。
// 整包超过帧上限返回 ErrFrameTooLong。未登录返回 ErrUDPNotReady。
func (c *EchoClient) SyncData(snaps ...*DataSnap) error {
	if len(snaps) == 0 {
		return ErrNilDataSnap
	}
	for _, s := range snaps {
		if s == nil {
			return ErrNilDataSnap
		}
	}
	payload, jsonBuf, err := marshalDataSnaps(snaps)
	if err != nil {
		return err
	}
	err = c.writeUDP(dataSyncTopic, payload)
	putByteBuf(jsonBuf)
	return err
}

// SendUDP 向服务端发一条业务 UDP 帧（协议上不需回复，服务端走 ReceivedUDPMsgHandle）。
// 必须已经 Connect 成功（登录后才绑本地 UDP、记下服务端地址）；未就绪返回 udp is not ready。
// 源 IP 与登录 TCP 相同，否则服务端会丢包。内置 topic 同样禁止。
func (c *EchoClient) SendUDP(topic string, data []byte) error {
	if isReservedTopic(topic) {
		return ErrReservedTopic
	}
	return c.writeUDP(topic, data)
}

// writeUDP 编码并写出一条 UDP 帧（needReply=false）。
func (c *EchoClient) writeUDP(topic string, data []byte) error {
	seqNum := c.seq.get()
	ff, err := c.buildFrame(false, false, false, false, seqNum, topic, data)
	if err != nil {
		return err
	}
	raw, rawBuf, err := ff.encode()
	if err != nil {
		return err
	}
	defer putByteBuf(rawBuf)
	c.mu.Lock()
	udp, remote := c.udp, c.remoteUDP
	c.mu.Unlock()
	if udp == nil || remote == nil {
		return ErrUDPNotReady
	}
	if err = udp.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return err
	}
	_, err = udp.WriteToUDP(raw, remote)
	return err
}

// writeTCP 编码并写出一帧；与心跳、业务发送共用写锁。
func (c *EchoClient) writeTCP(ff *frame) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return ErrNotConnected
	}
	data, dataBuf, err := ff.encode()
	if err != nil {
		return err
	}
	defer putByteBuf(dataBuf)
	if err = c.conn.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return err
	}
	_, err = c.conn.Write(data)
	return err
}

// closeSession 取消本会话 ctx 并关闭 TCP/UDP，不停止自动重连。
func (c *EchoClient) closeSession() {
	c.mu.Lock()
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
	}
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
	if c.udp != nil {
		_ = c.udp.Close()
		c.udp = nil
	}
	c.remoteUDP = nil
	c.reader = nil
	c.mu.Unlock()
}

// sendLogout 通知服务端主动下线，避免被当成意外断开。
func (c *EchoClient) sendLogout() {
	ff, err := c.buildFrame(false, true, false, false, c.seq.get(), logoutReqTopic, nil)
	if err != nil {
		return
	}
	_ = c.writeTCP(ff)
}

// Close 先停自动重连，再发 logout_req，然后拆连接，并等待后台循环退出。
func (c *EchoClient) Close() {
	c.mu.Lock()
	if c.stopCancel != nil {
		c.stopCancel()
		c.stopCancel = nil
	}
	c.mu.Unlock()
	c.sendLogout()
	c.closeSession()
	c.wg.Wait()
}
