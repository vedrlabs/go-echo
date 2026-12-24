package go_echo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// closeOneClientFunc 登录后会话结束时由 peer.exec 回调：initiative=true 表示客户端 logout。
type closeOneClientFunc func(peer *clientPeer, initiative bool, err error)

// LogFunc 服务端日志回调；Open 前必须 BindInfoLog 与 BindErrorLog。
type LogFunc func(format string, args ...any)

const (
	defaultLoginTimeout = 30 * time.Second // 登录等待上限，构造时 0 或 >30s 钳到这里
	minLoginTimeout     = 3 * time.Second  // 登录等待下限；负数或不足 3s 钳到这里
	minSyncIdleSec      = 5                // SetSyncIdle 下限（秒）
	maxSyncIdleSec      = 600              // SetSyncIdle 上限（秒，10 分钟）
)

// NewEchoServer 构造服务端。ip/port 为 IPv4 且 TCP、UDP 共用同一端口。
// pwd 与客户端登录 JSON 里的密码比对。loginTimeout 为 TCP 连上后等到 login_req 的时限：
// 0 或超过 30s 按 30s；小于 3s（含负数）按 3s。
// handler 不能为 nil，Open 时再检查。此时尚未监听，还需 Bind 日志、SetSyncIdle 后再 Open。
func NewEchoServer(ip string, port int, pwd string, loginTimeout time.Duration, handler ServerHandler) *EchoServer {
	return &EchoServer{
		ip:           ip,
		port:         port,
		peers:        make(map[byte]*clientPeer),
		handle:       handler,
		loginTimeout: loginTimeout,
		pwd:          pwd,
		codec:        newFrame(),
	}
}

// EchoServer IPv4 同端口 TCP+UDP 服务端。一个 slaveId 同时只能有一条已登录连接。
type EchoServer struct {
	ip     string               // 监听地址
	port   int                  // TCP/UDP 同一端口
	peers  map[byte]*clientPeer // 已登录会话，key=slaveId；改表必须持 mu
	ctx    context.Context      // Open 期间有效，Close/失败会 cancel 监听循环
	cancel context.CancelFunc

	loginTimeout time.Duration // TCP 连上后等待 login_req 的时限

	pwd string // 登录密码，与 LoginReq.Pwd 明文比对

	listener *net.TCPListener
	udp      *net.UDPConn

	mu sync.Mutex // 保护 peers、allowIPs、listener/udp/ctx

	handle ServerHandler

	nct int64 // 心跳/登录时间戳允许偏差（秒），<=0 时按 10 秒

	codec *frame // UDP 收包解码复用，仅 udpListening 单 goroutine 使用

	infof  LogFunc
	errorf LogFunc

	allowIPs map[string]struct{} // nil=不限制；非 nil=只放行这些 IPv4 字符串

	// peerIP 已登录客户端的 IPv4，UDP 热路径只读这里，不锁 peers、不刷 seq。
	peerIP [256]atomic.Pointer[string]
	// peerSyncExpire slaveId → data_sync 到期 unix 秒；0=未登录。成功 data_sync 续约。
	peerSyncExpire [256]atomic.Int64
	syncIdle       int64 // 无成功 data_sync 多少秒后踢线，Open 时必须 5–600

	// udpCopyPayload 为 true 时 ReceivedUDPMsgHandle 前拷贝 data；默认 false（回调返回前须用完或自拷）。
	udpCopyPayload bool
}

// BindInfoLog 绑定普通日志（监听启停、登录成功等）。Open 前必须绑定。
func (e *EchoServer) BindInfoLog(fn LogFunc) *EchoServer {
	e.infof = fn
	return e
}

// BindErrorLog 绑定错误日志（解码失败、丢包、登录失败等）。Open 前必须绑定。
func (e *EchoServer) BindErrorLog(fn LogFunc) *EchoServer {
	e.errorf = fn
	return e
}

// SetAllowIPs 设置 IPv4 白名单。无参数则关闭限制（谁都能连）。
// 有参数则只收这些地址的 TCP/UDP；非 IPv4 的项忽略。全部非法等于名单为空，全部拒绝。
// 不踢已经登录的连接。建议 Open 前调用。
func (e *EchoServer) SetAllowIPs(ips ...string) *EchoServer {
	if len(ips) == 0 {
		e.mu.Lock()
		e.allowIPs = nil
		e.mu.Unlock()
		return e
	}
	m := make(map[string]struct{}, len(ips))
	for _, s := range ips {
		ip := net.ParseIP(strings.TrimSpace(s))
		if ip == nil {
			continue
		}
		v4 := ip.To4()
		if v4 == nil {
			continue
		}
		m[v4.String()] = struct{}{}
	}
	e.mu.Lock()
	e.allowIPs = m
	e.mu.Unlock()
	return e
}

// ipAllowed 白名单未启用（nil）则放行；否则必须命中精确 IPv4 字符串。
func (e *EchoServer) ipAllowed(ip string) bool {
	e.mu.Lock()
	allow := e.allowIPs
	e.mu.Unlock()
	if allow == nil {
		return true
	}
	_, ok := allow[ip]
	return ok
}

// SetSyncIdle 无成功 data_sync 多少秒后踢线。单位秒，必须 5–600，Open 前设置。
func (e *EchoServer) SetSyncIdle(sec int64) *EchoServer {
	e.syncIdle = sec
	return e
}

// SetUDPCopyPayload 是否在 ReceivedUDPMsgHandle 前拷贝 payload。
// false（默认）：d 复用解码缓冲，回调返回前须用完或自行拷贝；异步持有会与下一包互相覆盖。
// true：每次回调传入独立副本，可安全存留。data_sync → ReceivedDataSnapHandle 不受影响（本就新对象）。
// 建议 Open 前设置。
func (e *EchoServer) SetUDPCopyPayload(copy bool) *EchoServer {
	e.udpCopyPayload = copy
	return e
}

// renewSyncExpire 登录成功或收到合法非空 data_sync 时，把到期时刻设为 now+syncIdle。
func (e *EchoServer) renewSyncExpire(slaveId byte) {
	e.peerSyncExpire[slaveId].Store(time.Now().Unix() + e.syncIdle)
}

// clearSyncExpire 下线时清零，避免已踢会话仍被当成 idle 过期。
func (e *EchoServer) clearSyncExpire(slaveId byte) {
	e.peerSyncExpire[slaveId].Store(0)
}

// syncIdleExpired 是否已超过 data_sync 闲置期限。心跳丢失优先走 Unexpected，不依赖这里。
func (e *EchoServer) syncIdleExpired(slaveId byte) bool {
	exp := e.peerSyncExpire[slaveId].Load()
	return exp > 0 && time.Now().Unix() >= exp
}

// SetNCT 心跳中的时间戳比较，确认有没有时间差距过大
func (e *EchoServer) SetNCT(nct int64) *EchoServer {
	e.nct = nct
	return e
}

// getNCT 心跳/登录允许的时间偏差秒数，未 SetNCT 或 <=0 时默认 10。
func (e *EchoServer) getNCT() int64 {
	if e.nct <= 0 {
		return 10 //10秒
	}
	return e.nct
}

// getLoginTimeout 实际登录等待时限：0 或 >30s → 30s；<3s（含负数）→ 3s。
func (e *EchoServer) getLoginTimeout() time.Duration {
	if e.loginTimeout == 0 || e.loginTimeout > defaultLoginTimeout {
		return defaultLoginTimeout
	}
	if e.loginTimeout < minLoginTimeout {
		return minLoginTimeout
	}
	return e.loginTimeout
}

// bindClientPeer 登记已登录会话。同一 slaveId 已有连接则先关掉旧的（顶号）。
func (e *EchoServer) bindClientPeer(slaveId byte, client *clientPeer) {
	e.mu.Lock()
	var kickedIP string
	if p, ok := e.peers[slaveId]; ok {
		kickedIP = p.remoteIP
		_ = p.close()
	}
	e.peers[slaveId] = client
	e.setPeerIP(slaveId, client.remoteIP)
	e.renewSyncExpire(slaveId)
	e.mu.Unlock()
	if kickedIP != "" {
		e.infof("kick existing peer slaveId=%d ip=%s", slaveId, kickedIP)
	}
}

// Open 在同一 IPv4 端口上监听 TCP 与 UDP。会先 Close 旧实例。
// 必须已设 ServerHandler、info/error 日志、SetSyncIdle(5–600)。失败返回且不会留下半开监听。
func (e *EchoServer) Open() (err error) {
	if e.handle == nil {
		return ErrNoHandler
	}
	if e.infof == nil || e.errorf == nil {
		return ErrNoLogger
	}
	if e.syncIdle < minSyncIdleSec || e.syncIdle > maxSyncIdleSec {
		return ErrInvalidSyncIdle
	}
	e.Close()
	e.mu.Lock()
	e.ctx, e.cancel = context.WithCancel(context.Background())
	//创建TCP服务端
	var listener net.Listener
	if listener, err = net.Listen("tcp4", fmt.Sprintf("%s:%d", e.ip, e.port)); err != nil {
		e.mu.Unlock()
		e.errorf("listen tcp4 %s:%d failed: %v", e.ip, e.port, err)
		return
	}
	e.listener = listener.(*net.TCPListener)
	//创建UDP服务端
	var udpAddr *net.UDPAddr
	if udpAddr, err = net.ResolveUDPAddr("udp4", fmt.Sprintf("%s:%d", e.ip, e.port)); err != nil {
		_ = e.listener.Close()
		e.listener = nil
		e.cancel()
		e.cancel = nil
		e.mu.Unlock()
		e.errorf("resolve udp4 %s:%d failed: %v", e.ip, e.port, err)
		return
	}
	if e.udp, err = net.ListenUDP("udp4", udpAddr); err != nil {
		_ = e.listener.Close()
		e.listener = nil
		e.cancel()
		e.cancel = nil
		e.mu.Unlock()
		e.errorf("listen udp4 %s:%d failed: %v", e.ip, e.port, err)
		return
	}
	ip, port := e.ip, e.port
	//启动监听
	e.tcpListening().udpListening()
	e.mu.Unlock()
	e.infof("echo server listening tcp4/udp4 %s:%d", ip, port)
	return
}

// tcpListening 后台 Accept。3s deadline 轮询以便 Close 时退出；非超时错误走 TCPAcceptOrUDPReadErrorHandle。
func (e *EchoServer) tcpListening() *EchoServer {
	ln := e.listener
	go func() {
		if ln == nil {
			return
		}
		for {
			//设置超时
			_ = ln.SetDeadline(time.Now().Add(3 * time.Second))
			//监听
			conn, err := ln.Accept()
			if err != nil {
				// 先看是不是 ctx 取消
				select {
				case <-e.ctx.Done():
					return
				default:
				}
				// 超时不是错误，继续循环（顺便重新检查 ctx）
				var ner net.Error
				if errors.As(err, &ner) && ner.Timeout() {
					continue
				}
				// 其他错误
				e.errorf("tcp accept error: %v", err)
				if e.handle.TCPAcceptOrUDPReadErrorHandle(err) {
					//断开连接,由用户自己决定要不要重新打开
					e.Close()
					return
				}
				continue
			}
			//处理客户端
			go e.dealClient(conn)
		}
	}()
	return e
}

// dealClient 一条新 TCP：白名单 → 等登录 → 回 login_resp → 入 peers → 启动读循环。
func (e *EchoServer) dealClient(conn net.Conn) {
	//先转换一下
	tcpConn := conn.(*net.TCPConn)
	//启动一个临时监听
	cli, peerErr := newClientPeer(tcpConn, e.ctx, e.getNCT(), e.infof, e.errorf)
	if peerErr != nil {
		e.errorf("new client peer failed: %v", peerErr)
		_ = tcpConn.Close()
		return
	}
	if !e.ipAllowed(cli.remoteIP) {
		e.errorf("tcp reject ip=%s (not in allow list)", cli.remoteIP)
		_ = cli.close()
		return
	}
	//等待客户端登录
	if slaveId, err := cli.waitLogin(e.getLoginTimeout(), e.pwd); err != nil {
		e.errorf("client login failed ip=%s: %v", cli.remoteIP, err)
		if errors.Is(err, ErrNeedReLogin) {
			_ = cli.clientNeedReLogin() //需要重新登录
			_ = cli.close()
			return
		}
		_ = cli.loginResp(err)
		_ = cli.close()
		e.handle.ClientLoginErrorHandle(cli.remoteIP, err)
	} else {
		if err = cli.loginResp(nil); err != nil {
			e.errorf("write login resp failed ip=%s slaveId=%d: %v", cli.remoteIP, slaveId, err)
			_ = cli.close()
			e.handle.ClientLoginErrorHandle(cli.remoteIP, err)
			return
		}
		//加载快照
		e.bindClientPeer(slaveId, cli)
		e.infof("client login ok ip=%s slaveId=%d", cli.remoteIP, slaveId)
		e.handle.ClientLoginHandle(cli.remoteIP, slaveId)
		go cli.exec(e.closeOneClient, e.handle, e.syncIdleExpired)
	}
}

// udpListening 后台收 UDP。只处理已登录且源 IP 与登录 TCP 一致的帧；data_sync 单独解 JSON 并续约闲置计时。
func (e *EchoServer) udpListening() {
	udp := e.udp
	go func() {
		if udp == nil {
			return
		}
		maxPacketSize := 64 * 1024
		// 调大内核 socket 接收缓冲区，降低高流量下内核丢包概率。
		// 注意：受 net.core.rmem_max 限制，实际值可能被内核截断。
		_ = udp.SetReadBuffer(4 * 1024 * 1024)
		buf := make([]byte, maxPacketSize)
		for {
			_ = udp.SetReadDeadline(time.Now().Add(3 * time.Second))
			n, remoteAddr, err := udp.ReadFromUDP(buf)
			if err != nil {
				// 先看是不是 ctx 取消
				select {
				case <-e.ctx.Done():
					return
				default:
				}
				var ner net.Error
				if errors.As(err, &ner) && ner.Timeout() {
					continue
				}
				e.errorf("udp read error: %v", err)
				if e.handle.TCPAcceptOrUDPReadErrorHandle(err) {
					//断开连接,由用户自己决定要不要重新打开
					e.Close()
					return
				}
				continue
			}
			// 截断检测：如果读满 buffer，可能是包被截断，也可能是刚好满。
			// 无法从 API 区分，只能按协议约定：满 buffer 的包视为异常，记日志。
			v4 := remoteAddr.IP.To4()
			if v4 == nil || !e.ipAllowed(v4.String()) {
				e.errorf("udp reject ip=%s (not in allow list)", remoteAddr.IP)
				continue
			}
			if n == 0 || n >= maxPacketSize {
				e.errorf("udp packet dropped: n=%d from %s", n, remoteAddr)
				continue
			}
			if err = e.codec.decodeBytes(buf[:n]); err != nil {
				e.errorf("udp decode failed from %s: %v", remoteAddr, err)
				continue
			}
			//开始处理数据
			if !e.codec.isUDPFrame() || !e.codec.isFromClient() {
				e.errorf("udp frame rejected from %s slaveId=%d", remoteAddr, e.codec.slaveId)
				continue //数据不对
			}
			topic, d := e.codec.getTopic(), e.codec.getData()
			ip, ok := e.lookupPeerIP(e.codec.slaveId)
			if !ok {
				e.errorf("udp unknown slaveId=%d from %s", e.codec.slaveId, remoteAddr)
				continue
			}
			src := v4.String()
			if ip != src {
				e.errorf("udp ip mismatch slaveId=%d expect=%s got=%s", e.codec.slaveId, ip, src)
				continue
			}
			if topic == dataSyncTopic {
				snaps, uErr := unmarshalDataSnaps(d)
				if uErr != nil {
					e.errorf("udp data_sync unmarshal failed ip=%s slaveId=%d: %v", ip, e.codec.slaveId, uErr)
					continue
				}
				if len(snaps) == 0 {
					e.errorf("udp data_sync empty batch ip=%s slaveId=%d", ip, e.codec.slaveId)
					continue
				}
				// 只有解出非空批次才续约；空包/坏 JSON 不能拖住踢线。
				e.renewSyncExpire(e.codec.slaveId)
				e.handle.ReceivedDataSnapHandle(ip, e.codec.slaveId, snaps)
				continue
			}
			if e.udpCopyPayload && len(d) > 0 {
				d = append([]byte(nil), d...)
			}
			e.handle.ReceivedUDPMsgHandle(ip, e.codec.slaveId, topic, d)
		}
	}()
}

// Close 停 TCP/UDP 监听，踢掉全部已登录连接（走 Unexpected + ErrServerClosed）。可再次 Open。
func (e *EchoServer) Close() {
	e.mu.Lock()
	if e.cancel != nil {
		e.cancel()
		e.cancel = nil
	}
	if e.listener != nil {
		_ = e.listener.Close()
		e.listener = nil
	}
	if e.udp != nil {
		_ = e.udp.Close()
		e.udp = nil
	}
	closing := make([]*clientPeer, 0, len(e.peers))
	for _, p := range e.peers {
		closing = append(closing, p)
		e.setPeerIP(p.slaveId, "")
		e.clearSyncExpire(p.slaveId)
	}
	e.peers = make(map[byte]*clientPeer)
	handle := e.handle
	e.mu.Unlock()

	errClosed := ErrServerClosed
	if e.infof != nil {
		e.infof("echo server closing, drop %d peers", len(closing))
	}
	for _, p := range closing {
		ip, id := p.remoteIP, p.slaveId
		_ = p.close()
		if handle != nil {
			handle.ClientUnexpectedDisConnHandle(ip, id, errClosed)
		}
	}
}

// 关闭某个客户端；仅当 map 里仍是当前这条连接时才删表，避免顶号误杀新连接
func (e *EchoServer) closeOneClient(peer *clientPeer, initiative bool, err error) {
	if peer == nil {
		return
	}
	e.mu.Lock()
	cur, ok := e.peers[peer.slaveId]
	if !ok || cur != peer {
		e.mu.Unlock()
		return
	}
	_ = peer.close()
	cliIp := peer.remoteIP
	slaveId := peer.slaveId
	e.setPeerIP(slaveId, "")
	e.clearSyncExpire(slaveId)
	delete(e.peers, slaveId)
	handle := e.handle
	e.mu.Unlock()

	if handle == nil {
		return
	}
	if initiative {
		e.infof("client logout ip=%s slaveId=%d", cliIp, slaveId)
		handle.ClientInitiativeDisConnHandle(cliIp, slaveId)
		return
	}
	if errors.Is(err, ErrSyncIdle) {
		e.errorf("client sync idle ip=%s slaveId=%d", cliIp, slaveId)
		handle.ClientSyncIdleHandle(cliIp, slaveId)
		return
	}
	if err != nil {
		e.errorf("client unexpected disconnect ip=%s slaveId=%d: %v", cliIp, slaveId, err)
		handle.ClientUnexpectedDisConnHandle(cliIp, slaveId, err)
	}
}

// getPeer 按 slaveId 取当前已登录会话，未登录为 nil。
func (e *EchoServer) getPeer(slaveId byte) *clientPeer {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.peers[slaveId]
}

// LoggedClients 当前已登录客户端快照：key 为 slaveId，value 为 IPv4。拷贝，改返回值不影响内部表。
func (e *EchoServer) LoggedClients() map[byte]string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make(map[byte]string, len(e.peers))
	for id, p := range e.peers {
		if p == nil {
			continue
		}
		out[id] = p.remoteIP
	}
	return out
}

// snapshotPeers 拷贝当前已登录 peer 指针，给 BroadcastTCP 并行发送，避免长时间持锁。
func (e *EchoServer) snapshotPeers() []*clientPeer {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]*clientPeer, 0, len(e.peers))
	for _, p := range e.peers {
		out = append(out, p)
	}
	return out
}

// SendControlNoReply 向指定已登录客户端下发控制命令（ctrl_req），不等回复。
// retry 传 0 时按 1 处理；value 须为基本类型（同 Value.Set）。
func (e *EchoServer) SendControlNoReply(slaveId byte, devType, devCode, tag string, retry byte, value any) error {
	payload, err := prepareControlPayload(devType, devCode, tag, retry, value)
	if err != nil {
		return err
	}
	p := e.getPeer(slaveId)
	if p == nil {
		return ErrClientNotExist
	}
	_, _, err = p.sendControl(payload, 0)
	return err
}

// SendControl 向指定已登录客户端下发控制命令（ctrl_req），并等待 ctrl_resp。
// timeout 必须 >0，否则返回 ErrInvalidControlTimeout；超时返回 ErrReplyTimeout。
// 应答 code!=200 时返回以 msg 为内容的 error（msg 空则带上 code）。
func (e *EchoServer) SendControl(slaveId byte, devType, devCode, tag string, retry byte, value any, timeout time.Duration) error {
	if timeout <= 0 {
		return ErrInvalidControlTimeout
	}
	payload, err := prepareControlPayload(devType, devCode, tag, retry, value)
	if err != nil {
		return err
	}
	p := e.getPeer(slaveId)
	if p == nil {
		return ErrClientNotExist
	}
	respTopic, respData, err := p.sendControl(payload, timeout)
	if err != nil {
		return err
	}
	if respTopic != controlRespTopic {
		return fmt.Errorf("%w: got topic=%s", ErrControlRespTopic, respTopic)
	}
	var resp controlCmdResp
	if err = json.Unmarshal(respData, &resp); err != nil {
		return fmt.Errorf("%w: %v", ErrBadControlResp, err)
	}
	if resp.Code != http.StatusOK {
		if resp.Msg != "" {
			return errors.New(resp.Msg)
		}
		return fmt.Errorf("control failed, code=%d", resp.Code)
	}
	return nil
}

// SendTCPNoReply 向指定已登录客户端发 TCP，不需回复。
func (e *EchoServer) SendTCPNoReply(slaveId byte, topic string, data []byte) error {
	p := e.getPeer(slaveId)
	if p == nil {
		return ErrClientNotExist
	}
	return p.sendTCPNoReply(topic, data)
}

// SendTCP 向指定已登录客户端发 TCP。
// timeout==0：不需回复，respTopic/respData 为空。
// timeout>0：等待该客户端按同一 seq 回包，超时返回 ErrReplyTimeout。
func (e *EchoServer) SendTCP(slaveId byte, topic string, data []byte, timeout time.Duration) (respTopic string, respData []byte, err error) {
	p := e.getPeer(slaveId)
	if p == nil {
		return "", nil, ErrClientNotExist
	}
	return p.sendTCP(topic, data, timeout)
}

// BroadcastTCP 向当前所有已登录客户端发同一条 TCP。timeout 含义与 SendTCP 相同；各客户端并行发送。
func (e *EchoServer) BroadcastTCP(topic string, data []byte, timeout time.Duration) {
	peers := e.snapshotPeers()
	if len(peers) == 0 {
		return
	}
	var wg sync.WaitGroup
	wg.Add(len(peers))
	for _, p := range peers {
		go func(p *clientPeer) {
			defer wg.Done()
			if _, _, err := p.sendTCP(topic, data, timeout); err != nil {
				e.errorf("broadcast tcp slaveId=%d: %v", p.slaveId, err)
			}
		}(p)
	}
	wg.Wait()
}

// setPeerIP 更新 UDP 热路径上的登录 IP；ip 空表示该 slaveId 已下线。
func (e *EchoServer) setPeerIP(slaveId byte, ip string) {
	if ip == "" {
		e.peerIP[slaveId].Store(nil)
		return
	}
	s := ip
	e.peerIP[slaveId].Store(&s)
}

// lookupPeerIP UDP 查已登录 IP，不加 peers 锁、不改 seq。未登录 ok=false。
func (e *EchoServer) lookupPeerIP(slaveId byte) (string, bool) {
	p := e.peerIP[slaveId].Load()
	if p == nil {
		return "", false
	}
	return *p, true
}
