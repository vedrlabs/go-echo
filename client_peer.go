package go_echo

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync"
	"time"
)

// newClientPeer 为刚 Accept 的 TCP 建会话。只认 IPv4；尚未登录，slaveId 仍为 0。
func newClientPeer(conn *net.TCPConn, ctxPro context.Context, nct int64, infoLog, errLog LogFunc) (*clientPeer, error) {
	var ip string
	if tcpAddr, ok := conn.RemoteAddr().(*net.TCPAddr); ok {
		v4 := tcpAddr.IP.To4()
		if v4 == nil {
			return nil, ErrOnlyIPv4
		}
		ip = v4.String()
	} else {
		return nil, ErrNotTCPAddr
	}
	ctx, cancelFunc := context.WithCancel(ctxPro)
	return &clientPeer{
		remoteIP:     ip,
		conn:         conn,
		reader:       bufio.NewReaderSize(conn, int(maxFrameLength)),
		frameBuilder: buildServerFrameBuilder(),
		ctx:          ctx,
		cancel:       cancelFunc,
		nct:          nct,
		waiters:      make(map[uint16]chan tcpReply),
		infoLog:      infoLog,
		errLog:       errLog,
	}, nil
}

// tcpReply SendTCP 等待的同 seq 回包。
type tcpReply struct {
	topic string
	data  []byte
}

// clientPeer 服务端侧一条已（或正）登录的 TCP 会话。UDP 不走这里。
type clientPeer struct {
	ctx    context.Context
	cancel context.CancelFunc

	remoteIP string
	conn     *net.TCPConn
	reader   *bufio.Reader
	*frameBuilder

	nct int64 // 心跳/登录允许的时间偏差（秒）

	slaveId           byte  // 登录成功后才有；登录前为 0
	heartBeatInterval int64 // 登录 JSON 里的 hb_ts（秒）
	latestHB          int64 // 最近一次合法 hb_req 的本机 unix 秒

	writeMu sync.Mutex               // TCP 写出
	waitMu  sync.Mutex               // waiters
	waiters map[uint16]chan tcpReply // SendTCP timeout>0 时按 seq 等回包

	infoLog LogFunc
	errLog  LogFunc
}

// close 取消会话 ctx、唤醒所有等待回包的 SendTCP，并关 TCP。
func (p *clientPeer) close() (err error) {
	if p.cancel != nil {
		p.cancel()
	}
	p.waitMu.Lock()
	for seq, ch := range p.waiters {
		close(ch)
		delete(p.waiters, seq)
	}
	p.waitMu.Unlock()
	if p.conn != nil {
		err = p.conn.Close()
	}
	return
}

// waitLogin 在 timeout 内读到合法 login_req。首包不是登录则 ErrNeedReLogin。
func (p *clientPeer) waitLogin(timeout time.Duration, pwd string) (slaveId byte, err error) {
	if err = p.conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return
	}
	for {
		select {
		case <-p.ctx.Done():
			_ = p.close()
			err = ErrServerClosed
			return
		default:
		}
		if err = p.codec.decode(p.reader); err != nil {
			select {
			case <-p.ctx.Done():
				_ = p.close()
				err = ErrServerClosed
				return
			default:
			}
			var ner net.Error
			if errors.As(err, &ner) && ner.Timeout() {
				_ = p.close()
				err = ErrLoginTimeout
			}
			return
		}
		if !p.codec.isTCPFrame() || !p.codec.isFromClient() || !p.codec.needReply() || p.codec.isResp() {
			p.errLog("wait login skip invalid frame ip=%s topic=%s", p.remoteIP, p.codec.getTopic())
			continue
		}
		if p.codec.getTopic() != loginReqTopic {
			err = ErrNeedReLogin
			return
		}
		var loginReq *LoginReq
		if loginReq, err = p.codec.getLoginReq(); err != nil {
			return
		}
		if err = loginReq.verify(pwd, p.nct); err != nil {
			return
		}
		if loginReq.SlaveId != p.codec.slaveId {
			err = ErrSlaveIDMismatch
			return
		}
		p.slaveId, p.heartBeatInterval, p.latestHB = loginReq.SlaveId, loginReq.HeartBeatTs, time.Now().Unix()
		_ = p.conn.SetReadDeadline(time.Time{})
		return loginReq.SlaveId, nil
	}
}

// loginResp 按当前帧 seq 回 login_resp；err!=nil 时 code=500。
func (p *clientPeer) loginResp(err error) error {
	lr := buildLoginResp(err)
	data, err := json.Marshal(lr)
	if err != nil {
		return err
	}
	ff, err := p.buildFrame(true, true, false, true, p.codec.seq, loginRespTopic, data)
	if err != nil {
		return err
	}
	//发送
	return p.write(ff)
}

// clientNeedReLogin 通知对端 need_re_login_req，随后由调用方关连接。
func (p *clientPeer) clientNeedReLogin() error {
	ff, err := p.buildFrame(true, true, false, false, p.codec.seq, needReLoginReqTopic, nil)
	if err != nil {
		return err
	}
	return p.write(ff)
}

// write 编码并写出一帧；与业务发送、心跳应答共用写锁。
func (p *clientPeer) write(ff *frame) (err error) {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if p.conn == nil {
		err = ErrNotConnected
		return
	}
	data, dataBuf, err := ff.encode()
	if err != nil {
		return err
	}
	defer putByteBuf(dataBuf)
	if err := p.conn.SetWriteDeadline(time.Now().Add(time.Second * 3)); err != nil {
		return err
	}
	_, err = p.conn.Write(data)
	return
}

// deliverReply 若有人在等该 seq，把 payload 交给 SendTCP 并返回 true（不再当业务无回复包处理）。
func (p *clientPeer) deliverReply(seq uint16, topic string, data []byte) bool {
	p.waitMu.Lock()
	defer p.waitMu.Unlock()
	ch, ok := p.waiters[seq]
	if !ok {
		return false
	}
	select {
	case ch <- tcpReply{topic: topic, data: append([]byte(nil), data...)}:
	default:
	}
	return true
}

// sendTCPNoReply 向该客户端发 TCP，不需回复。
func (p *clientPeer) sendTCPNoReply(topic string, data []byte) error {
	_, _, err := p.sendTCP(topic, data, 0)
	return err
}

// sendTCP 向该客户端发 TCP。timeout==0 不等回复；>0 则 needReply 并等待应答。
func (p *clientPeer) sendTCP(topic string, data []byte, timeout time.Duration) (respTopic string, respData []byte, err error) {
	if isReservedTopic(topic) {
		return "", nil, ErrReservedTopic
	}
	return p.sendTCPFrame(topic, data, timeout)
}

// sendControl 下发 ctrl_req（保留 topic）。timeout==0 不等回复；>0 等同 seq 的 ctrl_resp。
func (p *clientPeer) sendControl(data []byte, timeout time.Duration) (respTopic string, respData []byte, err error) {
	return p.sendTCPFrame(controlReqTopic, data, timeout)
}

// sendTCPFrame 组 TCP req 帧并写出；timeout>0 时按 seq 等 resp。
func (p *clientPeer) sendTCPFrame(topic string, data []byte, timeout time.Duration) (respTopic string, respData []byte, err error) {
	needReply := timeout > 0
	seqNum := p.seq.get()
	ff, err := p.buildFrame(true, true, needReply, false, seqNum, topic, data)
	if err != nil {
		return "", nil, err
	}
	if !needReply {
		return "", nil, p.write(ff)
	}
	ch := make(chan tcpReply, 1)
	p.waitMu.Lock()
	p.waiters[seqNum] = ch
	p.waitMu.Unlock()
	defer func() {
		p.waitMu.Lock()
		delete(p.waiters, seqNum)
		p.waitMu.Unlock()
	}()
	if err = p.write(ff); err != nil {
		return "", nil, err
	}
	select {
	case r, ok := <-ch:
		if !ok {
			return "", nil, ErrNotConnected
		}
		return r.topic, r.data, nil
	case <-time.After(timeout):
		return "", nil, ErrReplyTimeout
	case <-p.ctx.Done():
		return "", nil, ErrNotConnected
	}
}

// exec 登录成功后的 TCP 读循环：先查心跳丢失，再查 data_sync 闲置，再解码业务帧。
func (p *clientPeer) exec(closeCallBack closeOneClientFunc, handle ServerHandler, syncIdleExpired func(byte) bool) {
	var err error
	for {
		// 心跳丢失优先：超过 3 个心跳周期无 hb_req 走 Unexpected，不走 SyncIdle。
		if p.latestHB+3*p.heartBeatInterval < time.Now().Unix() {
			closeCallBack(p, false, ErrHeartbeatLost)
			return
		}
		// 心跳还在但太久没成功 data_sync：踢线并 ClientSyncIdleHandle。
		if syncIdleExpired != nil && syncIdleExpired(p.slaveId) {
			closeCallBack(p, false, ErrSyncIdle)
			return
		}
		_ = p.conn.SetReadDeadline(time.Now().Add(time.Second * 3))
		err = p.codec.decode(p.reader)
		if err != nil {
			// 先看是不是 ctx 取消
			select {
			case <-p.ctx.Done():
				return
			default:
			}
			var ner net.Error
			if errors.As(err, &ner) && ner.Timeout() {
				continue
			} else {
				p.errLog("tcp read error ip=%s slaveId=%d: %v", p.remoteIP, p.slaveId, err)
				//错误了，需要判断一下是不是需要断联的
				if handle.ClientReadErrorHandle(p.remoteIP, p.slaveId, err) {
					closeCallBack(p, false, err)
					return
				}
				continue
			}
		}
		//校验一下客户端是否是错误的
		if p.slaveId != p.codec.slaveId {
			//slaveId不一致,断开连接
			p.errLog("tcp slaveId mismatch ip=%s expect=%d got=%d", p.remoteIP, p.slaveId, p.codec.slaveId)
			closeCallBack(p, false, ErrSlaveIDMismatch)
			return
		}
		if !p.codec.isTCPFrame() || !p.codec.isFromClient() {
			p.errLog("tcp frame rejected ip=%s slaveId=%d topic=%s", p.remoteIP, p.slaveId, p.codec.getTopic())
			continue
		}

		//开始解析
		topic := p.flushSEQ().codec.getTopic()
		switch topic {
		case heartBeatReqTopic: //心跳请求的topic
			if hbReq, hbErr := p.codec.getHeartBeatReq(); hbErr != nil {
				p.errLog("tcp heartbeat decode failed ip=%s slaveId=%d: %v", p.remoteIP, p.slaveId, hbErr)
				continue
			} else if hbReq.SlaveId != p.slaveId {
				p.errLog("tcp heartbeat sid mismatch ip=%s expect=%d got=%d", p.remoteIP, p.slaveId, hbReq.SlaveId)
				continue
			} else {
				p.latestHB = time.Now().Unix()
				//响应心跳
				ver := hbReq.verify(p.nct)
				resp := buildHeartBeatResp(ver)
				if data, mErr := json.Marshal(resp); mErr != nil {
					p.errLog("tcp heartbeat marshal resp failed ip=%s slaveId=%d: %v", p.remoteIP, p.slaveId, mErr)
					continue
				} else {
					if ff, bErr := p.buildFrame(true, true, false, true, p.codec.seq, heartBeatRespTopic, data); bErr != nil {
						p.errLog("tcp heartbeat build resp failed ip=%s slaveId=%d: %v", p.remoteIP, p.slaveId, bErr)
						continue
					} else if wErr := p.write(ff); wErr != nil {
						p.errLog("tcp heartbeat write resp failed ip=%s slaveId=%d: %v", p.remoteIP, p.slaveId, wErr)
					}
				}
				//通知回调，说明有一个客户端的时间是错误的
				if ver {
					handle.ClientTimeWarnHandle(p.remoteIP, p.slaveId, hbReq.Ts, time.Now().Unix())
				}
			}
		case logoutReqTopic: //退出登录请求的topic,不需要回复，直接断开得了
			closeCallBack(p, true, nil)
			return
		case dataSyncTopic: //数据同步只走 UDP
			p.errLog("tcp data_sync ignored ip=%s slaveId=%d", p.remoteIP, p.slaveId)
			continue
		default:
			data := p.codec.getData()
			if p.codec.needReply() {
				if p.codec.isResp() {
					p.errLog("tcp reject needReply resp ip=%s slaveId=%d topic=%s", p.remoteIP, p.slaveId, topic)
					continue
				}
				respTopic, resp := handle.ReceivedClientReplyMsgHandle(p.remoteIP, p.slaveId, topic, data)
				if strings.TrimSpace(respTopic) == "" {
					p.infoLog("tcp reply skipped empty topic ip=%s slaveId=%d reqTopic=%s seq=%d", p.remoteIP, p.slaveId, topic, p.codec.seq)
					continue
				}
				ff, fErr := p.buildFrame(true, true, false, true, p.codec.seq, respTopic, resp)
				if fErr != nil {
					p.errLog("tcp reply build failed ip=%s slaveId=%d topic=%s: %v", p.remoteIP, p.slaveId, respTopic, fErr)
					continue
				}
				if wErr := p.write(ff); wErr != nil {
					p.errLog("tcp reply write failed ip=%s slaveId=%d topic=%s: %v", p.remoteIP, p.slaveId, respTopic, wErr)
				}
				continue
			}
			if p.codec.isResp() {
				// 本端 SendTCP 在等的应答；无 waiter（超时迟到等）直接丢弃，不当业务无回复包。
				if p.deliverReply(p.codec.seq, topic, data) {
					continue
				}
				p.errLog("tcp orphan resp dropped ip=%s slaveId=%d topic=%s seq=%d", p.remoteIP, p.slaveId, topic, p.codec.seq)
				continue
			}
			handle.ReceivedClientNoReplyMsgHandle(p.remoteIP, p.slaveId, topic, data)
		}
	}
}
