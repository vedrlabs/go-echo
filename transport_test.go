package go_echo

import (
	"net"
	"sync/atomic"
	"testing"
	"time"
)

type serverTestHandler struct {
	connects atomic.Int32
	logins   atomic.Int32
	tcpReq   atomic.Int32
	udpReq   atomic.Int32
}

func (h *serverTestHandler) OnTCPConnect(peer *Peer) { h.connects.Add(1) }
func (h *serverTestHandler) OnDisconnect(peer *Peer) {}
func (h *serverTestHandler) OnLogin(peer *Peer, orgID byte) bool {
	h.logins.Add(1)
	return true
}

func (h *serverTestHandler) OnTCPReq(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc) {
	h.tcpReq.Add(1)
	_ = peer.SendTCPResp(orgID, res, seq, map[string]string{"ok": "tcp"})
}

func (h *serverTestHandler) OnTCPResp(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc) {
}

func (h *serverTestHandler) OnUDPReq(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc) {
	h.udpReq.Add(1)
	_ = peer.SendUDPResp(orgID, res, seq, map[string]string{"ok": "udp"})
}

func (h *serverTestHandler) OnUDPResp(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc) {
}

func (h *serverTestHandler) OnError(peer *Peer, err error) bool { return false }

type clientTestHandler struct {
	connects   atomic.Int32
	tcpResp    atomic.Int32
	udpResp    atomic.Int32
	loginResp  atomic.Int32
	businessOK atomic.Int32
}

func (h *clientTestHandler) OnTCPConnect(peer *Peer) { h.connects.Add(1) }
func (h *clientTestHandler) OnDisconnect(peer *Peer) {}

func (h *clientTestHandler) OnTCPReq(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc) {
}

func (h *clientTestHandler) OnTCPResp(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc) {
	h.tcpResp.Add(1)
	if string(res) == ResLogin {
		var code int
		if unmarshal(&code) == nil && code == LoginCodeOK {
			h.loginResp.Add(1)
		}
		return
	}
	h.businessOK.Add(1)
}

func (h *clientTestHandler) OnUDPReq(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc) {
}

func (h *clientTestHandler) OnUDPResp(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc) {
	h.udpResp.Add(1)
}

func (h *clientTestHandler) OnError(peer *Peer, err error) bool { return false }

type rejectLoginHandler struct {
	serverTestHandler
	disconnects atomic.Int32
	udpSeen     atomic.Int32
}

func (h *rejectLoginHandler) OnLogin(peer *Peer, orgID byte) bool {
	h.logins.Add(1)
	return false
}
func (h *rejectLoginHandler) OnDisconnect(peer *Peer) { h.disconnects.Add(1) }
func (h *rejectLoginHandler) OnUDPReq(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc) {
	h.udpSeen.Add(1)
}
func (h *rejectLoginHandler) OnError(peer *Peer, err error) bool { return false }

type reconnectClientHandler struct {
	clientTestHandler
	loginFail atomic.Int32
}

func (h *reconnectClientHandler) OnError(peer *Peer, err error) bool { return true }

func (h *reconnectClientHandler) OnTCPResp(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc) {
	if string(res) == ResLogin {
		var code int
		if unmarshal(&code) == nil && code == LoginCodeFail {
			h.loginFail.Add(1)
		}
		return
	}
	h.clientTestHandler.OnTCPResp(peer, orgID, res, data, seq, needReply, unmarshal)
}

func TestOnLoginFalseClosesAndDropsUDP(t *testing.T) {
	sh := &rejectLoginHandler{}
	srv := NewServer(19091, 19091)
	srv.SetHandler(sh)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	ch := &reconnectClientHandler{}
	cli := NewClient("127.0.0.1", 19091, 19091, 9)
	cli.SetHandler(ch)
	cli.SetReconnectDelay(30 * time.Millisecond)
	if err := cli.Start(); err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && (sh.disconnects.Load() == 0 || ch.loginFail.Load() == 0) {
		time.Sleep(10 * time.Millisecond)
	}
	if sh.logins.Load() == 0 {
		t.Fatal("expected OnLogin")
	}
	if ch.loginFail.Load() == 0 {
		t.Fatal("expected login resp data=500")
	}
	if ch.loginResp.Load() != 0 {
		t.Fatal("rejected login must not report success")
	}
	if sh.disconnects.Load() == 0 {
		t.Fatal("expected TCP disconnect after OnLogin false")
	}

	// 即便客户端强行凑出 UDP 包，未入表也应被丢弃
	raw, err := encodeReq(9, []byte("sneak"), false, map[string]int{"n": 1})
	if err != nil {
		t.Fatal(err)
	}
	udp, err := net.Dial("udp", "127.0.0.1:19091")
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	if _, err := udp.Write(raw); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if sh.udpSeen.Load() != 0 {
		t.Fatalf("UDP from offline org must be dropped, got %d", sh.udpSeen.Load())
	}
}

func TestServerClientTCPAndUDP(t *testing.T) {
	sh := &serverTestHandler{}
	srv := NewServer(19090, 19090)
	srv.SetHandler(sh)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	ch := &clientTestHandler{}
	cli := NewClient("127.0.0.1", 19090, 19090, 7)
	cli.SetHandler(ch)
	cli.SetReconnectDelay(50 * time.Millisecond)
	if err := cli.Start(); err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && (ch.connects.Load() == 0 || ch.loginResp.Load() == 0 || sh.logins.Load() == 0) {
		time.Sleep(10 * time.Millisecond)
	}
	if ch.connects.Load() == 0 || ch.loginResp.Load() == 0 || sh.logins.Load() == 0 {
		t.Fatalf("login not done connects=%d loginResp=%d logins=%d", ch.connects.Load(), ch.loginResp.Load(), sh.logins.Load())
	}

	// 服务端按 orgId 主动推送
	if err := srv.SendTCPReq(7, []byte("push"), false, map[string]string{"from": "srv"}); err != nil {
		t.Fatal(err)
	}

	p := cli.Peer()
	if p == nil {
		t.Fatal("nil peer")
	}
	if err := p.SendTCPReq(7, []byte("r1"), true, map[string]int{"n": 1}); err != nil {
		t.Fatal(err)
	}
	if err := p.SendUDPReq(7, []byte("r2"), false, map[string]int{"n": 2}); err != nil {
		t.Fatal(err)
	}
	if err := p.SendTCPReq(7, []byte(ResLogin), false, map[string]int{}); err != ErrReservedRes {
		t.Fatalf("want ErrReservedRes got %v", err)
	}

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sh.tcpReq.Load() >= 1 && sh.udpReq.Load() >= 1 && ch.businessOK.Load() >= 1 && ch.udpResp.Load() >= 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout tcpReq=%d udpReq=%d businessOK=%d udpResp=%d",
		sh.tcpReq.Load(), sh.udpReq.Load(), ch.businessOK.Load(), ch.udpResp.Load())
}
