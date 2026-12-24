package go_echo

import (
	"fmt"
	"net"
	"slices"
	"testing"
	"time"
)

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

type testServerHandler struct {
	snap    chan *DataSnap
	reply   chan string
	noReply chan string
	udp     chan string
	logout  chan byte
}

func newTestServerHandler() *testServerHandler {
	return &testServerHandler{
		snap:    make(chan *DataSnap, 8),
		reply:   make(chan string, 8),
		noReply: make(chan string, 8),
		udp:     make(chan string, 8),
		logout:  make(chan byte, 8),
	}
}

func (h *testServerHandler) TCPAcceptOrUDPReadErrorHandle(error) bool { return false }
func (h *testServerHandler) ClientLoginHandle(string, byte)           {}
func (h *testServerHandler) ClientLoginErrorHandle(string, error)     {}
func (h *testServerHandler) ClientSyncIdleHandle(string, byte)        {}
func (h *testServerHandler) ClientReadErrorHandle(string, byte, error) bool {
	return true
}
func (h *testServerHandler) ClientUnexpectedDisConnHandle(string, byte, error) {}
func (h *testServerHandler) ClientTimeWarnHandle(string, byte, int64, int64)   {}
func (h *testServerHandler) ClientInitiativeDisConnHandle(_ string, slaveId byte) {
	h.logout <- slaveId
}
func (h *testServerHandler) ReceivedClientNoReplyMsgHandle(_ string, _ byte, topic string, _ []byte) {
	h.noReply <- topic
}
func (h *testServerHandler) ReceivedClientReplyMsgHandle(_ string, _ byte, topic string, _ []byte) (string, []byte) {
	h.reply <- topic
	return "cmd_resp", []byte("pong")
}
func (h *testServerHandler) ReceivedUDPMsgHandle(_ string, _ byte, topic string, _ []byte) {
	h.udp <- topic
}
func (h *testServerHandler) ReceivedDataSnapHandle(_ string, _ byte, snaps []*DataSnap) {
	for _, s := range snaps {
		h.snap <- s
	}
}

type testClientHandler struct {
	login   chan bool
	resp    chan string
	push    chan string
	control chan string
	errn    int
}

func newTestClientHandler() *testClientHandler {
	return &testClientHandler{
		login:   make(chan bool, 8),
		resp:    make(chan string, 8),
		push:    make(chan string, 8),
		control: make(chan string, 8),
	}
}

func (h *testClientHandler) OnLoginHandle(ok bool, _ string) { h.login <- ok }
func (h *testClientHandler) OnErrorHandle(error)             { h.errn++ }
func (h *testClientHandler) OnTCPReqHandle(_ uint16, topic string, _ []byte) (string, []byte) {
	return topic + "_ack", []byte("ack")
}
func (h *testClientHandler) OnTCPRespHandle(_ uint16, topic string, _ []byte) { h.resp <- topic }
func (h *testClientHandler) OnTCPPushHandle(_ uint16, topic string, _ []byte) { h.push <- topic }
func (h *testClientHandler) OnControlHandle(devType, devCode, tag string, _ byte, _ *Value) error {
	h.control <- devType + "/" + devCode + "/" + tag
	return nil
}
func (h *testClientHandler) OnTimeWarnHandle(int64) {}

func startServer(t *testing.T, h *testServerHandler, allow ...string) (*EchoServer, int) {
	t.Helper()
	port := freePort(t)
	srv := NewEchoServer("127.0.0.1", port, "pwd", 3*time.Second, h)
	srv.BindInfoLog(func(string, ...any) {}).BindErrorLog(func(string, ...any) {})
	srv.SetSyncIdle(600)
	if len(allow) > 0 {
		srv.SetAllowIPs(allow...)
	}
	if err := srv.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.Close() })
	return srv, port
}

func waitBool(t *testing.T, ch <-chan bool, want bool, msg string) {
	t.Helper()
	select {
	case ok := <-ch:
		if ok != want {
			t.Fatalf("%s: got login=%v want %v", msg, ok, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: timeout", msg)
	}
}

func TestOpenRequiresSyncIdle(t *testing.T) {
	h := newTestServerHandler()
	srv := NewEchoServer("127.0.0.1", freePort(t), "pwd", time.Second, h)
	srv.BindInfoLog(func(string, ...any) {}).BindErrorLog(func(string, ...any) {})
	if err := srv.Open(); err != ErrInvalidSyncIdle {
		t.Fatalf("no SetSyncIdle: %v", err)
	}
	srv.SetSyncIdle(4)
	if err := srv.Open(); err != ErrInvalidSyncIdle {
		t.Fatalf("T=4: %v", err)
	}
	srv.SetSyncIdle(601)
	if err := srv.Open(); err != ErrInvalidSyncIdle {
		t.Fatalf("T=601: %v", err)
	}
}

func TestDataQueueBatchAndTick(t *testing.T) {
	q := NewDataQueue(2, 4, 30*time.Millisecond)
	defer q.Close()

	a := BuildDataSnap("t", "1").AppendData("x", 1, 1)
	b := BuildDataSnap("t", "2").AppendData("y", 2, 1)
	if err := q.Push(a); err != nil {
		t.Fatal(err)
	}
	if err := q.Push(b); err != nil {
		t.Fatal(err)
	}
	select {
	case batch := <-q.OutChannel():
		if len(batch) != 2 {
			t.Fatalf("batch size=%d want 2", len(batch))
		}
	case <-time.After(time.Second):
		t.Fatal("size flush timeout")
	}

	c := BuildDataSnap("t", "3")
	if err := q.Push(c); err != nil {
		t.Fatal(err)
	}
	select {
	case batch := <-q.OutChannel():
		if len(batch) != 1 || batch[0].DevCode != "3" {
			t.Fatalf("tick flush got %#v", batch)
		}
	case <-time.After(time.Second):
		t.Fatal("tick flush timeout")
	}
}

func TestClientServerLoginSyncTCP(t *testing.T) {
	sh := newTestServerHandler()
	srv, port := startServer(t, sh, "127.0.0.1")

	ch := newTestClientHandler()
	cli := NewEchoClient("127.0.0.1", port, 1, "pwd", 2, ch)
	if err := cli.Connect(); err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	waitBool(t, ch.login, true, "login")
	if !cli.IsConnected() || !cli.IsLoggedIn() {
		t.Fatal("expected connected")
	}
	if ip := srv.LoggedClients()[1]; ip != "127.0.0.1" {
		t.Fatalf("LoggedClients=%v", srv.LoggedClients())
	}

	snap := BuildDataSnap("meter", "001").AppendData("ua", 220.1, time.Now().Unix())
	if err := cli.SyncData(snap); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-sh.snap:
		if got.DevType != "meter" || got.DevCode != "001" || len(got.Items) != 1 {
			t.Fatalf("snap=%+v", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SyncData not received")
	}

	s1 := BuildDataSnap("meter", "a").AppendData("x", 1, 1)
	s2 := BuildDataSnap("meter", "b").AppendData("y", 2, 1)
	if err := cli.SyncData(s1, s2); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"a", "b"} {
		select {
		case got := <-sh.snap:
			if got.DevCode != want {
				t.Fatalf("batch snap dc=%s want %s", got.DevCode, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("batch SyncData missing %s", want)
		}
	}

	if err := cli.SendUDP("raw_udp", []byte("u")); err != nil {
		t.Fatal(err)
	}
	select {
	case topic := <-sh.udp:
		if topic != "raw_udp" {
			t.Fatalf("udp topic=%s", topic)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SendUDP not received")
	}

	seq, err := cli.SendTCP("cmd", []byte("ping"), true)
	if err != nil {
		t.Fatal(err)
	}
	_ = seq
	select {
	case topic := <-sh.reply:
		if topic != "cmd" {
			t.Fatalf("reply topic=%s", topic)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SendTCP reply path not received")
	}
	select {
	case topic := <-ch.resp:
		if topic != "cmd_resp" {
			t.Fatalf("client resp topic=%s", topic)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("OnTCPRespHandle timeout")
	}

	if _, err := cli.SendTCP("evt", []byte("e"), false); err != nil {
		t.Fatal(err)
	}
	select {
	case topic := <-sh.noReply:
		if topic != "evt" {
			t.Fatalf("noreply topic=%s", topic)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SendTCP no-reply not received")
	}

	respTopic, respData, err := srv.SendTCP(1, "push", []byte("n"), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if respTopic != "push_ack" || string(respData) != "ack" {
		t.Fatalf("SendTCP wait got %s %s", respTopic, respData)
	}

	if err := srv.SendTCPNoReply(1, "notice", []byte("hi")); err != nil {
		t.Fatal(err)
	}
	select {
	case topic := <-ch.push:
		if topic != "notice" {
			t.Fatalf("push topic=%s", topic)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SendTCPNoReply not received")
	}
	select {
	case topic := <-ch.resp:
		t.Fatalf("push should not hit OnTCPRespHandle, got %s", topic)
	default:
	}

	if err := srv.SendControlNoReply(1, "meter", "001", "sw", 1, true); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-ch.control:
		if got != "meter/001/sw" {
			t.Fatalf("control push=%s", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SendControlNoReply not received")
	}
	if err := srv.SendControl(1, "meter", "002", "sw", 1, int64(1), 2*time.Second); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-ch.control:
		if got != "meter/002/sw" {
			t.Fatalf("control reply=%s", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SendControl not received")
	}

	cli.Close()
	select {
	case id := <-sh.logout:
		if id != 1 {
			t.Fatalf("logout slaveId=%d", id)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("logout not received")
	}
}

func TestAllowIPsRejectsOtherHost(t *testing.T) {
	sh := newTestServerHandler()
	_, port := startServer(t, sh, "8.8.8.8")

	ch := newTestClientHandler()
	cli := NewEchoClient("127.0.0.1", port, 2, "pwd", 2, ch)
	done := make(chan error, 1)
	go func() { done <- cli.Connect() }()
	t.Cleanup(func() { cli.Close() })

	waitBool(t, ch.login, false, "whitelist reject")
	cli.Close()
	select {
	case <-done:
	case <-time.After(8 * time.Second):
		t.Fatal("Connect did not return after Close")
	}
	if cli.IsConnected() {
		t.Fatal("should not be connected")
	}
}

func TestSyncDataLatency(t *testing.T) {
	const (
		warmup = 20
		rounds = 500
	)
	sh := newTestServerHandler()
	sh.snap = make(chan *DataSnap, 8)
	_, port := startServer(t, sh, "127.0.0.1")

	ch := newTestClientHandler()
	cli := NewEchoClient("127.0.0.1", port, 1, "pwd", 2, ch)
	if err := cli.Connect(); err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	waitBool(t, ch.login, true, "login")

	snap := BuildDataSnap("meter", "001").AppendData("ua", 220.1, time.Now().Unix())
	for i := 0; i < warmup; i++ {
		if err := cli.SyncData(snap); err != nil {
			t.Fatal(err)
		}
		select {
		case <-sh.snap:
		case <-time.After(3 * time.Second):
			t.Fatal("warmup SyncData timeout")
		}
	}

	sendNs := make([]time.Duration, 0, rounds)
	e2eNs := make([]time.Duration, 0, rounds)
	var lost int
	for i := 0; i < rounds; i++ {
		start := time.Now()
		if err := cli.SyncData(snap); err != nil {
			t.Fatal(err)
		}
		sendNs = append(sendNs, time.Since(start))
		select {
		case <-sh.snap:
			e2eNs = append(e2eNs, time.Since(start))
		case <-time.After(3 * time.Second):
			lost++
		}
	}
	if lost > 0 {
		t.Fatalf("udp lost %d/%d", lost, rounds)
	}
	t.Log(fmtLatency("SyncData send (marshal+udp write)", sendNs))
	t.Log(fmtLatency("SyncData e2e (send → server handle)", e2eNs))
}

func fmtLatency(title string, samples []time.Duration) string {
	if len(samples) == 0 {
		return title + ": no samples"
	}
	cp := append([]time.Duration(nil), samples...)
	slices.Sort(cp)
	var sum time.Duration
	for _, d := range cp {
		sum += d
	}
	n := len(cp)
	pct := func(p int) time.Duration {
		i := p * (n - 1) / 100
		return cp[i]
	}
	return fmt.Sprintf("%s n=%d min=%s p50=%s p95=%s p99=%s max=%s avg=%s",
		title, n, cp[0], pct(50), pct(95), pct(99), cp[n-1], sum/time.Duration(n))
}
