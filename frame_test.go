package go_echo

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	in := (&Frame{}).BindMessage(1, []byte("demo"), []byte("ping")).AsReq(false)
	raw, err := in.Encode()
	if err != nil {
		t.Fatal(err)
	}
	// seq=0, req, needReply=0 → flags 0x0000
	wantPrefix := []byte{
		0x68, 0x65, 0x63, 0x68, 0x6F, 0x01,
		0x00, 0x00, // flags
		0x00, 0x04, 0x64, 0x65, 0x6D, 0x6F,
		0x00, 0x00, 0x00, 0x04, 0x70, 0x69, 0x6E, 0x67,
	}
	if len(raw) != len(wantPrefix)+2 {
		t.Fatalf("len=%d raw=% X", len(raw), raw)
	}
	if !bytes.Equal(raw[:len(wantPrefix)], wantPrefix) {
		t.Fatalf("prefix\n got: % X\nwant: % X", raw[:len(wantPrefix)], wantPrefix)
	}
	crc := (&Frame{}).crc16Modbus(wantPrefix)
	if binary.BigEndian.Uint16(raw[len(wantPrefix):]) != crc {
		t.Fatalf("crc got % X want %04X", raw[len(wantPrefix):], crc)
	}

	out := &Frame{}
	if err := out.Decode(raw); err != nil {
		t.Fatal(err)
	}
	outOrg, outRes, outData := out.Message()
	inOrg, inRes, inData := in.Message()
	if outOrg != inOrg || !bytes.Equal(outRes, inRes) || !bytes.Equal(outData, inData) {
		t.Fatalf("roundtrip mismatch: org=%d res=%q data=%q", outOrg, outRes, outData)
	}
	if !out.IsReq() || out.IsResp() || out.NeedReply() || out.Seq() != 0 {
		t.Fatalf("dir/seq: req=%v resp=%v need=%v seq=%d", out.IsReq(), out.IsResp(), out.NeedReply(), out.Seq())
	}
}

func TestAsReqNeedReplyAndAsResp(t *testing.T) {
	f := (&Frame{}).BindMessage(1, []byte("r"), []byte("{}")).AsReq(true)
	if f.Seq() != 0 || !f.NeedReply() || !f.IsReq() {
		t.Fatalf("req0: seq=%d need=%v req=%v", f.Seq(), f.NeedReply(), f.IsReq())
	}
	raw, err := f.Encode()
	if err != nil {
		t.Fatal(err)
	}
	flags := binary.BigEndian.Uint16(raw[6:8])
	if flags != flagNeedReply {
		t.Fatalf("flags=0x%04X", flags)
	}

	f.AsReq(false) // seq=1
	if f.Seq() != 1 {
		t.Fatalf("seq want 1 got %d", f.Seq())
	}

	resp := (&Frame{}).BindMessage(1, []byte("r"), []byte(`{"ok":true}`)).AsResp(0)
	if !resp.IsResp() || resp.NeedReply() || resp.Seq() != 0 {
		t.Fatalf("resp: %+v seq=%d need=%v", resp.IsResp(), resp.Seq(), resp.NeedReply())
	}
	raw2, err := resp.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if binary.BigEndian.Uint16(raw2[6:8]) != flagResp {
		t.Fatalf("resp flags=0x%04X", binary.BigEndian.Uint16(raw2[6:8]))
	}
}

func TestEncodeBadSeq(t *testing.T) {
	f := (&Frame{}).BindMessage(1, nil, nil).AsResp(0x4000) // > 14bit
	if _, err := f.Encode(); err != ErrBadSeq {
		t.Fatalf("want ErrBadSeq got %v", err)
	}
}

func TestDecodeReaderSyncAndGarbage(t *testing.T) {
	f := (&Frame{}).BindMessage(2, []byte("ab"), []byte(`{"n":1}`)).AsReq(true)
	raw, err := f.Encode()
	if err != nil {
		t.Fatal(err)
	}
	stream := append([]byte{0x00, 0x68, 0x65, 0x63, 0x00}, raw...) // 脏数据 + 假 0x68
	stream = append(stream, raw...)                                // 再跟一帧（读一次只取第一帧）

	out := &Frame{}
	if err := out.DecodeReader(bytes.NewReader(stream)); err != nil {
		t.Fatal(err)
	}
	org, res, data := out.Message()
	if org != 2 || string(res) != "ab" || string(data) != `{"n":1}` {
		t.Fatalf("got org=%d res=%q data=%q", org, res, data)
	}
	if !out.NeedReply() || out.Seq() != 0 || !out.IsReq() {
		t.Fatalf("flags seq=%d need=%v req=%v", out.Seq(), out.NeedReply(), out.IsReq())
	}
	// Decode 成功后可直接 Encode
	if _, err := out.Encode(); err != nil {
		t.Fatal(err)
	}
}

func TestCRC16ModbusKnownVector(t *testing.T) {
	got := (*Frame)(nil).crc16Modbus([]byte{0x01, 0x03, 0x00, 0x00, 0x00, 0x0A})
	if got != 0xCDC5 {
		t.Fatalf("got 0x%04X want 0xCDC5", got)
	}
}

func TestUnmarshalData(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
		N    int    `json:"n"`
	}
	f := NewFrame(1, []byte("demo"), []byte(`{"name":"ess","n":2}`))
	var p payload
	if err := f.UnmarshalData(&p); err != nil {
		t.Fatal(err)
	}
	if p.Name != "ess" || p.N != 2 {
		t.Fatalf("got %+v", p)
	}

	f2 := &Frame{}
	if err := f2.MarshalData(1, "demo", payload{Name: "ess", N: 2}); err != nil {
		t.Fatal(err)
	}
	org, res, _ := f2.Message()
	if org != 1 || string(res) != "demo" {
		t.Fatalf("org/res got %d %q", org, res)
	}
	var p2 payload
	if err := f2.UnmarshalData(&p2); err != nil {
		t.Fatal(err)
	}
	if p2 != p {
		t.Fatalf("marshal roundtrip got %+v", p2)
	}

	f3 := &Frame{}
	if err := f3.MarshalDataBytes(1, []byte("demo"), payload{Name: "ess", N: 2}); err != nil {
		t.Fatal(err)
	}
	var p3 payload
	if err := f3.UnmarshalData(&p3); err != nil {
		t.Fatal(err)
	}
	if p3 != p {
		t.Fatalf("marshal bytes roundtrip got %+v", p3)
	}
}
