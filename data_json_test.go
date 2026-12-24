package go_echo

import (
	"encoding/json"
	"math"
	"testing"
)

func TestMarshalDataSnaps(t *testing.T) {
	s := BuildDataSnap("meter", "001").
		AppendData("ua", 220.1, 1730000000).
		AppendData("n", int64(3), 1730000000).
		AppendData("ok", true, 1730000000).
		AppendData("name", "a\"b", 1730000000).
		AppendData("bin", []byte{1, 2}, 1730000000)
	raw, rawBuf, err := marshalDataSnaps([]*DataSnap{s})
	if err != nil {
		t.Fatal(err)
	}
	defer putByteBuf(rawBuf)
	got, err := unmarshalDataSnaps(raw)
	if err != nil {
		t.Fatalf("unmarshal %s: %v", raw, err)
	}
	if len(got) != 1 || got[0].DevType != "meter" || got[0].DevCode != "001" || len(got[0].Items) != 5 {
		t.Fatalf("got=%+v raw=%s", got, raw)
	}
	if got[0].Items[0].Value.(float64) != 220.1 {
		t.Fatalf("float %v", got[0].Items[0].Value)
	}
	if got[0].Items[1].Value.(int64) != 3 {
		t.Fatalf("int64 became %T %v", got[0].Items[1].Value, got[0].Items[1].Value)
	}
	if got[0].Items[2].Value.(bool) != true {
		t.Fatal("bool")
	}
	if got[0].Items[3].Value.(string) != `a"b` {
		t.Fatalf("string %v", got[0].Items[3].Value)
	}
	if got[0].Items[4].Value.(string) != "AQI=" {
		t.Fatalf("[]byte base64 %v", got[0].Items[4].Value)
	}
	if _, err := json.Marshal(got); err != nil {
		t.Fatal(err)
	}
}

func TestMarshalDataSnapsRejects(t *testing.T) {
	s := BuildDataSnap("t", "1").AppendData("x", struct{}{}, 1)
	if _, pb, err := marshalDataSnaps([]*DataSnap{s}); err != ErrUnsupportedDataValue {
		t.Fatalf("err=%v", err)
	} else {
		putByteBuf(pb)
	}
	s2 := BuildDataSnap("t", "1").AppendData("x", math.NaN(), 1)
	if _, pb, err := marshalDataSnaps([]*DataSnap{s2}); err != ErrUnsupportedDataValue {
		t.Fatalf("nan err=%v", err)
	} else {
		putByteBuf(pb)
	}
}

func TestDecodeBytesUDPFrame(t *testing.T) {
	fb := buildClientFrameBuilder(1)
	ff, err := fb.buildFrame(false, false, false, false, 7, dataSyncTopic, []byte(`[]`))
	if err != nil {
		t.Fatal(err)
	}
	raw, pb, err := ff.encode()
	if err != nil {
		t.Fatal(err)
	}
	defer putByteBuf(pb)
	var got frame
	if err := got.decodeBytes(raw); err != nil {
		t.Fatal(err)
	}
	if !got.isUDPFrame() || !got.isFromClient() || got.getTopic() != dataSyncTopic || string(got.getData()) != `[]` || got.seq != 7 {
		t.Fatalf("got topic=%s data=%s seq=%d", got.getTopic(), got.getData(), got.seq)
	}
	if err := got.decodeBytes([]byte{0x00, 0x01, 0x02}); err != ErrBadFrame {
		t.Fatalf("bad frame err=%v", err)
	}
}

func TestUnmarshalDataSnapsRejects(t *testing.T) {
	if _, err := unmarshalDataSnaps([]byte(`{}`)); err != ErrBadDataSyncJSON {
		t.Fatalf("err=%v", err)
	}
	if _, err := unmarshalDataSnaps([]byte(`[{"dt":1}]`)); err != ErrBadDataSyncJSON {
		t.Fatalf("err=%v", err)
	}
}
