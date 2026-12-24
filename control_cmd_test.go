package go_echo

import (
	"math"
	"testing"
)

func TestControlCmdSetValue(t *testing.T) {
	var c controlCmd
	for _, v := range []any{
		true, "x",
		int(1), int8(1), int16(1), int32(1), int64(1),
		uint(1), uint8(1), uint16(1), uint32(1), uint64(1),
		float32(1.5), float64(1.5),
		[]byte{1, 2},
	} {
		if err := c.SetValue(v); err != nil {
			t.Fatalf("%T: %v", v, err)
		}
		if c.Value == nil || c.Value.value == nil {
			t.Fatalf("%T: value not set", v)
		}
	}

	if err := c.SetValue(nil); err != ErrUnsupportedDataValue {
		t.Fatalf("nil: %v", err)
	}
	if err := c.SetValue(struct{}{}); err != ErrUnsupportedDataValue {
		t.Fatalf("struct: %v", err)
	}
	if err := c.SetValue(math.NaN()); err != ErrUnsupportedDataValue {
		t.Fatalf("NaN: %v", err)
	}
	if err := (*controlCmd)(nil).SetValue(1); err != ErrNilControlCmd {
		t.Fatalf("nil recv: %v", err)
	}
}

func TestValueGetByteValueRange(t *testing.T) {
	var c controlCmd
	if err := c.SetValue(278); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Value.GetByteValue(); err != ErrControlValueRange {
		t.Fatalf("278 -> GetByteValue: %v want ErrControlValueRange", err)
	}
	if err := c.SetValue(200); err != nil {
		t.Fatal(err)
	}
	b, err := c.Value.GetByteValue()
	if err != nil || b != 200 {
		t.Fatalf("got %d %v", b, err)
	}
	if err := c.SetValue(true); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Value.GetByteValue(); err != ErrControlValueType {
		t.Fatalf("bool -> GetByteValue: %v", err)
	}
	if _, err := (*Value)(nil).GetByteValue(); err != ErrNilValue {
		t.Fatalf("nil Value: %v", err)
	}
}

func TestControlCmdVerify(t *testing.T) {
	ok := &controlCmd{DevType: "meter", DevCode: "001", Tag: "sw"}
	if err := ok.SetValue(true); err != nil {
		t.Fatal(err)
	}
	if err := ok.verify(); err != nil {
		t.Fatal(err)
	}
	if ok.Retry != 1 {
		t.Fatalf("Retry default got %d want 1", ok.Retry)
	}

	if err := (*controlCmd)(nil).verify(); err != ErrNilControlCmd {
		t.Fatalf("nil: %v", err)
	}
	if err := (&controlCmd{DevType: "m", DevCode: "1", Tag: ""}).verify(); err != ErrEmptyControlField {
		t.Fatalf("empty tag: %v", err)
	}
	if err := (&controlCmd{DevType: "m", DevCode: "1", Tag: "t"}).verify(); err != ErrNilValue {
		t.Fatalf("nil value: %v", err)
	}
}
