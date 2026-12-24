package go_echo

import (
	"math"
	"strings"
)

// Value 控制值包装（内层 value 未导出）。读写经 Set / GetXxxValue。
type Value struct {
	value any
}

// controlCmd 控制命令（下行，仅包内类型；用 NewControlCmd 构造）。
type controlCmd struct {
	DevType string `json:"dt"`    // 设备类型
	DevCode string `json:"dc"`    // 设备编码
	Tag     string `json:"tag"`   // 控制点位
	Retry   byte   `json:"retry"` // 控制次数；0 在 verify 时归一为 1
	Value   *Value `json:"v"`     // 由 SetValue 设置的基本类型值
}

// controlCmdResp 控制命令应答（仅包内类型）。
type controlCmdResp struct {
	DevType string `json:"dt"`   // 回显设备类型
	DevCode string `json:"dc"`   // 回显设备编码
	Tag     string `json:"tag"`  // 回显控制点位
	Code    int    `json:"code"` // 200 成功，非 200 失败
	Msg     string `json:"msg"`  // 结果说明
}

// SetValue 设置控制值。仅允许基本类型：bool、string、
// 各宽度整型（含 uint/uint64）、float32/float64（拒绝 NaN/Inf）、[]byte。
func (c *controlCmd) SetValue(v any) error {
	if c == nil {
		return ErrNilControlCmd
	}
	if c.Value == nil {
		c.Value = &Value{}
	}
	return c.Value.Set(v)
}

// verify 校验必填字段与 Value；Retry==0 时改为 1。发送前由 prepareControlPayload 调用。
func (c *controlCmd) verify() error {
	if c == nil {
		return ErrNilControlCmd
	}
	if strings.TrimSpace(c.DevType) == "" || strings.TrimSpace(c.DevCode) == "" || strings.TrimSpace(c.Tag) == "" {
		return ErrEmptyControlField
	}
	if c.Retry == 0 {
		c.Retry = 1
	}
	if c.Value == nil {
		return ErrNilValue
	}
	return validateControlValue(c.Value.value)
}

// Set 设置内部值。规则同 controlCmd.SetValue。
func (v *Value) Set(raw any) error {
	if v == nil {
		return ErrNilValue
	}
	if err := validateControlValue(raw); err != nil {
		return err
	}
	v.value = raw
	return nil
}

// validateControlValue 校验控制值是否为允许的基本类型。
func validateControlValue(v any) error {
	switch x := v.(type) {
	case nil:
		return ErrUnsupportedDataValue
	case bool, string:
		return nil
	case int, int8, int16, int32, int64:
		return nil
	case uint, uint8, uint16, uint32, uint64:
		return nil
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return ErrUnsupportedDataValue
		}
		return nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return ErrUnsupportedDataValue
		}
		return nil
	case []byte:
		return nil
	default:
		return ErrUnsupportedDataValue
	}
}

// GetBoolValue 取出 bool；value 必须本就是 bool。
func (v *Value) GetBoolValue() (bool, error) {
	if v == nil {
		return false, ErrNilValue
	}
	x, ok := v.value.(bool)
	if !ok {
		return false, ErrControlValueType
	}
	return x, nil
}

// GetStringValue 取出 string；value 必须本就是 string。
func (v *Value) GetStringValue() (string, error) {
	if v == nil {
		return "", ErrNilValue
	}
	x, ok := v.value.(string)
	if !ok {
		return "", ErrControlValueType
	}
	return x, nil
}

// GetBytesValue 取出 []byte；value 必须本就是 []byte。
func (v *Value) GetBytesValue() ([]byte, error) {
	if v == nil {
		return nil, ErrNilValue
	}
	x, ok := v.value.([]byte)
	if !ok {
		return nil, ErrControlValueType
	}
	return x, nil
}

// GetByteValue 取出 byte（0-255）。例如 value=278 返回 ErrControlValueRange。
func (v *Value) GetByteValue() (byte, error) {
	n, err := v.asInt64()
	if err != nil {
		return 0, err
	}
	if n < 0 || n > math.MaxUint8 {
		return 0, ErrControlValueRange
	}
	return byte(n), nil
}

// GetInt8Value 取出 int8（-128-127），越界返回 ErrControlValueRange。
func (v *Value) GetInt8Value() (int8, error) {
	n, err := v.asInt64()
	if err != nil {
		return 0, err
	}
	if n < math.MinInt8 || n > math.MaxInt8 {
		return 0, ErrControlValueRange
	}
	return int8(n), nil
}

// GetInt16Value 取出 int16，越界返回 ErrControlValueRange。
func (v *Value) GetInt16Value() (int16, error) {
	n, err := v.asInt64()
	if err != nil {
		return 0, err
	}
	if n < math.MinInt16 || n > math.MaxInt16 {
		return 0, ErrControlValueRange
	}
	return int16(n), nil
}

// GetInt32Value 取出 int32，越界返回 ErrControlValueRange。
func (v *Value) GetInt32Value() (int32, error) {
	n, err := v.asInt64()
	if err != nil {
		return 0, err
	}
	if n < math.MinInt32 || n > math.MaxInt32 {
		return 0, ErrControlValueRange
	}
	return int32(n), nil
}

// GetInt64Value 取出 int64；无符号过大无法落入 int64 时返回 ErrControlValueRange。
func (v *Value) GetInt64Value() (int64, error) {
	return v.asInt64()
}

// GetIntValue 取出平台 int；数值无法无损落入当前平台 int 时返回 ErrControlValueRange。
func (v *Value) GetIntValue() (int, error) {
	n, err := v.asInt64()
	if err != nil {
		return 0, err
	}
	if int64(int(n)) != n {
		return 0, ErrControlValueRange
	}
	return int(n), nil
}

// GetUint8Value 同 GetByteValue（0-255）。
func (v *Value) GetUint8Value() (uint8, error) {
	return v.GetByteValue()
}

// GetUint16Value 取出 uint16（0-65535），越界或负值返回 ErrControlValueRange。
func (v *Value) GetUint16Value() (uint16, error) {
	n, err := v.asUint64()
	if err != nil {
		return 0, err
	}
	if n > math.MaxUint16 {
		return 0, ErrControlValueRange
	}
	return uint16(n), nil
}

// GetUint32Value 取出 uint32，越界或负值返回 ErrControlValueRange。
func (v *Value) GetUint32Value() (uint32, error) {
	n, err := v.asUint64()
	if err != nil {
		return 0, err
	}
	if n > math.MaxUint32 {
		return 0, ErrControlValueRange
	}
	return uint32(n), nil
}

// GetUint64Value 取出 uint64；负值返回 ErrControlValueRange。
func (v *Value) GetUint64Value() (uint64, error) {
	return v.asUint64()
}

// GetUintValue 取出平台 uint；无法无损落入当前平台 uint 时返回 ErrControlValueRange。
func (v *Value) GetUintValue() (uint, error) {
	n, err := v.asUint64()
	if err != nil {
		return 0, err
	}
	if uint64(uint(n)) != n {
		return 0, ErrControlValueRange
	}
	return uint(n), nil
}

// GetFloat32Value 取出 float32；绝对值超过 MaxFloat32 返回 ErrControlValueRange。
func (v *Value) GetFloat32Value() (float32, error) {
	f, err := v.asFloat64()
	if err != nil {
		return 0, err
	}
	if math.Abs(f) > math.MaxFloat32 {
		return 0, ErrControlValueRange
	}
	return float32(f), nil
}

// GetFloat64Value 取出 float64；整型会提升为浮点。
func (v *Value) GetFloat64Value() (float64, error) {
	return v.asFloat64()
}

func (v *Value) asInt64() (int64, error) {
	if v == nil {
		return 0, ErrNilValue
	}
	switch x := v.value.(type) {
	case int:
		return int64(x), nil
	case int8:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case int64:
		return x, nil
	case uint:
		if uint64(x) > math.MaxInt64 {
			return 0, ErrControlValueRange
		}
		return int64(x), nil
	case uint8:
		return int64(x), nil
	case uint16:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case uint64:
		if x > math.MaxInt64 {
			return 0, ErrControlValueRange
		}
		return int64(x), nil
	case float32:
		return floatToInt64(float64(x))
	case float64:
		return floatToInt64(x)
	default:
		return 0, ErrControlValueType
	}
}

func (v *Value) asUint64() (uint64, error) {
	if v == nil {
		return 0, ErrNilValue
	}
	switch x := v.value.(type) {
	case uint:
		return uint64(x), nil
	case uint8:
		return uint64(x), nil
	case uint16:
		return uint64(x), nil
	case uint32:
		return uint64(x), nil
	case uint64:
		return x, nil
	case int:
		if x < 0 {
			return 0, ErrControlValueRange
		}
		return uint64(x), nil
	case int8:
		if x < 0 {
			return 0, ErrControlValueRange
		}
		return uint64(x), nil
	case int16:
		if x < 0 {
			return 0, ErrControlValueRange
		}
		return uint64(x), nil
	case int32:
		if x < 0 {
			return 0, ErrControlValueRange
		}
		return uint64(x), nil
	case int64:
		if x < 0 {
			return 0, ErrControlValueRange
		}
		return uint64(x), nil
	case float32:
		return floatToUint64(float64(x))
	case float64:
		return floatToUint64(x)
	default:
		return 0, ErrControlValueType
	}
}

func (v *Value) asFloat64() (float64, error) {
	if v == nil {
		return 0, ErrNilValue
	}
	switch x := v.value.(type) {
	case float64:
		return x, nil
	case float32:
		return float64(x), nil
	case int:
		return float64(x), nil
	case int8:
		return float64(x), nil
	case int16:
		return float64(x), nil
	case int32:
		return float64(x), nil
	case int64:
		return float64(x), nil
	case uint:
		return float64(x), nil
	case uint8:
		return float64(x), nil
	case uint16:
		return float64(x), nil
	case uint32:
		return float64(x), nil
	case uint64:
		return float64(x), nil
	default:
		return 0, ErrControlValueType
	}
}

func floatToInt64(f float64) (int64, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) {
		return 0, ErrControlValueType
	}
	if f < math.MinInt64 || f > math.MaxInt64 {
		return 0, ErrControlValueRange
	}
	return int64(f), nil
}

func floatToUint64(f float64) (uint64, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) || f < 0 {
		return 0, ErrControlValueType
	}
	u := uint64(f)
	if float64(u) != f {
		return 0, ErrControlValueRange
	}
	return u, nil
}
