package go_echo

import (
	"encoding/base64"
	"math"
	"strconv"
	"unicode/utf8"
)

// marshalDataSnaps 把一批 DataSnap 编成 JSON 数组。返回值来自池，encode 拷走后 putByteBuf。
func marshalDataSnaps(snaps []*DataSnap) ([]byte, *[]byte, error) {
	pb := getByteBuf()
	buf := (*pb)[:0]
	buf = append(buf, '[')
	for i, s := range snaps {
		if i > 0 {
			buf = append(buf, ',')
		}
		var err error
		buf, err = appendDataSnapJSON(buf, s)
		if err != nil {
			putByteBuf(pb)
			return nil, nil, err
		}
	}
	buf = append(buf, ']')
	*pb = buf
	return buf, pb, nil
}

// appendDataSnapJSON 追加一个对象 {"dt","dc","items":[...]}。
func appendDataSnapJSON(buf []byte, s *DataSnap) ([]byte, error) {
	buf = append(buf, `{"dt":`...)
	buf = appendJSONString(buf, s.DevType)
	buf = append(buf, `,"dc":`...)
	buf = appendJSONString(buf, s.DevCode)
	buf = append(buf, `,"items":[`...)
	for i, it := range s.Items {
		if it == nil {
			return nil, ErrNilDataSnap
		}
		if i > 0 {
			buf = append(buf, ',')
		}
		var err error
		buf, err = appendDataItemJSON(buf, it)
		if err != nil {
			return nil, err
		}
	}
	buf = append(buf, ']', '}')
	return buf, nil
}

// appendDataItemJSON 追加 {"dc","ts","v"}。
func appendDataItemJSON(buf []byte, it *DataItem) ([]byte, error) {
	buf = append(buf, `{"dc":`...)
	buf = appendJSONString(buf, it.DataCode)
	buf = append(buf, `,"ts":`...)
	buf = strconv.AppendInt(buf, it.Ts, 10)
	buf = append(buf, `,"v":`...)
	buf, err := appendDataValueJSON(buf, it.Value)
	if err != nil {
		return nil, err
	}
	return append(buf, '}'), nil
}

// appendDataValueJSON 只编支持的测点类型；[]byte 写成 JSON 字符串（标准 base64）。
func appendDataValueJSON(buf []byte, v any) ([]byte, error) {
	switch x := v.(type) {
	case bool:
		if x {
			return append(buf, "true"...), nil
		}
		return append(buf, "false"...), nil
	case string:
		return appendJSONString(buf, x), nil
	case int64:
		return strconv.AppendInt(buf, x, 10), nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, ErrUnsupportedDataValue
		}
		return strconv.AppendFloat(buf, x, 'g', -1, 64), nil
	case []byte:
		buf = append(buf, '"')
		buf = append(buf, base64.StdEncoding.EncodeToString(x)...)
		buf = append(buf, '"')
		return buf, nil
	case int:
		return strconv.AppendInt(buf, int64(x), 10), nil
	case int8:
		return strconv.AppendInt(buf, int64(x), 10), nil
	case int16:
		return strconv.AppendInt(buf, int64(x), 10), nil
	case int32:
		return strconv.AppendInt(buf, int64(x), 10), nil
	case uint8:
		return strconv.AppendInt(buf, int64(x), 10), nil
	case uint16:
		return strconv.AppendInt(buf, int64(x), 10), nil
	case uint32:
		return strconv.AppendInt(buf, int64(x), 10), nil
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, ErrUnsupportedDataValue
		}
		return strconv.AppendFloat(buf, f, 'g', -1, 32), nil
	default:
		return nil, ErrUnsupportedDataValue
	}
}

// appendJSONString 追加带转义的 JSON 字符串（含引号）。
func appendJSONString(buf []byte, s string) []byte {
	buf = append(buf, '"')
	start := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			i++
			continue
		}
		if start < i {
			buf = append(buf, s[start:i]...)
		}
		switch c {
		case '"', '\\':
			buf = append(buf, '\\', c)
		case '\n':
			buf = append(buf, '\\', 'n')
		case '\r':
			buf = append(buf, '\\', 'r')
		case '\t':
			buf = append(buf, '\\', 't')
		default:
			if c < 0x20 {
				buf = append(buf, '\\', 'u', '0', '0', hexDigit(c>>4), hexDigit(c&0xf))
			} else {
				buf = append(buf, c)
			}
		}
		i++
		start = i
	}
	if start < len(s) {
		buf = append(buf, s[start:]...)
	}
	return append(buf, '"')
}

// hexDigit 0–15 → '0'–'9'/'a'–'f'。
func hexDigit(n byte) byte {
	if n < 10 {
		return '0' + n
	}
	return 'a' + (n - 10)
}

// unmarshalDataSnaps 解析 marshalDataSnaps 产出的 JSON 数组。
// 整数 → int64，带小数或指数 → float64；字符串保持 string（[]byte 发出的是 base64 字符串）。
func unmarshalDataSnaps(data []byte) ([]*DataSnap, error) {
	s := jscan{b: data}
	s.skipWS()
	if !s.eat('[') {
		return nil, ErrBadDataSyncJSON
	}
	s.skipWS()
	if s.eat(']') {
		s.skipWS()
		if s.i != len(s.b) {
			return nil, ErrBadDataSyncJSON
		}
		return nil, nil
	}
	var out []*DataSnap
	for {
		snap, err := s.parseSnap()
		if err != nil {
			return nil, err
		}
		out = append(out, snap)
		s.skipWS()
		if s.eat(']') {
			s.skipWS()
			if s.i != len(s.b) {
				return nil, ErrBadDataSyncJSON
			}
			return out, nil
		}
		if !s.eat(',') {
			return nil, ErrBadDataSyncJSON
		}
	}
}

// jscan data_sync JSON 手写扫描器。未知字段 skipValue，不要求字段顺序。
type jscan struct {
	b []byte
	i int
}

// skipWS 跳过空格、换行、回车、制表符。
func (s *jscan) skipWS() {
	for s.i < len(s.b) {
		c := s.b[s.i]
		if c != ' ' && c != '\n' && c != '\r' && c != '\t' {
			return
		}
		s.i++
	}
}

// eat 跳过空白后若下个字节是 c 则消耗并返回 true。
func (s *jscan) eat(c byte) bool {
	s.skipWS()
	if s.i < len(s.b) && s.b[s.i] == c {
		s.i++
		return true
	}
	return false
}

// parseSnap 解析一个 DataSnap 对象。
func (s *jscan) parseSnap() (*DataSnap, error) {
	if !s.eat('{') {
		return nil, ErrBadDataSyncJSON
	}
	snap := &DataSnap{}
	if s.eat('}') {
		return snap, nil
	}
	for {
		key, err := s.parseString()
		if err != nil {
			return nil, err
		}
		if !s.eat(':') {
			return nil, ErrBadDataSyncJSON
		}
		switch key {
		case "dt":
			snap.DevType, err = s.parseString()
		case "dc":
			snap.DevCode, err = s.parseString()
		case "items":
			snap.Items, err = s.parseItems()
		default:
			err = s.skipValue()
		}
		if err != nil {
			return nil, err
		}
		if s.eat('}') {
			return snap, nil
		}
		if !s.eat(',') {
			return nil, ErrBadDataSyncJSON
		}
	}
}

// parseItems 解析 items 数组。
func (s *jscan) parseItems() ([]*DataItem, error) {
	if !s.eat('[') {
		return nil, ErrBadDataSyncJSON
	}
	s.skipWS()
	if s.eat(']') {
		return nil, nil
	}
	var items []*DataItem
	for {
		it, err := s.parseItem()
		if err != nil {
			return nil, err
		}
		items = append(items, it)
		s.skipWS()
		if s.eat(']') {
			return items, nil
		}
		if !s.eat(',') {
			return nil, ErrBadDataSyncJSON
		}
	}
}

// parseItem 解析一个测点对象。
func (s *jscan) parseItem() (*DataItem, error) {
	if !s.eat('{') {
		return nil, ErrBadDataSyncJSON
	}
	it := &DataItem{}
	if s.eat('}') {
		return it, nil
	}
	for {
		key, err := s.parseString()
		if err != nil {
			return nil, err
		}
		if !s.eat(':') {
			return nil, ErrBadDataSyncJSON
		}
		switch key {
		case "dc":
			it.DataCode, err = s.parseString()
		case "ts":
			var v any
			v, err = s.parseValue()
			if err == nil {
				switch n := v.(type) {
				case int64:
					it.Ts = n
				case float64:
					it.Ts = int64(n)
				default:
					err = ErrBadDataSyncJSON
				}
			}
		case "v":
			it.Value, err = s.parseValue()
		default:
			err = s.skipValue()
		}
		if err != nil {
			return nil, err
		}
		if s.eat('}') {
			return it, nil
		}
		if !s.eat(',') {
			return nil, ErrBadDataSyncJSON
		}
	}
}

// parseValue 解析 JSON 值：string / bool / 数字。整数→int64，小数或指数→float64。
func (s *jscan) parseValue() (any, error) {
	s.skipWS()
	if s.i >= len(s.b) {
		return nil, ErrBadDataSyncJSON
	}
	c := s.b[s.i]
	switch c {
	case '"':
		return s.parseString()
	case 't':
		if s.i+4 <= len(s.b) && string(s.b[s.i:s.i+4]) == "true" {
			s.i += 4
			return true, nil
		}
	case 'f':
		if s.i+5 <= len(s.b) && string(s.b[s.i:s.i+5]) == "false" {
			s.i += 5
			return false, nil
		}
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return s.parseNumber()
	}
	return nil, ErrBadDataSyncJSON
}

// parseNumber 扫描一段数字字面量。
func (s *jscan) parseNumber() (any, error) {
	start := s.i
	if s.i < len(s.b) && s.b[s.i] == '-' {
		s.i++
	}
	float := false
	for s.i < len(s.b) {
		c := s.b[s.i]
		if c >= '0' && c <= '9' {
			s.i++
			continue
		}
		if c == '.' || c == 'e' || c == 'E' {
			float = true
			s.i++
			continue
		}
		if float && (c == '+' || c == '-') {
			s.i++
			continue
		}
		break
	}
	if s.i == start || (s.i == start+1 && s.b[start] == '-') {
		return nil, ErrBadDataSyncJSON
	}
	raw := string(s.b[start:s.i])
	if float {
		f, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return nil, ErrBadDataSyncJSON
		}
		return f, nil
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return nil, ErrBadDataSyncJSON
	}
	return n, nil
}

// parseString 解析 JSON 字符串（含转义）。
func (s *jscan) parseString() (string, error) {
	s.skipWS()
	if s.i >= len(s.b) || s.b[s.i] != '"' {
		return "", ErrBadDataSyncJSON
	}
	s.i++
	start := s.i
	esc := false
	for s.i < len(s.b) {
		c := s.b[s.i]
		if c == '"' {
			out := s.b[start:s.i]
			s.i++
			if !esc {
				return string(out), nil
			}
			return unescapeJSON(out)
		}
		if c == '\\' {
			esc = true
			s.i++
			if s.i >= len(s.b) {
				return "", ErrBadDataSyncJSON
			}
		}
		s.i++
	}
	return "", ErrBadDataSyncJSON
}

// unescapeJSON 处理 \" \\ \/ \n \r \t \b \f \uXXXX。
func unescapeJSON(in []byte) (string, error) {
	buf := make([]byte, 0, len(in))
	for i := 0; i < len(in); i++ {
		if in[i] != '\\' {
			buf = append(buf, in[i])
			continue
		}
		i++
		if i >= len(in) {
			return "", ErrBadDataSyncJSON
		}
		switch in[i] {
		case '"', '\\', '/':
			buf = append(buf, in[i])
		case 'n':
			buf = append(buf, '\n')
		case 'r':
			buf = append(buf, '\r')
		case 't':
			buf = append(buf, '\t')
		case 'b':
			buf = append(buf, '\b')
		case 'f':
			buf = append(buf, '\f')
		case 'u':
			if i+4 >= len(in) {
				return "", ErrBadDataSyncJSON
			}
			r, err := strconv.ParseUint(string(in[i+1:i+5]), 16, 16)
			if err != nil {
				return "", ErrBadDataSyncJSON
			}
			buf = utf8.AppendRune(buf, rune(r))
			i += 4
		default:
			return "", ErrBadDataSyncJSON
		}
	}
	return string(buf), nil
}

// skipValue 跳过未知字段的任意 JSON 值（对象/数组/字面量）。
func (s *jscan) skipValue() error {
	s.skipWS()
	if s.i >= len(s.b) {
		return ErrBadDataSyncJSON
	}
	switch s.b[s.i] {
	case '"':
		_, err := s.parseString()
		return err
	case '{':
		s.i++
		s.skipWS()
		if s.eat('}') {
			return nil
		}
		for {
			if _, err := s.parseString(); err != nil {
				return err
			}
			if !s.eat(':') {
				return ErrBadDataSyncJSON
			}
			if err := s.skipValue(); err != nil {
				return err
			}
			if s.eat('}') {
				return nil
			}
			if !s.eat(',') {
				return ErrBadDataSyncJSON
			}
		}
	case '[':
		s.i++
		s.skipWS()
		if s.eat(']') {
			return nil
		}
		for {
			if err := s.skipValue(); err != nil {
				return err
			}
			if s.eat(']') {
				return nil
			}
			if !s.eat(',') {
				return ErrBadDataSyncJSON
			}
		}
	case 't', 'f', '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		_, err := s.parseValue()
		return err
	default:
		return ErrBadDataSyncJSON
	}
}
