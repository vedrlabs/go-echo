package go_echo

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// 自研 echo 规约（一律大端）
//
// 帧格式：
//
//	0x68 | "echo"(4) | OrgID(1) | Flags(2) | ResLen(2) | Res | DataLen(4) | Data | CRC16(2)
//
// Flags（uint16）：
//
//	bit15: 1=resp / 0=req
//	bit14: 1=需要回复 / 0=不需要（AsResp 固定写 0）
//	bit0–13: seq（0…16383；AsReq 时由本端占号并循环）
//
// CRC：CRC-16/MODBUS，覆盖从 0x68 到 Data 末字节（不含 CRC 自身）。
// Data：约定为 JSON；业务 cmd/类型等放在 JSON 内，由调用方解释。

const (
	startByte byte = 0x68 // 帧起始字节
	magic          = "echo"

	maxResLen  = 64 * 1024   // res 最大长度
	maxDataLen = 1024 * 1024 // data 最大长度

	flagResp      uint16 = 1 << 15 // Flags.bit15：应答
	flagNeedReply uint16 = 1 << 14 // Flags.bit14：需要对方回复
	seqMask       uint16 = 0x3FFF  // Flags.bit0–13：seq 掩码
)

var (
	magicBytes = []byte(magic)

	ErrShortBuffer    = errors.New("echo frame: short buffer")         // Decode：缓冲区长度不够拼出完整帧（半包/截断）
	ErrBadStart       = errors.New("echo frame: bad start byte")       // Decode：首字节不是 0x68（帧未对齐或数据损坏）
	ErrBadMagic       = errors.New("echo frame: bad magic")            // Decode：起始后不是 "echo"（假同步头或协议不对）
	ErrResTooLarge    = errors.New("echo frame: res too large")        // Encode/Decode/DecodeReader：resLen 超过 maxResLen
	ErrDataTooLarge   = errors.New("echo frame: data too large")       // Encode/Decode/DecodeReader：dataLen 超过 maxDataLen
	ErrBadCRC         = errors.New("echo frame: crc mismatch")         // Decode/DecodeReader：CRC 校验失败（传输出错或伪造帧）
	ErrLengthMismatch = errors.New("echo frame: length mismatch")      // Decode：按长度解析后仍有多余字节（不是恰好一帧）
	ErrNilTarget      = errors.New("echo frame: nil unmarshal target") // UnmarshalData：传入的 v 为 nil
	ErrNilFrame       = errors.New("echo frame: nil")                  // 在 nil 接收者上调用 Encode/Decode/Marshal 等
	ErrBadSeq         = errors.New("echo frame: seq out of range")     // Encode：seq 超出 0…16383（常见于 AsResp 传入非法值）
	ErrNilReader      = errors.New("echo frame: nil reader")           // DecodeReader：传入的 io.Reader 为 nil
)

// Frame 表示一帧业务消息，建议单连接单 goroutine 下全程复用同一个实例。
//
// 注意：
//   - Encode / Decode / DecodeReader / BindMessage / Marshal* 会覆盖内部缓冲；
//   - Message、OrgRes 返回的 res/data 是内部视图，仅在下一次改写前有效；
//   - Encode 返回的切片指向内部 enc，下次 Encode 会被覆盖，异步发送请自行拷贝。
type Frame struct {
	orgID byte   // 组织 ID
	res   []byte // 组织下资源标识
	data  []byte // JSON 载荷
	enc   []byte // Encode 输出缓冲（复用）
	read  []byte // DecodeReader 拼帧缓冲（复用）

	seq       uint16 // 当前序号（合法范围 0…16383）
	isResp    bool   // true=应答，false=请求（零值即请求）
	needReply bool   // 是否需要对方回复（仅对请求有意义；应答恒为 false）
	nextSeq   uint16 // 出站 AsReq 用的下一个占号（0…16383 循环）
}

// New 创建空 Frame，供后续 BindMessage / AsReq / Encode / DecodeReader 复用。
func New() *Frame {
	return &Frame{}
}

// NewFrame 按 orgID、res、data 构造 Frame；等价于 New().BindMessage(...)。
// 高频收发更推荐 New() 一次后反复改写同一实例。
func NewFrame(orgID byte, res, data []byte) *Frame {
	return New().BindMessage(orgID, res, data)
}

// BindMessage 写入组织 ID、资源标识与原始载荷字节（会拷贝到内部缓冲并尽量复用容量）。
// 不改变方向 / seq；发请求前通常再调 AsReq，应答前再调 AsResp。
func (f *Frame) BindMessage(orgID byte, res, data []byte) *Frame {
	f.orgID = orgID
	f.res = f.reuseCopy(f.res, res)
	f.data = f.reuseCopy(f.data, data)
	return f
}

// AsReq 将本帧标记为请求：立刻占用一个 seq（0…16383 循环写入），并设置是否需要回复。
// 即使后续未 Encode，该序号也已消耗。返回 f 便于链式调用。
func (f *Frame) AsReq(needReply bool) *Frame {
	f.isResp = false
	f.needReply = needReply
	f.seq = f.nextSeq & seqMask
	f.nextSeq = (f.nextSeq + 1) & seqMask
	return f
}

// AsResp 将本帧标记为应答：绑定请求方的 seq，needReply 固定为 false（Flags.bit14=0）。
// seq 若超出 0…16383，本方法不报错，Encode 时返回 ErrBadSeq。返回 f 便于链式调用。
func (f *Frame) AsResp(seq uint16) *Frame {
	f.isResp = true
	f.needReply = false
	f.seq = seq
	return f
}

// Seq 返回当前帧序号（Flags 低 14 位语义）。
func (f *Frame) Seq() uint16 { return f.seq }

// IsReq 是否为请求帧（零值 Frame 视为请求）。
func (f *Frame) IsReq() bool { return !f.isResp }

// IsResp 是否为应答帧。
func (f *Frame) IsResp() bool { return f.isResp }

// NeedReply 对方是否需要回复本请求（Decode / AsReq 后可查；AsResp 后恒为 false）。
func (f *Frame) NeedReply() bool { return f.needReply }

// Message 返回当前 orgID、res、data。
// res/data 为内部缓冲视图，下一次 BindMessage / Decode / Marshal* 前有效。
func (f *Frame) Message() (orgID byte, res, data []byte) {
	return f.orgID, f.res, f.data
}

// OrgRes 返回当前 orgID 与 res（[]byte 视图，生命周期同 Message）。
func (f *Frame) OrgRes() (orgID byte, res []byte) {
	return f.orgID, f.res
}

// OrgResString 返回当前 orgID 与 res 的 string 形式（会拷贝生成新字符串）。
func (f *Frame) OrgResString() (orgID byte, res string) {
	return f.orgID, string(f.res)
}

// UnmarshalData 将 data 按 JSON 反序列化到 v；v 必须是非 nil 指针（通常为 *struct）。
func (f *Frame) UnmarshalData(v any) error {
	if f == nil {
		return ErrNilFrame
	}
	if v == nil {
		return ErrNilTarget
	}
	return json.Unmarshal(f.data, v)
}

// MarshalData 绑定 orgID、res（string），并将 v JSON 序列化后写入 data。
// 不改变方向 / seq；需要发请求或应答时请配合 AsReq / AsResp。
func (f *Frame) MarshalData(orgID byte, res string, v any) error {
	return f.marshalData(orgID, []byte(res), v)
}

// MarshalDataBytes 同 MarshalData，res 使用 []byte。
func (f *Frame) MarshalDataBytes(orgID byte, res []byte, v any) error {
	return f.marshalData(orgID, res, v)
}

// marshalData MarshalData / MarshalDataBytes 的公共实现。
func (f *Frame) marshalData(orgID byte, res []byte, v any) error {
	if f == nil {
		return ErrNilFrame
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	f.orgID = orgID
	f.res = f.reuseCopy(f.res, res)
	f.data = f.reuseCopy(f.data, b)
	return nil
}

// Encode 将当前 Frame 编码为完整线上帧（含 CRC）。
// 成功时返回的切片复用内部 enc，下次 Encode 会覆盖；异步写出请先 copy。
// seq 超出 0…16383 时返回 ErrBadSeq。
func (f *Frame) Encode() ([]byte, error) {
	if f == nil {
		return nil, ErrNilFrame
	}
	if f.seq > seqMask {
		return nil, ErrBadSeq
	}
	if len(f.res) > maxResLen {
		return nil, ErrResTooLarge
	}
	if len(f.data) > maxDataLen {
		return nil, ErrDataTooLarge
	}

	n := 1 + 4 + 1 + 2 + 2 + len(f.res) + 4 + len(f.data) + 2
	if cap(f.enc) < n {
		f.enc = make([]byte, 0, n)
	} else {
		f.enc = f.enc[:0]
	}

	f.enc = append(f.enc, startByte)
	f.enc = append(f.enc, magicBytes...)
	f.enc = append(f.enc, f.orgID)
	f.enc = append(f.enc, f.encodeFlags()...)

	var resLen [2]byte
	binary.BigEndian.PutUint16(resLen[:], uint16(len(f.res)))
	f.enc = append(f.enc, resLen[:]...)
	f.enc = append(f.enc, f.res...)

	var dataLen [4]byte
	binary.BigEndian.PutUint32(dataLen[:], uint32(len(f.data)))
	f.enc = append(f.enc, dataLen[:]...)
	f.enc = append(f.enc, f.data...)

	crc := f.crc16Modbus(f.enc)
	f.enc = append(f.enc, byte(crc>>8), byte(crc)) // CRC 大端
	return f.enc, nil
}

// encodeFlags 按约定打包 Flags 两字节（大端）。
func (f *Frame) encodeFlags() []byte {
	u := f.seq & seqMask
	if f.needReply {
		u |= flagNeedReply
	}
	if f.isResp {
		u |= flagResp
	}
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], u)
	return b[:]
}

// Decode 解析一整帧字节并校验 CRC，结果写入本实例（缓冲尽量复用）。
// 要求 b 恰好是一帧（从 0x68 到 CRC）；TCP 粘包请用 DecodeReader。
func (f *Frame) Decode(b []byte) error {
	if f == nil {
		return ErrNilFrame
	}
	const minLen = 1 + 4 + 1 + 2 + 2 + 4 + 2 // 无 res/data 时的最小长度
	if len(b) < minLen {
		return ErrShortBuffer
	}
	if b[0] != startByte {
		return ErrBadStart
	}
	if string(b[1:5]) != magic {
		return ErrBadMagic
	}

	orgID := b[5]
	flags := binary.BigEndian.Uint16(b[6:8])
	resLen := int(binary.BigEndian.Uint16(b[8:10]))
	if resLen > maxResLen {
		return ErrResTooLarge
	}
	off := 10
	if len(b) < off+resLen+4+2 {
		return ErrShortBuffer
	}
	resOff := off
	off += resLen

	dataLen := int(binary.BigEndian.Uint32(b[off : off+4]))
	off += 4
	if dataLen > maxDataLen {
		return ErrDataTooLarge
	}
	if len(b) < off+dataLen+2 {
		return ErrShortBuffer
	}
	dataOff := off
	off += dataLen

	want := binary.BigEndian.Uint16(b[off : off+2])
	got := f.crc16Modbus(b[:off])
	if want != got {
		return fmt.Errorf("%w: want=0x%04X got=0x%04X", ErrBadCRC, want, got)
	}
	if off+2 != len(b) {
		return ErrLengthMismatch
	}

	f.applyDecoded(orgID, flags, b[resOff:resOff+resLen], b[dataOff:dataOff+dataLen])
	return nil
}

// DecodeReader 从字节流拆包：扫描同步头 0x68+"echo"，再按长度读完整帧并校验 CRC。
//
// 行为约定：
//   - 超时由调用方对底层连接 SetReadDeadline，本方法不处理超时；
//   - 找不到帧头则一直读，直到 io.EOF / 读错误 / deadline；
//   - CRC 失败立刻返回 ErrBadCRC（不自动跳过重同步）。
func (f *Frame) DecodeReader(r io.Reader) error {
	if f == nil {
		return ErrNilFrame
	}
	if r == nil {
		return ErrNilReader
	}
	br, ok := r.(*bufio.Reader)
	if !ok {
		br = bufio.NewReader(r)
	}

	for {
		if err := f.syncStart(br); err != nil {
			return err
		}
		// 已消费 0x68 + "echo"，继续读：org(1) + flags(2) + resLen(2)
		var hdr [5]byte
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return err
		}
		orgID := hdr[0]
		flags := binary.BigEndian.Uint16(hdr[1:3])
		resLen := int(binary.BigEndian.Uint16(hdr[3:5]))
		if resLen > maxResLen {
			return ErrResTooLarge
		}

		// 在 f.read 中组装「待 CRC 的完整前缀」（不含 CRC）
		restNeed := resLen + 4
		if cap(f.read) < 1+4+5+restNeed {
			f.read = make([]byte, 0, 1+4+5+restNeed+64)
		}
		f.read = f.read[:0]
		f.read = append(f.read, startByte)
		f.read = append(f.read, magicBytes...)
		f.read = append(f.read, hdr[:]...)

		if resLen > 0 {
			off := len(f.read)
			f.read = append(f.read, make([]byte, resLen)...)
			if _, err := io.ReadFull(br, f.read[off:]); err != nil {
				return err
			}
		}

		var dataLenBuf [4]byte
		if _, err := io.ReadFull(br, dataLenBuf[:]); err != nil {
			return err
		}
		f.read = append(f.read, dataLenBuf[:]...)
		dataLen := int(binary.BigEndian.Uint32(dataLenBuf[:]))
		if dataLen > maxDataLen {
			return ErrDataTooLarge
		}
		if dataLen > 0 {
			off := len(f.read)
			f.read = append(f.read, make([]byte, dataLen)...)
			if _, err := io.ReadFull(br, f.read[off:]); err != nil {
				return err
			}
		}

		var crcBuf [2]byte
		if _, err := io.ReadFull(br, crcBuf[:]); err != nil {
			return err
		}
		want := binary.BigEndian.Uint16(crcBuf[:])
		got := f.crc16Modbus(f.read)
		if want != got {
			return fmt.Errorf("%w: want=0x%04X got=0x%04X", ErrBadCRC, want, got)
		}

		resOff := 1 + 4 + 5
		dataOff := resOff + resLen + 4
		f.applyDecoded(orgID, flags, f.read[resOff:resOff+resLen], f.read[dataOff:dataOff+dataLen])
		return nil
	}
}

// syncStart 在流中扫描直至出现 0x68 + "echo"，并消费掉该 5 字节。
// 若读到 0x68 但后续不是 magic，则不丢弃 peek 内容，从下一字节继续找。
func (f *Frame) syncStart(br *bufio.Reader) error {
	for {
		b, err := br.ReadByte()
		if err != nil {
			return err
		}
		if b != startByte {
			continue
		}
		peek, err := br.Peek(4)
		if err != nil {
			return err
		}
		if string(peek) == magic {
			_, _ = br.Discard(4)
			return nil
		}
	}
}

// applyDecoded 将解析出的字段写入本实例（Decode / DecodeReader 共用）。
func (f *Frame) applyDecoded(orgID byte, flags uint16, res, data []byte) {
	f.orgID = orgID
	f.seq = flags & seqMask
	f.isResp = flags&flagResp != 0
	f.needReply = flags&flagNeedReply != 0
	f.res = f.reuseCopy(f.res, res)
	f.data = f.reuseCopy(f.data, data)
}

// crc16Modbus 计算 CRC-16/MODBUS（初值 0xFFFF，反射多项式 0xA001，结果为主机字节序数值；
// 写入帧时再按大端拆成两字节）。
func (*Frame) crc16Modbus(data []byte) uint16 {
	var crc uint16 = 0xFFFF
	for _, v := range data {
		crc ^= uint16(v)
		for i := 0; i < 8; i++ {
			if crc&1 != 0 {
				crc = (crc >> 1) ^ 0xA001
			} else {
				crc >>= 1
			}
		}
	}
	return crc
}

// reuseCopy 将 src 拷入 dst：容量足够则复用，否则扩容；src 为空则返回长度为零的 dst。
func (*Frame) reuseCopy(dst, src []byte) []byte {
	if len(src) == 0 {
		if dst == nil {
			return nil
		}
		return dst[:0]
	}
	if cap(dst) < len(src) {
		dst = make([]byte, len(src))
	} else {
		dst = dst[:len(src)]
	}
	copy(dst, src)
	return dst
}
