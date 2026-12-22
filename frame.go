package go_echo

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
)

const (
	startChar      byte   = 0x68 //起始字符
	endChar        byte   = 0x16 //结束字符
	maxFrameLength uint16 = 65535
	serverSlaveID  byte   = 0xFF //服务端 slaveId，客户端禁止占用

	loginReqTopic  string = "login_req"  //登陆请求的topic
	loginRespTopic string = "login_resp" //登录响应的topic

	heartBeatReqTopic  string = "hb_req"  //心跳请求的topic
	heartBeatRespTopic string = "hb_resp" //心跳响应的topic

	logoutReqTopic  string = "logout_req"  //退出登录请求的topic
	logoutRespTopic string = "logout_resp" //退出登录响应的topic

	needReLoginReqTopic string = "need_re_login_req" //通知客户端需要重新登录

	dataSyncTopic string = "data_sync" //客户端 UDP 数据同步，不等回复
)

// newFrame 空帧，给编解码复用。
func newFrame() *frame {
	return &frame{}
}

// frame 交互报文，大端。线上布局：0x68 slaveId seq source 0x68 topicLen topic dataLen data CS 0x16。
type frame struct {
	slaveId     byte // 独立且唯一；服务端发出为 0xFF
	seq         byte // 请求和对应回包保持一致
	source      byte // bit0: 0 服务端 / 1 客户端；bit1: 0 UDP / 1 TCP；bit2: 1 需回复（仅 TCP）
	topicLength uint16
	topic       []byte
	dataLength  uint16
	data        []byte
}

// encode 编码。返回的切片来自池，写出后必须 putByteBuf(pb)。
func (f *frame) encode() ([]byte, *[]byte, error) {
	pb := getByteBuf()
	out := (*pb)[:0]
	out = append(out, startChar, f.slaveId, f.seq, f.source, startChar)
	bodyStart := len(out)
	out = append(out, byte(f.topicLength>>8), byte(f.topicLength))
	out = append(out, f.topic...)
	out = append(out, byte(f.dataLength>>8), byte(f.dataLength))
	out = append(out, f.data...)
	out = append(out, f.sum(out[bodyStart:]), endChar)
	if len(out) > int(maxFrameLength) {
		putByteBuf(pb)
		return nil, nil, ErrFrameTooLong
	}
	*pb = out
	return out, pb, nil
}

// decode 解码。TCP 失步时只丢掉假起始 0x68，其余字节留在 reader 里继续找帧头。
// IO / 超时仍返回 error。协议不合法则跳过该起始字节再试。
func (f *frame) decode(buf *bufio.Reader) (err error) {
	for {
		var b byte
		if b, err = buf.ReadByte(); err != nil {
			return
		}
		if b != startChar {
			continue
		}
		// 第一个 0x68 之后：slaveId seq source 0x68 topicLen(2)
		var hdr []byte
		if hdr, err = buf.Peek(6); err != nil {
			return
		}
		if hdr[3] != startChar {
			continue
		}
		topicLength := binary.BigEndian.Uint16(hdr[4:6])
		if topicLength > maxFrameLength-5 {
			continue
		}
		midNeed := 8 + int(topicLength)
		var mid []byte
		if mid, err = buf.Peek(midNeed); err != nil {
			return
		}
		dataLength := binary.BigEndian.Uint16(mid[6+int(topicLength) : 8+int(topicLength)])
		if uint32(dataLength)+uint32(topicLength) > uint32(maxFrameLength)-7 {
			continue
		}
		rest := 10 + int(topicLength) + int(dataLength)
		if rest > int(maxFrameLength)-1 {
			continue
		}
		var restBuf []byte
		if restBuf, err = buf.Peek(rest); err != nil {
			return
		}
		snap := restBuf[4 : rest-2]
		if f.sum(snap) != restBuf[rest-2] || restBuf[rest-1] != endChar {
			continue
		}
		f.slaveId = restBuf[0]
		f.seq = restBuf[1]
		f.source = restBuf[2]
		f.topicLength = topicLength
		f.dataLength = dataLength
		if topicLength > 0 {
			f.topic = append([]byte(nil), restBuf[6:6+int(topicLength)]...)
		} else {
			f.topic = nil
		}
		dataOff := 8 + int(topicLength)
		if dataLength > 0 {
			f.data = append([]byte(nil), restBuf[dataOff:dataOff+int(dataLength)]...)
		} else {
			f.data = nil
		}
		_, err = buf.Discard(rest)
		return
	}
}

// decodeBytes 从一整段 UDP 包里解一帧。找不到合法帧返回 ErrBadFrame。
// topic/data 会拷走，调用方可以立刻复用 p。
func (f *frame) decodeBytes(p []byte) error {
	for i := 0; i < len(p); i++ {
		if p[i] != startChar {
			continue
		}
		rest := p[i+1:]
		if len(rest) < 6 || rest[3] != startChar {
			continue
		}
		topicLength := binary.BigEndian.Uint16(rest[4:6])
		if topicLength > maxFrameLength-5 {
			continue
		}
		if len(rest) < 8+int(topicLength) {
			continue
		}
		dataLength := binary.BigEndian.Uint16(rest[6+int(topicLength) : 8+int(topicLength)])
		if uint32(dataLength)+uint32(topicLength) > uint32(maxFrameLength)-7 {
			continue
		}
		total := 10 + int(topicLength) + int(dataLength)
		if total > int(maxFrameLength)-1 || len(rest) < total {
			continue
		}
		snap := rest[4 : total-2]
		if f.sum(snap) != rest[total-2] || rest[total-1] != endChar {
			continue
		}
		f.slaveId, f.seq, f.source = rest[0], rest[1], rest[2]
		f.topicLength, f.dataLength = topicLength, dataLength
		if topicLength > 0 {
			f.topic = append(f.topic[:0], rest[6:6+int(topicLength)]...)
		} else {
			f.topic = nil
		}
		dataOff := 8 + int(topicLength)
		if dataLength > 0 {
			f.data = append(f.data[:0], rest[dataOff:dataOff+int(dataLength)]...)
		} else {
			f.data = nil
		}
		return nil
	}
	return ErrBadFrame
}

// sum 帧体字节和模 256，放在结束符 0x16 前一字节。
func (f *frame) sum(snap []byte) byte {
	var sum uint16
	for _, b := range snap {
		sum += uint16(b)
	}
	return byte(sum % 256) // 等价于 byte(sum)，只取低8位
}

// needReply TCP 且 source.bit2=1。UDP 恒为 false。
func (f *frame) needReply() bool {
	return f.isTCPFrame() && (f.source>>2)&1 == 0x01
}

// isUDPFrame source.bit1=0。
func (f *frame) isUDPFrame() bool {
	return (f.source>>1)&1 == 0x00
}

// isTCPFrame source.bit1=1。
func (f *frame) isTCPFrame() bool {
	return (f.source>>1)&1 == 0x01
}

// isFromServer source.bit0=0（服务端发出）。
func (f *frame) isFromServer() bool {
	return f.source&0x01 == 0x00
}

// isFromClient source.bit0=1。
func (f *frame) isFromClient() bool {
	return f.source&0x01 == 0x01
}

// getTopic 消息类型字符串。
func (f *frame) getTopic() string {
	return string(f.topic)
}

// getDataString 载荷当字符串；空载荷返回 ""。
func (f *frame) getDataString() string {
	if len(f.data) == 0 {
		return ""
	}
	return string(f.data)
}

// getData 载荷字节，可能为 nil。调用方若要留下必须自己拷贝。
func (f *frame) getData() []byte {
	return f.data
}

// getLoginReq 把载荷当 login_req JSON。
func (f *frame) getLoginReq() (*LoginReq, error) {
	if len(f.data) == 0 {
		return nil, ErrBadLoginFrame
	}
	loginReq := &LoginReq{}
	if err := json.Unmarshal(f.data, loginReq); err != nil {
		return nil, fmt.Errorf("%w: %s", ErrBadLoginFrame, err.Error())
	}
	return loginReq, nil
}

// getHeartBeatReq 把载荷当 hb_req JSON。
func (f *frame) getHeartBeatReq() (*HeartBeatReq, error) {
	if len(f.data) == 0 {
		return nil, ErrBadHeartBeatFrame
	}
	heartBeatReq := &HeartBeatReq{}
	if err := json.Unmarshal(f.data, heartBeatReq); err != nil {
		return nil, fmt.Errorf("%w: %s", ErrBadHeartBeatFrame, err.Error())
	}
	return heartBeatReq, nil
}
