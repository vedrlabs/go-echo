package go_echo

import (
	"fmt"
	"strings"
)

// buildServerFrameBuilder 服务端组帧：slaveId 固定 0xFF。
func buildServerFrameBuilder() *frameBuilder {
	fb := &frameBuilder{slaveId: serverSlaveID, seq: newSeq(), codec: newFrame()}
	return fb
}

// buildClientFrameBuilder 客户端组帧：slaveId 为登录身份。
func buildClientFrameBuilder(slaveId byte) *frameBuilder {
	return &frameBuilder{slaveId: slaveId, seq: newSeq(), codec: newFrame()}
}

// newFrameBuilder 仅带空 codec，一般不直接用。
func newFrameBuilder() *frameBuilder {
	return &frameBuilder{
		codec: newFrame(),
	}
}

// frameBuilder 按本端 slaveId 组帧，并带独立 seq。
type frameBuilder struct {
	codec *frame // 收包解码复用

	seq     *seq // 本端发出序号
	slaveId byte // 写入帧头的通道标识
}

// flushSEQ 用刚解出的帧序号校正下次发出序号，避免与对端回包撞 seq。
func (f *frameBuilder) flushSEQ() *frameBuilder {
	f.seq.flush(f.codec.seq)
	return f
}

// setBit 将 value 的 bitIndex 位置 1（flag=true）或置 0。
func (f *frameBuilder) setBit(value byte, flag bool, bitIndex uint) byte {
	mask := byte(1 << bitIndex) // 如 bitIndex=3 → 0b0000_1000
	if flag {
		return value | mask // 置 1：OR
	}
	return value &^ mask // 置 0：AND NOT（等价于 value & ^mask）
}

// buildFrame 按本端身份组一帧。UDP 强制不需回复。topic 空或超长返回错误。
func (f *frameBuilder) buildFrame(isServer, isTCP, reply bool, seq byte, topic string, data []byte) (*frame, error) {
	// ---- 1. 校验并归一化 topic ----
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return nil, ErrEmptyTopic
	}
	// topic 长度上限检查：uint16 最多 65535，但整个帧还有固定头部(5)+长度域(2)+cs(1)+结束符(1)，
	// 这里用 maxFrameLength-7 与 decode 端的约束保持一致，
	// 防止 len(topic) > 65535 时 uint16 静默截断导致帧错位。
	if len(topic) > int(maxFrameLength)-7 {
		return nil, fmt.Errorf("topic too long: %d", len(topic))
	}
	// 联合长度检查：topic + data 的总长不能超过帧容量。
	// 用 uint32 做加法，避免 uint16 相加溢出回绕导致检查失效。
	if uint32(len(topic))+uint32(len(data)) > uint32(maxFrameLength)-7 {
		return nil, ErrFrameTooLong
	}
	ff := newFrame()
	// slaveId：本端设备唯一标识
	ff.slaveId = f.slaveId
	// seq：请求序号
	ff.seq = seq
	ff.topic = []byte(topic)
	ff.topicLength = uint16(len(topic))

	if len(data) == 0 {
		ff.dataLength, ff.data = 0, nil
	} else {
		ff.data = data
		ff.dataLength = uint16(len(data))
	}
	// bit0: 0=服务端, 1=客户端
	// 当前是服务端 → 置 0；当前是客户端 → 置 1
	ff.source = f.setBit(ff.source, !isServer, 0)

	// bit1: 0=UDP, 1=TCP
	ff.source = f.setBit(ff.source, isTCP, 1)

	// bit2: 0=不需要回复, 1=需要回复（UDP 下无效）
	// UDP 强制置 0；TCP 按调用方传入的 reply 决定
	if isTCP {
		ff.source = f.setBit(ff.source, reply, 2)
	} else {
		ff.source = f.setBit(ff.source, false, 2)
	}
	return ff, nil
}
