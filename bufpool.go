package go_echo

import "sync"

const maxPooledCap = 64 * 1024 // 超过则丢弃，避免大包把池撑大

var byteBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 512)
		return &b
	},
}

// getByteBuf 从池取一块可增长的 []byte。用完必须 putByteBuf。
func getByteBuf() *[]byte {
	return byteBufPool.Get().(*[]byte)
}

// putByteBuf 归还。cap 过大不入池。调用后不要再写这块缓冲。
func putByteBuf(p *[]byte) {
	if p == nil {
		return
	}
	buf := *p
	if cap(buf) > maxPooledCap {
		return
	}
	*p = buf[:0]
	byteBufPool.Put(p)
}
