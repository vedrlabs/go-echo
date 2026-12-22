package go_echo

import "sync"

// newSeq 新建从 0 递增、回绕 256 的序号器。
func newSeq() *seq {
	return &seq{}
}

// seq 请求序号 0–255。本端发出去的帧用 get()；收到对端帧后 flush 避免与即将发出的序号撞车。
type seq struct {
	mu  sync.Mutex
	num byte
}

// get 取出当前序号并 +1（byte 自然回绕）。
func (s *seq) get() byte {
	s.mu.Lock()
	v := s.num
	s.num++
	s.mu.Unlock()
	return v
}

// flush 若对端序号+1 相对当前是“向前”（模 256 差 <128），则把下次发出序号对齐到那。
func (s *seq) flush(num byte) {
	s.mu.Lock()
	defer s.mu.Unlock()

	next := num + 1
	// 用字节差值判断 next 相对当前 num 是否"向前"
	// (next - num) 在 byte 下是模 256 的差，<128 表示前进
	if byte(next-s.num) < 128 {
		s.num = next
	}
}
