package go_echo

import "sync"

// newSeq 新建从 0 递增、回绕 65536 的序号器。
func newSeq() *seq {
	return &seq{}
}

// seq 请求序号 0–65535。本端发出去的帧用 get()；收到对端帧后 flush 避免与即将发出的序号撞车。
type seq struct {
	mu  sync.Mutex
	num uint16
}

// get 取出当前序号并 +1（uint16 自然回绕）。
func (s *seq) get() uint16 {
	s.mu.Lock()
	v := s.num
	s.num++
	s.mu.Unlock()
	return v
}

// flush 若对端序号+1 相对当前是“向前”（模 65536 差 <32768），则把下次发出序号对齐到那。
func (s *seq) flush(num uint16) {
	s.mu.Lock()
	defer s.mu.Unlock()

	next := num + 1
	// (next - num) 在 uint16 下是模 65536 的差，<32768 表示前进
	if uint16(next-s.num) < 32768 {
		s.num = next
	}
}
