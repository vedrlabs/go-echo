package go_echo

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultQueueBatch  = 256
	defaultQueueOutCap = 8
	defaultQueueTick   = 20 * time.Millisecond
	maxQueueBatch      = 256
)

var (
	// ErrQueueFull 仅表示当前这一条没进去；已经攒在队列里的不会因此被丢掉。
	ErrQueueFull   = errors.New("data queue: out channel full, item not accepted")
	ErrQueueClosed = errors.New("data queue: closed") // 已 Close 后再 Push
)

// NewDefaultDataQueue 一批最多 256 条，out 缓冲 8 批，20ms 刷一次。
func NewDefaultDataQueue() *DataQueue {
	return NewDataQueue(0, 0, 0)
}

// NewDataQueue 攒批缓冲。
// batchSize：内存里攒多少条合成一批再交给 out（<=0 或 >256 则 256）。
// outCap：out 通道能堆多少批，与 batchSize 无关（<=0 则 8）。
// interval：未满一批时多久强制刷一次（<=0 则 20ms）。
// 必须 Close，否则 flusher 泄漏。消费者从 OutChannel 读；Push 之后不要再改同一 *DataSnap。
func NewDataQueue(batchSize, outCap int, interval time.Duration) *DataQueue {
	ctx, cancelFunc := context.WithCancel(context.Background())
	if interval <= 0 {
		interval = defaultQueueTick
	}
	if batchSize <= 0 || batchSize > maxQueueBatch {
		batchSize = defaultQueueBatch
	}
	if outCap <= 0 {
		outCap = defaultQueueOutCap
	}
	q := &DataQueue{
		batchSize: batchSize,
		interval:  interval,
		data:      make([]*DataSnap, 0, batchSize),
		out:       make(chan []*DataSnap, outCap),
		ctx:       ctx,
		cancel:    cancelFunc,
	}
	q.wg.Add(1)
	go q.flusher()
	return q
}

// DataQueue 先在内存攒批，再非阻塞交给 out。
// out 满：已攒的批留在 data 里等下次刷；新 Push 进不去才返回 ErrQueueFull。
type DataQueue struct {
	batchSize int
	interval  time.Duration
	data      []*DataSnap
	out       chan []*DataSnap
	mu        sync.Mutex
	closed    bool
	dropped   atomic.Uint64 // 没进队列的条数（含 Close 时 out 满丢掉的尾巴）
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

// OutChannel 已刷出的批。range 直到 Close 后通道关闭。
func (q *DataQueue) OutChannel() <-chan []*DataSnap {
	return q.out
}

// Push 放入一条。满一批会尽量刷到 out。
// 已关闭：ErrQueueClosed。out 满且内存批已满、当前条进不去：ErrQueueFull（只丢这一条）。
// 调用后不要再改 data（没拷贝）。
func (q *DataQueue) Push(data *DataSnap) error {
	if data == nil {
		return ErrNilDataSnap
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return ErrQueueClosed
	}
	// 批已满却刷不出去：不能再 append，只拒收当前这条。
	if len(q.data) >= q.batchSize && !q.tryFlushLocked() {
		q.dropped.Add(1)
		return ErrQueueFull
	}
	q.data = append(q.data, data)
	if len(q.data) >= q.batchSize {
		_ = q.tryFlushLocked() // 刷失败就留在 data，这条已经收下
	}
	return nil
}

// Dropped 未能进入缓冲、或 Close 时未能送出的条数。
func (q *DataQueue) Dropped() uint64 { return q.dropped.Load() }

// Close 停 flusher，尽量把尾巴送进 out（不阻塞；out 满则按条计入 Dropped），然后关闭 out。
func (q *DataQueue) Close() {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	q.cancel()
	batch := q.data
	q.data = nil
	if len(batch) > 0 {
		select {
		case q.out <- batch:
		default:
			q.dropped.Add(uint64(len(batch)))
		}
	}
	q.mu.Unlock()

	q.wg.Wait()
	close(q.out)
}

// flusher 按 interval 尝试把未满批刷到 out；Close 后退出。
func (q *DataQueue) flusher() {
	defer q.wg.Done()
	ticker := time.NewTicker(q.interval)
	defer ticker.Stop()
	for {
		select {
		case <-q.ctx.Done():
			return
		case <-ticker.C:
			q.flushOnce()
		}
	}
}

// flushOnce 定时器触发：有数据且未关闭则 tryFlush。
func (q *DataQueue) flushOnce() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed || len(q.data) == 0 {
		return
	}
	_ = q.tryFlushLocked() // out 满则不动 data，下一拍再试
}

// tryFlushLocked 把当前 data 交给 out。成功则换新底层数组（旧切片已给消费者，不能 [:0] 复用）。
func (q *DataQueue) tryFlushLocked() bool {
	if len(q.data) == 0 {
		return true
	}
	select {
	case q.out <- q.data:
		q.data = make([]*DataSnap, 0, q.batchSize)
		return true
	default:
		return false
	}
}
