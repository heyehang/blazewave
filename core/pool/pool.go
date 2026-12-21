package pool

import (
	"math/bits"
	"sync"

	"github.com/heyehang/blazewave/v2/core/timer"
)

// Option ring pool options.
type option struct {
	Reader ringPool
	Writer ringPool
	Timers ringTimerPool
}

type ringPool struct {
	poolSize int
	bufNum   int
	bufSize  int
}

type ringTimerPool struct {
	poolSize int
	capacity int
}

// lazyPool allocates its buffers on first use.
type lazyPool struct {
	once sync.Once
	pool Pool
}

// lazyTimer starts its goroutine on first use.
type lazyTimer struct {
	once  sync.Once
	timer timer.Timer
}

// RingPool ring pool.
// Shards allocate on first use so a process with no connections does not
// reserve every buffer up front.
type RingPool struct {
	opt     *option
	readers []lazyPool
	writers []lazyPool
	timers  []lazyTimer
}

// newDefaultRingPool new a default ring pool.
func newDefaultRingPool() *option {
	return &option{
		Reader: ringPool{
			poolSize: 32,
			bufNum:   32,
			bufSize:  8192,
		},
		Writer: ringPool{
			poolSize: 32,
			bufNum:   32,
			bufSize:  8192,
		},
		Timers: ringTimerPool{
			poolSize: 32,
			capacity: 2048,
		},
	}
}

// ringPoolOption ring pool option.
type Option func(*option)

func WithRingPool(reader, writer ringPool) Option {
	return func(opt *option) {
		opt.Reader = reader
		opt.Writer = writer
	}
}

// WithBufferSize sets the size of each reader and writer buffer in bytes.
// A server connection holds one reader buffer for its whole life, so the
// reader size is a per-connection memory cost. Sizes <= 0 keep the default
// of 8192; frames larger than the buffer are still read in full.
func WithBufferSize(reader, writer int) Option {
	return func(opt *option) {
		if reader > 0 {
			opt.Reader.bufSize = reader
		}
		if writer > 0 {
			opt.Writer.bufSize = writer
		}
	}
}

func WithTimerPool(timers ringTimerPool) Option {
	return func(opt *option) {
		opt.Timers = timers
	}
}

// NewRingPool new a ring pool.
func NewRingPool(options ...Option) (r *RingPool) {
	opt := newDefaultRingPool()
	for _, option := range options {
		option(opt)
	}

	r = &RingPool{
		opt: opt,
	}

	opt.Reader.poolSize = nextPowerOfTwo(opt.Reader.poolSize)
	opt.Writer.poolSize = nextPowerOfTwo(opt.Writer.poolSize)
	opt.Timers.poolSize = nextPowerOfTwo(opt.Timers.poolSize)

	r.readers = make([]lazyPool, opt.Reader.poolSize)
	r.writers = make([]lazyPool, opt.Writer.poolSize)
	r.timers = make([]lazyTimer, opt.Timers.poolSize)

	return
}

// Reader returns the reader buffer pool for a shard, allocating it on first use.
func (r *RingPool) Reader(rn int) *Pool {
	s := &r.readers[rn&(r.opt.Reader.poolSize-1)]
	s.once.Do(func() {
		s.pool.Init(r.opt.Reader.bufNum, r.opt.Reader.bufSize)
	})
	return &s.pool
}

// Writer returns the writer buffer pool for a shard, allocating it on first use.
func (r *RingPool) Writer(rn int) *Pool {
	s := &r.writers[rn&(r.opt.Writer.poolSize-1)]
	s.once.Do(func() {
		s.pool.Init(r.opt.Writer.bufNum, r.opt.Writer.bufSize)
	})
	return &s.pool
}

// Timer returns the timer for a shard, starting it on first use.
func (r *RingPool) Timer(tn int) *timer.Timer {
	s := &r.timers[tn&(r.opt.Timers.poolSize-1)]
	s.once.Do(func() {
		s.timer.Init(r.opt.Timers.capacity)
	})
	return &s.timer
}

// Close stops every timer shard. Shards that never started are marked stopped
// so a later Timer call does not start a goroutine. Buffer pools stay usable.
func (r *RingPool) Close() {
	for i := range r.timers {
		s := &r.timers[i]
		s.once.Do(func() {})
		s.timer.Stop()
	}
}

// nextPowerOfTwo returns the smallest power of two that is >= n.
func nextPowerOfTwo(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << uint(bits.Len(uint(n-1)))
}
