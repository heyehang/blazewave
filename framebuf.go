//go:build !js

package blazewave

import "sync"

// Process-held frame buffers. A GC cycle does not drop these arrays,
// so the next large write can borrow the same backing store.

const (
	frameBufClasses  = 12 // 1KiB .. 2MiB
	minFrameBufClass = 1024
)

type frameBufPool struct {
	mu   sync.Mutex
	free [frameBufClasses][][]byte
}

var defaultFrameBufs = &frameBufPool{}

func frameBufClass(n int) int {
	class := 0
	size := minFrameBufClass
	for size < n && class < frameBufClasses-1 {
		size <<= 1
		class++
	}
	return class
}

func frameBufClassSize(class int) int {
	return minFrameBufClass << class
}

func (p *frameBufPool) acquire(n int) []byte {
	if n <= 0 {
		return nil
	}
	class := frameBufClass(n)
	size := frameBufClassSize(class)
	if n > size {
		return make([]byte, n)
	}
	p.mu.Lock()
	stack := p.free[class]
	if len(stack) > 0 {
		buf := stack[len(stack)-1]
		p.free[class] = stack[:len(stack)-1]
		p.mu.Unlock()
		return buf[:n]
	}
	p.mu.Unlock()
	return make([]byte, size)[:n]
}

func (p *frameBufPool) release(buf []byte) {
	if cap(buf) < minFrameBufClass {
		return
	}
	class := frameBufClass(cap(buf))
	if frameBufClassSize(class) != cap(buf) {
		return
	}
	p.mu.Lock()
	p.free[class] = append(p.free[class], buf[:cap(buf)])
	p.mu.Unlock()
}

func (p *frameBufPool) idle(class int) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.free[class])
}
