//go:build load && !js

package blazewave_test

import (
	"bytes"
	"context"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/heyehang/blazewave/v2"
)

func TestLoadEcho(t *testing.T) {
	cases := []echoCase{
		{name: "c64_p64", conns: 64, payload: 64, rounds: 40},
		{name: "c64_p4096", conns: 64, payload: 4096, rounds: 20},
		{name: "c256_p64", conns: 256, payload: 64, rounds: 20},
		{name: "c256_p4096", conns: 256, payload: 4096, rounds: 10},
		{name: "c1024_p64", conns: 1024, payload: 64, rounds: 10},
		{name: "c1024_p4096", conns: 1024, payload: 4096, rounds: 5},
		{name: "slow256_p4096", conns: 256, payload: 4096, rounds: 10, slow: 1},
	}
	t.Logf("pid=%d go=%s", os.Getpid(), runtime.Version())
	t.Logf("case ok/want p50 p99 max alloc/round heapMB goroutines rssMB")
	for _, tc := range cases {
		r := runEcho(t, tc)
		t.Logf("%s %d/%d %s %s %s %d %.1f %d %.1f",
			tc.name, r.ok, r.want, r.p50, r.p99, r.max,
			r.allocPerRound, float64(r.heap)/1e6, r.goroutines, float64(r.rssKB)/1024)
	}
}

type echoCase struct {
	name    string
	conns   int
	payload int
	rounds  int
	slow    int
}

type echoResult struct {
	ok            uint64
	want          uint64
	p50           time.Duration
	p99           time.Duration
	max           time.Duration
	allocPerRound uint64
	heap          uint64
	goroutines    int
	rssKB         int
}

func runEcho(t *testing.T, tc echoCase) echoResult {
	t.Helper()
	server := blazewave.NewServer()
	server.OnBinaryMessage(func(ctx context.Context, conn *blazewave.Conn, payload []byte) error {
		return conn.Write(ctx, blazewave.MessageBinary, payload)
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := server.Accept(w, r); err != nil {
			t.Logf("accept: %v", err)
		}
	})}
	go func() { _ = httpServer.Serve(ln) }()
	defer httpServer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	url := "ws://" + ln.Addr().String() + "/"
	fast := tc.conns - tc.slow
	clients := make([]*blazewave.Conn, tc.conns)
	var dialWg sync.WaitGroup
	errCh := make(chan error, tc.conns)
	sem := make(chan struct{}, 64)
	for i := 0; i < tc.conns; i++ {
		dialWg.Add(1)
		go func(i int) {
			defer dialWg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			conn, _, err := blazewave.Dial(ctx, url, nil)
			if err != nil {
				errCh <- err
				return
			}
			clients[i] = conn
		}(i)
	}
	dialWg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	defer func() {
		for _, c := range clients {
			if c != nil {
				_ = c.Close(blazewave.StatusNormalClosure, "")
			}
		}
	}()

	if tc.slow > 0 {
		go floodUnread(clients[fast], tc.payload)
	}

	body := bytes.Repeat([]byte("b"), tc.payload)
	h := newEchoHist()
	var ok atomic.Uint64
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	var wg sync.WaitGroup
	for i := 0; i < fast; i++ {
		wg.Add(1)
		go func(conn *blazewave.Conn) {
			defer wg.Done()
			for n := 0; n < tc.rounds; n++ {
				start := time.Now()
				if err := conn.Write(ctx, blazewave.MessageBinary, body); err != nil {
					return
				}
				if _, got, err := conn.Read(ctx); err != nil || len(got) != len(body) {
					return
				}
				h.observe(time.Since(start))
				ok.Add(1)
			}
		}(clients[i])
	}
	wg.Wait()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	runtime.GC()
	var heap runtime.MemStats
	runtime.ReadMemStats(&heap)
	alloc := uint64(0)
	if tc.rounds > 0 && fast > 0 {
		alloc = (after.TotalAlloc - before.TotalAlloc) / uint64(tc.rounds*fast)
	}
	return echoResult{
		ok:            ok.Load(),
		want:          uint64(fast * tc.rounds),
		p50:           h.quantile(0.50),
		p99:           h.quantile(0.99),
		max:           time.Duration(h.max.Load()),
		allocPerRound: alloc,
		heap:          heap.HeapAlloc,
		goroutines:    runtime.NumGoroutine(),
		rssKB:         echoRSS(),
	}
}

func floodUnread(conn *blazewave.Conn, payload int) {
	body := bytes.Repeat([]byte("s"), payload)
	ctx := context.Background()
	for i := 0; i < 400; i++ {
		if err := conn.Write(ctx, blazewave.MessageBinary, body); err != nil {
			return
		}
	}
}

type echoHist struct {
	bounds []int64
	counts []atomic.Uint64
	max    atomic.Uint64
	n      atomic.Uint64
}

func newEchoHist() *echoHist {
	return &echoHist{bounds: []int64{
		50e3, 100e3, 200e3, 500e3,
		1e6, 2e6, 5e6, 10e6, 20e6, 50e6,
		100e6, 200e6, 500e6, 1e9,
	}, counts: make([]atomic.Uint64, 14)}
}

func (h *echoHist) observe(d time.Duration) {
	v := d.Nanoseconds()
	if v < 0 {
		v = 0
	}
	h.n.Add(1)
	for {
		old := h.max.Load()
		if int64(old) >= v || h.max.CompareAndSwap(old, uint64(v)) {
			break
		}
	}
	for i, bound := range h.bounds {
		if v <= bound {
			h.counts[i].Add(1)
			return
		}
	}
	h.counts[len(h.counts)-1].Add(1)
}

func (h *echoHist) quantile(q float64) time.Duration {
	total := h.n.Load()
	if total == 0 {
		return 0
	}
	target := uint64(math.Ceil(float64(total) * q))
	var acc uint64
	for i := range h.counts {
		acc += h.counts[i].Load()
		if acc >= target {
			return time.Duration(h.bounds[i])
		}
	}
	return time.Duration(h.max.Load())
}

func echoRSS() int {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		return 0
	}
	n, _ := strconv.Atoi(strings.TrimSpace(string(out)))
	return n
}
