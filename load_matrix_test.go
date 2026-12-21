//go:build load && !js

package blazewave_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/heyehang/blazewave/v2"
)

const (
	loadServerProcs  = 4
	loadClientBudget = 4
)

func TestLoadTransportClientProcs(t *testing.T) {
	prev := runtime.GOMAXPROCS(loadServerProcs)
	defer runtime.GOMAXPROCS(prev)
	t.Logf("pid=%d go=%s server_gomaxprocs=%d client_budget=%d", os.Getpid(), runtime.Version(), runtime.GOMAXPROCS(0), loadClientBudget)
	for _, k := range []int{1, 2, 4} {
		t.Setenv("LOAD_CLIENTS", strconv.Itoa(k))
		for i := 1; i <= 3; i++ {
			for _, tc := range []matrixCase{
				{name: "paced_c256_p64", conns: 256, payload: 64, rate: 50, duration: 2 * time.Second},
				{name: "paced_c1024_p64", conns: 1024, payload: 64, rate: 20, duration: 2 * time.Second},
			} {
				r := runPaced(t, tc)
				t.Logf("k=%d run=%d %s %d/%d arrival_p99=%s", k, i, tc.name, r.got, r.want, r.p99)
			}
		}
	}
}

// Transport matrix after the measurement fixes:
// sweep is one write to every connection, paced is a fixed send rate,
// slow leaves one unread client and writes until that socket stalls.
func TestLoadTransport(t *testing.T) {
	prev := runtime.GOMAXPROCS(loadServerProcs)
	defer runtime.GOMAXPROCS(prev)
	k, each := loadClientLayout()
	t.Logf("pid=%d go=%s server_gomaxprocs=%d client_procs=%d client_gomaxprocs=%d cores=%d",
		os.Getpid(), runtime.Version(), runtime.GOMAXPROCS(0), k, each, loadServerProcs+k*each)

	t.Logf("sweep recv arrivalP50 arrivalP99 arrivalMax sweepP99 alloc/msg heapMB heapInuseMB goroutines rssMB")
	for _, tc := range []matrixCase{
		{name: "sweep_c64_p64", conns: 64, payload: 64, rounds: 20},
		{name: "sweep_c256_p64", conns: 256, payload: 64, rounds: 20},
		{name: "sweep_c1024_p64", conns: 1024, payload: 64, rounds: 10},
		{name: "sweep_c256_p4096", conns: 256, payload: 4096, rounds: 10},
		{name: "sweep_c1024_p4096", conns: 1024, payload: 4096, rounds: 5},
	} {
		r := runSweep(t, tc)
		t.Logf("%s %d/%d %s %s %s %s %d %.1f %.1f %d %.1f",
			tc.name, r.got, r.want, r.p50, r.p99, r.max, r.sweepP99,
			r.allocPerMsg, float64(r.heap)/1e6, float64(r.heapInuse)/1e6, r.goroutines, float64(r.rssKB)/1024)
	}

	t.Logf("paced recv p50 p99 max alloc/msg heapMB heapInuseMB goroutines rssMB")
	for _, tc := range []matrixCase{
		{name: "paced_c64_p64", conns: 64, payload: 64, rate: 200, duration: 2 * time.Second},
		{name: "paced_c256_p64", conns: 256, payload: 64, rate: 50, duration: 2 * time.Second},
		{name: "paced_c1024_p64", conns: 1024, payload: 64, rate: 20, duration: 2 * time.Second},
		{name: "paced_c256_p4096", conns: 256, payload: 4096, rate: 20, duration: 2 * time.Second},
		{name: "paced_c1024_p4096", conns: 1024, payload: 4096, rate: 10, duration: 2 * time.Second},
	} {
		r := runPaced(t, tc)
		t.Logf("%s %d/%d %s %s %s %d %.1f %.1f %d %.1f",
			tc.name, r.got, r.want, r.p50, r.p99, r.max,
			r.allocPerMsg, float64(r.heap)/1e6, float64(r.heapInuse)/1e6, r.goroutines, float64(r.rssKB)/1024)
	}

	t.Logf("slow recv p50 p99 max alloc/msg heapMB heapInuseMB goroutines rssMB writeErr stalled")
	slow := runSlow(t, matrixCase{name: "slow256_p4096", conns: 256, payload: 4096, slow: 1})
	t.Logf("%s %d/%d %s %s %s %d %.1f %.1f %d %.1f %d %v",
		"slow256_p4096", slow.got, slow.want, slow.p50, slow.p99, slow.max,
		slow.allocPerMsg, float64(slow.heap)/1e6, float64(slow.heapInuse)/1e6, slow.goroutines, float64(slow.rssKB)/1024,
		slow.writeErr, slow.stalled)

	t.Logf("inbound recv p50 p99 max alloc/msg heapMB heapInuseMB goroutines rssMB")
	for _, tc := range []matrixCase{
		{name: "in_c256_p64", conns: 256, payload: 64, rounds: 20},
		{name: "in_c1024_p64", conns: 1024, payload: 64, rounds: 10},
	} {
		r := runInboundProc(t, tc)
		t.Logf("%s %d/%d %s %s %s %d %.1f %.1f %d %.1f",
			tc.name, r.got, r.want, r.p50, r.p99, r.max,
			r.allocPerMsg, float64(r.heap)/1e6, float64(r.heapInuse)/1e6, r.goroutines, float64(r.rssKB)/1024)
	}
}

type matrixCase struct {
	name     string
	conns    int
	payload  int
	rounds   int
	rate     int
	duration time.Duration
	slow     int
}

type matrixResult struct {
	got         uint64
	want        uint64
	p50         time.Duration
	p99         time.Duration
	max         time.Duration
	allocPerMsg uint64
	heap        uint64
	heapInuse   uint64
	goroutines  int
	rssKB       int
	writeErr    uint64
	stalled     bool
	sweepP99    time.Duration
}

type fanoutEnv struct {
	accepted []*blazewave.Conn
	slow     []*blazewave.Conn
	mu       sync.Mutex
	server   *http.Server
	ln       net.Listener
}

func TestLoadScale(t *testing.T) {
	waitTimeWait(t)
	prev := runtime.GOMAXPROCS(loadServerProcs)
	defer runtime.GOMAXPROCS(prev)
	r := runSweep(t, matrixCase{name: "sweep_c10000_p64", conns: 10000, payload: 64, rounds: 3})
	t.Logf("sweep_c10000_p64 %d/%d %s %s %s %s %.1f %.1f %d %.1f",
		r.got, r.want, r.p50, r.p99, r.max, r.sweepP99,
		float64(r.heap)/1e6, float64(r.heapInuse)/1e6, r.goroutines, float64(r.rssKB)/1024)
}

func startFanoutServer(t *testing.T, n int) *fanoutEnv {
	t.Helper()
	env := &fanoutEnv{accepted: make([]*blazewave.Conn, 0, n)}
	server := blazewave.NewServer()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	env.ln = ln
	env.server = &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := server.Accept(w, r)
		if err != nil {
			t.Logf("accept: %v", err)
			return
		}
		env.mu.Lock()
		if r.URL.Query().Get("slow") == "1" {
			env.slow = append(env.slow, conn)
		} else {
			env.accepted = append(env.accepted, conn)
		}
		env.mu.Unlock()
	})}
	go func() { _ = env.server.Serve(ln) }()
	return env
}

func (e *fanoutEnv) close() {
	for _, conn := range e.snapshot() {
		_ = conn.CloseNow()
	}
	_ = e.server.Close()
}

func (e *fanoutEnv) snapshot() []*blazewave.Conn {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]*blazewave.Conn, 0, len(e.accepted)+len(e.slow))
	out = append(out, e.accepted...)
	out = append(out, e.slow...)
	return out
}

func (e *fanoutEnv) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.accepted) + len(e.slow)
}

func (e *fanoutEnv) healthy() []*blazewave.Conn {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]*blazewave.Conn(nil), e.accepted...)
}

func (e *fanoutEnv) slowConns() []*blazewave.Conn {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]*blazewave.Conn(nil), e.slow...)
}

func runSweep(t *testing.T, tc matrixCase) matrixResult {
	t.Helper()
	env := startFanoutServer(t, tc.conns)
	defer env.close()
	client := startLoadClient(t, "ws://"+env.ln.Addr().String()+"/", tc.conns, 0, tc.rounds, "fanout")
	defer client.stop()
	waitUntil(t, 30*time.Second, func() bool { return env.count() == tc.conns })

	body := make([]byte, tc.payload)
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	sweeps := make([]time.Duration, 0, tc.rounds)
	for seq := 0; seq < tc.rounds; seq++ {
		start := time.Now()
		binary.BigEndian.PutUint64(body, uint64(start.UnixNano()))
		for _, conn := range env.snapshot() {
			if err := conn.Write(context.Background(), blazewave.MessageBinary, body); err != nil {
				t.Logf("sweep write: %v", err)
			}
		}
		sweeps = append(sweeps, time.Since(start))
	}
	rep := client.wait(t, 30*time.Second)
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	_, sweepP99, _ := durationPercentiles(sweeps)
	res := finishClientResult(rep, uint64(tc.conns*tc.rounds), before, after, tc.conns*tc.rounds)
	res.sweepP99 = sweepP99
	return res
}

func runPaced(t *testing.T, tc matrixCase) matrixResult {
	t.Helper()
	messages := tc.rate * int(tc.duration/time.Second)
	if messages < 1 {
		messages = 1
	}
	env := startFanoutServer(t, tc.conns)
	defer env.close()
	client := startLoadClient(t, "ws://"+env.ln.Addr().String()+"/", tc.conns, 0, messages, "fanout")
	defer client.stop()
	waitUntil(t, 30*time.Second, func() bool { return env.count() == tc.conns })

	body := make([]byte, tc.payload)
	interval := time.Second / time.Duration(tc.rate)
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	sent := 0
	for sent < messages {
		<-ticker.C
		binary.BigEndian.PutUint64(body, uint64(time.Now().UnixNano()))
		for _, conn := range env.snapshot() {
			if err := conn.Write(context.Background(), blazewave.MessageBinary, body); err != nil {
				t.Logf("paced write: %v", err)
			}
		}
		sent++
	}
	rep := client.wait(t, 30*time.Second)
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	return finishClientResult(rep, uint64(tc.conns*sent), before, after, tc.conns*sent)
}

func runSlow(t *testing.T, tc matrixCase) matrixResult {
	t.Helper()
	env := startFanoutServer(t, tc.conns)
	defer env.close()
	// Healthy clients read until the server closes them. Expect is left 0 so
	// they keep reading while the slow socket is filled.
	client := startLoadClient(t, "ws://"+env.ln.Addr().String()+"/", tc.conns, tc.slow, 0, "fanout")
	defer client.stop()
	waitUntil(t, 30*time.Second, func() bool { return env.count() == tc.conns })

	fast := env.healthy()
	slowConn := env.slowConns()[0]
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	var writeErr atomic.Uint64
	var stalled atomic.Bool
	slowDone := make(chan struct{})
	go func() {
		defer close(slowDone)
		slowBody := make([]byte, tc.payload)
		written := 0
		for written < 2<<20 {
			binary.BigEndian.PutUint64(slowBody[:8], uint64(time.Now().UnixNano()))
			start := time.Now()
			err := slowConn.Write(context.Background(), blazewave.MessageBinary, slowBody)
			if err != nil {
				writeErr.Add(1)
				return
			}
			written += len(slowBody)
			if time.Since(start) > 50*time.Millisecond {
				stalled.Store(true)
				return
			}
		}
		stalled.Store(true)
	}()

	healthyMsgs := 40
	body := make([]byte, tc.payload)
	for seq := 0; seq < healthyMsgs; seq++ {
		binary.BigEndian.PutUint64(body, uint64(time.Now().UnixNano()))
		for _, conn := range fast {
			if err := conn.Write(context.Background(), blazewave.MessageBinary, body); err != nil {
				writeErr.Add(1)
			}
		}
	}
	select {
	case <-slowDone:
	case <-time.After(10 * time.Second):
		stalled.Store(true)
	}
	// Healthy readers stop when the client process sees the server close.
	for _, conn := range env.snapshot() {
		_ = conn.Close(blazewave.StatusNormalClosure, "")
	}
	rep := client.wait(t, 20*time.Second)
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	res := finishClientResult(rep, uint64((tc.conns-tc.slow)*healthyMsgs), before, after, (tc.conns-tc.slow)*healthyMsgs)
	res.writeErr = writeErr.Load()
	res.stalled = stalled.Load()
	return res
}

func runInboundProc(t *testing.T, tc matrixCase) matrixResult {
	t.Helper()
	server := blazewave.NewServer()
	var got atomic.Uint64
	samples := make([]int64, tc.conns*tc.rounds)
	server.OnBinaryMessage(func(ctx context.Context, conn *blazewave.Conn, payload []byte) error {
		if len(payload) < 8 {
			return nil
		}
		sent := int64(binary.BigEndian.Uint64(payload[:8]))
		i := got.Add(1) - 1
		if int(i) < len(samples) {
			samples[i] = time.Now().UnixNano() - sent
		}
		return nil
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

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	client := startLoadClientPayload(t, "ws://"+ln.Addr().String()+"/", tc.conns, 0, tc.rounds, "inbound", tc.payload)
	defer client.stop()
	waitUntil(t, 20*time.Second, func() bool {
		return got.Load() >= uint64(tc.conns*tc.rounds)
	})
	_ = client.wait(t, 20*time.Second)
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	p50, p99, max := percentileInt64(samples, int(got.Load()))
	runtime.GC()
	var heap runtime.MemStats
	runtime.ReadMemStats(&heap)
	div := uint64(tc.conns * tc.rounds)
	alloc := uint64(0)
	if div > 0 {
		alloc = (after.TotalAlloc - before.TotalAlloc) / div
	}
	return matrixResult{
		got: got.Load(), want: div,
		p50: p50, p99: p99, max: max,
		allocPerMsg: alloc, heap: heap.HeapAlloc,
		goroutines: runtime.NumGoroutine(), rssKB: echoRSS(),
	}
}

type loadProc struct {
	cmd    *exec.Cmd
	stdout *bufio.Reader
}

type loadClient struct {
	procs []*loadProc
}

func loadClientLayout() (k, each int) {
	k = envInt("LOAD_CLIENTS", 1)
	if k < 1 {
		k = 1
	}
	each = loadClientBudget / k
	if each < 1 {
		each = 1
	}
	return k, each
}

func splitCounts(n, k int) []int {
	if k > n {
		k = n
	}
	if k < 1 {
		k = 1
	}
	out := make([]int, k)
	base := n / k
	rem := n % k
	for i := 0; i < k; i++ {
		out[i] = base
		if i < rem {
			out[i]++
		}
	}
	return out
}

func startLoadClient(t *testing.T, url string, n, slow, expect int, mode string) *loadClient {
	t.Helper()
	return startLoadClientPayload(t, url, n, slow, expect, mode, 64)
}

func startLoadClientPayload(t *testing.T, url string, n, slow, expect int, mode string, payload int) *loadClient {
	t.Helper()
	k, each := loadClientLayout()
	counts := splitCounts(n, k)
	if slow > 0 && counts[len(counts)-1] < slow {
		t.Fatalf("last client process has %d conns, slow=%d", counts[len(counts)-1], slow)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	client := &loadClient{procs: make([]*loadProc, 0, len(counts))}
	for i, count := range counts {
		procSlow := 0
		if i == len(counts)-1 {
			procSlow = slow
		}
		cmd := exec.Command(exe)
		cmd.Env = append(os.Environ(),
			"BLAZEWAVE_LOAD_CLIENT=1",
			"LOAD_URL="+url,
			"LOAD_N="+strconv.Itoa(count),
			"LOAD_SLOW="+strconv.Itoa(procSlow),
			"LOAD_EXPECT="+strconv.Itoa(expect),
			"LOAD_MODE="+mode,
			"LOAD_PAYLOAD="+strconv.Itoa(payload),
			"GOMAXPROCS="+strconv.Itoa(each),
		)
		cmd.Stderr = os.Stderr
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		reader := bufio.NewReader(stdout)
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("client ready: %v", err)
		}
		if !strings.HasPrefix(line, "READY ") {
			t.Fatalf("client ready line = %q", line)
		}
		client.procs = append(client.procs, &loadProc{cmd: cmd, stdout: reader})
	}
	return client
}

func (c *loadClient) wait(t *testing.T, d time.Duration) clientReport {
	t.Helper()
	type one struct {
		rep clientReport
		err error
	}
	done := make(chan one, len(c.procs))
	for _, proc := range c.procs {
		go func(proc *loadProc) {
			line, err := proc.stdout.ReadString('\n')
			var rep clientReport
			if err != nil {
				done <- one{err: err}
				return
			}
			if err := json.Unmarshal([]byte(line), &rep); err != nil {
				rep.Error = fmt.Sprintf("%v: %s", err, line)
			}
			done <- one{rep: rep}
		}(proc)
	}
	deadline := time.After(d)
	var merged clientReport
	got := 0
	for got < len(c.procs) {
		select {
		case item := <-done:
			if item.err != nil {
				merged.Error = item.err.Error()
			}
			if item.rep.Error != "" {
				merged.Error = item.rep.Error
				t.Logf("client: %s", item.rep.Error)
			}
			merged.Received += item.rep.Received
			merged.Samples = append(merged.Samples, item.rep.Samples...)
			got++
		case <-deadline:
			for _, proc := range c.procs {
				if proc.cmd.Process != nil {
					_ = proc.cmd.Process.Signal(syscall.SIGTERM)
				}
			}
			time.Sleep(500 * time.Millisecond)
			for _, proc := range c.procs {
				if proc.cmd.Process != nil {
					_ = proc.cmd.Process.Kill()
				}
			}
			t.Fatalf("client timed out")
			return clientReport{}
		}
	}
	if len(merged.Samples) > 0 {
		all := append([]int64(nil), merged.Samples...)
		sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
		n := len(all)
		merged.P50Ns = all[(n-1)*50/100]
		merged.P99Ns = all[(n-1)*99/100]
		merged.MaxNs = all[n-1]
	}
	return merged
}

func (c *loadClient) stop() {
	for _, proc := range c.procs {
		if proc.cmd.Process != nil {
			_ = proc.cmd.Process.Kill()
			_ = proc.cmd.Wait()
		}
	}
}

func finishResult(rep clientReport, want uint64, p50, p99, max time.Duration, before, after runtime.MemStats, messages int) matrixResult {
	runtime.GC()
	debug.FreeOSMemory()
	var heap runtime.MemStats
	runtime.ReadMemStats(&heap)
	alloc := uint64(0)
	if messages > 0 {
		alloc = (after.TotalAlloc - before.TotalAlloc) / uint64(messages)
	}
	return matrixResult{
		got: rep.Received, want: want,
		p50: p50, p99: p99, max: max,
		allocPerMsg: alloc, heap: heap.HeapAlloc, heapInuse: heap.HeapInuse,
		goroutines: runtime.NumGoroutine(), rssKB: echoRSS(),
	}
}

func finishClientResult(rep clientReport, want uint64, before, after runtime.MemStats, messages int) matrixResult {
	return finishResult(rep, want, time.Duration(rep.P50Ns), time.Duration(rep.P99Ns), time.Duration(rep.MaxNs), before, after, messages)
}

func waitTimeWait(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		n := timeWaitCount()
		t.Logf("time_wait=%d", n)
		if n < 3000 {
			return
		}
		time.Sleep(2 * time.Second)
	}
	t.Logf("time_wait still high after cooldown")
}

func timeWaitCount() int {
	out, err := exec.Command("netstat", "-an", "-p", "tcp").Output()
	if err != nil {
		return 0
	}
	n := 0
	for _, line := range strings.Split(string(out), "\n") {
		if strings.Contains(line, "TIME_WAIT") {
			n++
		}
	}
	return n
}

func durationPercentiles(samples []time.Duration) (p50, p99, max time.Duration) {
	if len(samples) == 0 {
		return 0, 0, 0
	}
	all := append([]time.Duration(nil), samples...)
	for i := 0; i < len(all); i++ {
		for j := i + 1; j < len(all); j++ {
			if all[j] < all[i] {
				all[i], all[j] = all[j], all[i]
			}
		}
	}
	n := len(all)
	return all[(n-1)*50/100], all[(n-1)*99/100], all[n-1]
}

func percentileInt64(samples []int64, n int) (p50, p99, max time.Duration) {
	if n <= 0 {
		return 0, 0, 0
	}
	if n > len(samples) {
		n = len(samples)
	}
	all := make([]int64, n)
	copy(all, samples[:n])
	for i := 0; i < n; i++ {
		for j := i + 1; j < n; j++ {
			if all[j] < all[i] {
				all[i], all[j] = all[j], all[i]
			}
		}
	}
	return time.Duration(all[(n-1)*50/100]), time.Duration(all[(n-1)*99/100]), time.Duration(all[n-1])
}

func waitUntil(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}
