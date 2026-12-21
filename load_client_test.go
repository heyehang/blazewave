//go:build load && !js

package blazewave_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/heyehang/blazewave/v2"
)

func init() {
	runLoadClient = func() bool {
		if os.Getenv("BLAZEWAVE_LOAD_CLIENT") == "" {
			return false
		}
		os.Exit(runTransportClient())
		return true
	}
}

type clientReport struct {
	Received uint64  `json:"received"`
	P50Ns    int64   `json:"p50_ns"`
	P99Ns    int64   `json:"p99_ns"`
	MaxNs    int64   `json:"max_ns"`
	Samples  []int64 `json:"samples,omitempty"`
	Error    string  `json:"error,omitempty"`
}

func runTransportClient() int {
	url := os.Getenv("LOAD_URL")
	n := envInt("LOAD_N", 0)
	slow := envInt("LOAD_SLOW", 0)
	expect := envInt("LOAD_EXPECT", 0)
	if url == "" || n <= 0 {
		fmt.Fprintf(os.Stderr, "missing LOAD_URL or LOAD_N\n")
		return 2
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	var received atomic.Uint64
	perConn := make([]atomic.Uint64, n)
	dump := func(reason string) {
		min, max, full := uint64(^uint64(0)), uint64(0), 0
		fast := n - slow
		for i := 0; i < fast; i++ {
			got := perConn[i].Load()
			if got < min {
				min = got
			}
			if got > max {
				max = got
			}
			if expect > 0 && int(got) >= expect {
				full++
			}
		}
		if fast == 0 {
			min = 0
		}
		fmt.Fprintf(os.Stderr, "client dump reason=%s received=%d min=%d max=%d full=%d/%d expect=%d\n",
			reason, received.Load(), min, max, full, fast, expect)
	}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		select {
		case <-sigCh:
			dump("signal")
			os.Exit(1)
		case <-ctx.Done():
			dump("deadline")
		}
	}()

	clients := make([]*blazewave.Conn, n)
	var dialWg sync.WaitGroup
	errCh := make(chan error, n)
	sem := make(chan struct{}, 64)
	for i := 0; i < n; i++ {
		dialWg.Add(1)
		go func(i int) {
			defer dialWg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			dialURL := url
			if i >= n-slow {
				if stringsContainsQuery(dialURL) {
					dialURL += "&slow=1"
				} else {
					dialURL += "?slow=1"
				}
			}
			conn, _, err := blazewave.Dial(ctx, dialURL, nil)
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
		fmt.Fprintf(os.Stderr, "dial: %v\n", err)
		return 1
	}
	fmt.Printf("READY %d\n", n)

	if os.Getenv("LOAD_MODE") == "inbound" {
		var wrote atomic.Uint64
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(conn *blazewave.Conn) {
				defer wg.Done()
				payload := make([]byte, envInt("LOAD_PAYLOAD", 64))
				for m := 0; m < expect; m++ {
					binary.BigEndian.PutUint64(payload, uint64(time.Now().UnixNano()))
					if err := conn.Write(ctx, blazewave.MessageBinary, payload); err != nil {
						return
					}
					wrote.Add(1)
				}
			}(clients[i])
		}
		wg.Wait()
		for _, c := range clients {
			if c != nil {
				_ = c.Close(blazewave.StatusNormalClosure, "")
			}
		}
		_ = json.NewEncoder(os.Stdout).Encode(clientReport{Received: wrote.Load()})
		return 0
	}

	fast := n - slow
	parts := make([][]int64, fast)
	var wg sync.WaitGroup
	for i := 0; i < fast; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			parts[i] = readClientStamps(ctx, clients[i], expect, &received, &perConn[i])
		}(i)
	}
	wg.Wait()
	samples := flattenInt64(parts)
	p50, p99, max := percentileNs(parts)
	rep := clientReport{Received: received.Load(), P50Ns: p50, P99Ns: p99, MaxNs: max, Samples: samples}
	_ = json.NewEncoder(os.Stdout).Encode(rep)
	for _, c := range clients {
		if c != nil {
			_ = c.Close(blazewave.StatusNormalClosure, "")
		}
	}
	return 0
}

func stringsContainsQuery(url string) bool {
	for i := 0; i < len(url); i++ {
		if url[i] == '?' {
			return true
		}
	}
	return false
}

func readClientStamps(ctx context.Context, conn *blazewave.Conn, expect int, got *atomic.Uint64, per *atomic.Uint64) []int64 {
	out := make([]int64, 0, expect)
	for expect <= 0 || len(out) < expect {
		if expect <= 0 && ctx.Err() != nil {
			return out
		}
		_, payload, err := conn.Read(ctx)
		if err != nil {
			return out
		}
		if len(payload) < 8 {
			continue
		}
		sent := int64(binary.BigEndian.Uint64(payload[:8]))
		out = append(out, time.Now().UnixNano()-sent)
		got.Add(1)
		per.Add(1)
	}
	return out
}

func flattenInt64(parts [][]int64) []int64 {
	n := 0
	for _, p := range parts {
		n += len(p)
	}
	all := make([]int64, 0, n)
	for _, p := range parts {
		all = append(all, p...)
	}
	return all
}

func percentileNs(parts [][]int64) (p50, p99, max int64) {
	all := flattenInt64(parts)
	if len(all) == 0 {
		return 0, 0, 0
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	n := len(all)
	return all[(n-1)*50/100], all[(n-1)*99/100], all[n-1]
}

func envInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}
