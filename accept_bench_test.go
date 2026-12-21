//go:build !js

package blazewave_test

import (
	"bufio"
	"net"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/heyehang/blazewave/v2"
	"github.com/heyehang/blazewave/v2/core/pool"
	"github.com/heyehang/blazewave/v2/internal/test/xrand"
)

func pooledAcceptOptions() *blazewave.AcceptOptions {
	return &blazewave.AcceptOptions{
		CommonOptions: blazewave.CommonOptions{
			ReaderPool: pool.NewPool(8, 256),
			WriterPool: pool.NewPool(8, 256),
		},
	}
}

// acceptOnce upgrades a fake request over net.Pipe and tears the connection
// down with CloseNow: nothing reads the peer end, so a close handshake would
// block until its timeout and dominate the measurement.
func acceptOnce(opts *blazewave.AcceptOptions) error {
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("Connection", "Upgrade")
	r.Header.Set("Upgrade", "websocket")
	r.Header.Set("Sec-WebSocket-Version", "13")
	r.Header.Set("Sec-WebSocket-Key", xrand.Base64(16))

	serverEnd, peerEnd := net.Pipe()
	defer peerEnd.Close()

	hijacker := mockHijacker{
		ResponseWriter: w,
		hijack: func() (net.Conn, *bufio.ReadWriter, error) {
			rw := bufio.NewReadWriter(bufio.NewReader(serverEnd), bufio.NewWriter(serverEnd))
			return serverEnd, rw, nil
		},
	}

	conn, err := blazewave.Accept(hijacker, r, opts)
	if err != nil {
		return err
	}
	return conn.CloseNow()
}

func BenchmarkAccept(b *testing.B) {
	b.Run("pool_8_buf_256", func(b *testing.B) {
		opts := pooledAcceptOptions()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := acceptOnce(opts); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("without_pool", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := acceptOnce(nil); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkAcceptConcurrent(b *testing.B) {
	b.Run("pool_8", func(b *testing.B) {
		opts := pooledAcceptOptions()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if err := acceptOnce(opts); err != nil {
					b.Fatal(err)
				}
			}
		})
	})

	b.Run("without_pool", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if err := acceptOnce(nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
}

func TestAcceptBenchmarkHelperDoesNotBlock(t *testing.T) {
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 20; i++ {
			if err := acceptOnce(pooledAcceptOptions()); err != nil {
				done <- err
				return
			}
			if err := acceptOnce(nil); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("accept+CloseNow over net.Pipe blocked; benchmarks would measure a timeout")
	}
}
