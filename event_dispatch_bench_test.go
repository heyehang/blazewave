//go:build !js

package blazewave

import (
	"context"
	"testing"
)

func BenchmarkEventDispatch(b *testing.B) {
	payload := []byte("payload")
	noop := func(ctx context.Context, conn *Conn, p []byte) error { return nil }
	passthrough := func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, args *EventArgs) error { return next(ctx, args) }
	}

	cases := []struct {
		name     string
		handlers int
		mws      int
	}{
		{"handlers_1_mws_0", 1, 0},
		{"handlers_3_mws_0", 3, 0},
		{"handlers_3_mws_2", 3, 2},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			e := NewEvent()
			for i := 0; i < tc.handlers; i++ {
				e.OnBinaryMessage(noop)
			}
			for i := 0; i < tc.mws; i++ {
				e.Use(passthrough)
			}
			conn := &Conn{}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := e.handleMessage(ctx, conn, MessageBinary, payload); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
