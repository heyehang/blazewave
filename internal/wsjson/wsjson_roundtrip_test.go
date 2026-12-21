//go:build !js

package wsjson_test

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/heyehang/blazewave/v2"
	"github.com/heyehang/blazewave/v2/internal/wsjson"
)

func TestJSONRoundTrip(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := blazewave.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		defer conn.CloseNow()
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		var in map[string]string
		if err := wsjson.Read(ctx, conn, &in); err != nil {
			t.Errorf("read: %v", err)
			return
		}
		if err := wsjson.Write(ctx, conn, in); err != nil {
			t.Errorf("write: %v", err)
		}
	})}
	go func() { _ = httpServer.Serve(ln) }()
	t.Cleanup(func() { _ = httpServer.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := blazewave.Dial(ctx, "ws://"+ln.Addr().String()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	if err := wsjson.Write(ctx, conn, map[string]string{"k": "v"}); err != nil {
		t.Fatal(err)
	}
	var out map[string]string
	if err := wsjson.Read(ctx, conn, &out); err != nil {
		t.Fatal(err)
	}
	if out["k"] != "v" {
		t.Fatalf("echo = %#v", out)
	}
}
