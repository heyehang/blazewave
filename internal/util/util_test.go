package util

import (
	"bytes"
	"io"
	"testing"
)

func TestWriterAndReaderFunc(t *testing.T) {
	var got []byte
	w := WriterFunc(func(p []byte) (int, error) {
		got = append(got, p...)
		return len(p), nil
	})
	n, err := w.Write([]byte("abc"))
	if err != nil || n != 3 || string(got) != "abc" {
		t.Fatalf("write = %d %v %q", n, err, got)
	}

	r := ReaderFunc(func(p []byte) (int, error) {
		return copy(p, "xyz"), io.EOF
	})
	buf := make([]byte, 8)
	n, err = r.Read(buf)
	if n != 3 || err != io.EOF || !bytes.Equal(buf[:n], []byte("xyz")) {
		t.Fatalf("read = %d %v %q", n, err, buf[:n])
	}
}
