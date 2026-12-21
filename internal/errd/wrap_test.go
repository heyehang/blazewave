package errd

import (
	"errors"
	"testing"
)

func TestWrap(t *testing.T) {
	var err error
	Wrap(&err, "read %s", "frame")
	if err != nil {
		t.Fatalf("nil wrap = %v", err)
	}

	cause := errors.New("boom")
	err = cause
	Wrap(&err, "read %s", "frame")
	if !errors.Is(err, cause) {
		t.Fatalf("wrapped = %v", err)
	}
	if err.Error() != "read frame: boom" {
		t.Fatalf("message = %q", err.Error())
	}
}
