package assert

import (
	"errors"
	"testing"
)

func TestAssertHelpers(t *testing.T) {
	Equal(t, "value", 1, 1)
	Success(t, nil)
	Error(t, errors.New("boom"))
	Contains(t, "websocket", "socket")
	ErrorIs(t, errEOF, errEOF)
}

var errEOF = errors.New("eof")
