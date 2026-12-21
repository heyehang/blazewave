package xrand

import "testing"

func TestRandomHelpers(t *testing.T) {
	if len(Bytes(8)) != 8 {
		t.Fatal("Bytes length")
	}
	if len(String(12)) != 12 {
		t.Fatal("String length")
	}
	_ = Bool()
	n := Int(5)
	if n < 0 || n >= 5 {
		t.Fatalf("Int = %d", n)
	}
	if Base64(6) == "" {
		t.Fatal("Base64 empty")
	}
}
