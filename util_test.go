package logkit

import "testing"

func TestToString(t *testing.T) {
	if toString("abc") != "abc" {
		t.Fatal("string passthrough failed")
	}
	if toString([]byte("xyz")) != "xyz" {
		t.Fatal("[]byte conversion failed")
	}
	if toString(123) == "" {
		t.Fatal("fmt conversion failed")
	}
}
