package unix

import (
	"errors"
	"testing"
)

func TestTypedMapping(t *testing.T) {
	const flags = MAP_ANON | MAP_PRIVATE
	if _, err := Mmap(-1, 0, 0, PROT_READ, flags); !errors.Is(err, EINVAL) {
		t.Fatalf("zero-length mapping: %v", err)
	}
	b, err := Mmap(-1, 0, Getpagesize(), PROT_READ|PROT_WRITE, flags)
	if err != nil {
		t.Fatal(err)
	}
	b[0], b[len(b)-1] = 1, 2
	if b[0]+b[len(b)-1] != 3 {
		t.Error("mapping is not writable")
	}
	if err := Munmap(b[1:]); !errors.Is(err, EINVAL) {
		t.Fatalf("partial unmap: %v", err)
	}
	if err := Munmap(b); err != nil {
		t.Fatal(err)
	}
	if err := Munmap(b); !errors.Is(err, EINVAL) {
		t.Fatalf("repeated unmap: %v", err)
	}
}
