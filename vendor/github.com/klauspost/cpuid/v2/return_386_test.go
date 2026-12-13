//go:build 386 && !gccgo && !noasm && !appengine

package cpuid

import "testing"

func TestDarwinAVX512Stub386(t *testing.T) {
	if asmDarwinHasAVX512() {
		t.Fatal("386 stub reported AVX-512")
	}
}
