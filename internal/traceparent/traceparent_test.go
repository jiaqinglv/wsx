package traceparent

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
)

const (
	validTrace  = "4bf92f3577b34da6a3ce929d0e0e4736"
	validParent = "00f067aa0ba902b7"
	zeroTrace   = "00000000000000000000000000000000"
	zeroParent  = "0000000000000000"
)

func TestParseValid(t *testing.T) {
	cases := []struct {
		name  string
		head  string
		flags byte
	}{
		{"w3c-example", "00-" + validTrace + "-" + validParent + "-01", 0x01},
		{"flags-zero", "00-" + validTrace + "-" + validParent + "-00", 0x00},
		{"flags-full", "00-" + validTrace + "-" + validParent + "-ff", 0xff},
		{"flags-packed", "00-" + validTrace + "-" + validParent + "-09", 0x09},
		{"all-f-hex", "00-" + strings.Repeat("f", 32) + "-" + strings.Repeat("f", 16) + "-ab", 0xab},
		{"all-a-hex", "00-" + strings.Repeat("a", 32) + "-" + strings.Repeat("a", 16) + "-10", 0x10},
		{"single-bit-ids", "00-" + strings.Repeat("0", 31) + "1-" + strings.Repeat("0", 15) + "1-01", 0x01},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, err := Parse(tc.head)
			if err != nil {
				t.Fatalf("Parse(%q) err=%v", tc.head, err)
			}
			if ctx.Flags != tc.flags {
				t.Fatalf("flags=%02x want %02x", ctx.Flags, tc.flags)
			}
			if !ctx.IsValid() {
				t.Fatalf("IsValid()=false for valid context")
			}
			if got := ctx.String(); got != tc.head {
				t.Fatalf("String()=%q want %q", got, tc.head)
			}
			if got := ctx.TraceIDString(); got != tc.head[3:35] {
				t.Fatalf("TraceIDString()=%q", got)
			}
			if got := ctx.ParentIDString(); got != tc.head[36:52] {
				t.Fatalf("ParentIDString()=%q", got)
			}
			// Round trip.
			again, err := Parse(ctx.String())
			if err != nil || again != ctx {
				t.Fatalf("round trip=%+v err=%v", again, err)
			}
		})
	}
}

func TestParseErrors(t *testing.T) {
	valid := "00-" + validTrace + "-" + validParent + "-01"
	cases := []struct {
		name     string
		header   string
		wantBase error
		wantSpec error
	}{
		{"empty", "", ErrInvalidTraceparent, ErrInvalidFormat},
		{"whitespace-only", "   ", ErrInvalidTraceparent, ErrInvalidFormat},
		{"leading-space", " " + valid, ErrInvalidTraceparent, ErrInvalidFormat},
		{"trailing-space", valid + " ", ErrInvalidTraceparent, ErrInvalidFormat},
		{"trailing-newline", valid + "\n", ErrInvalidTraceparent, ErrInvalidFormat},
		{"too-short", "00-" + validTrace + "-" + validParent, ErrInvalidTraceparent, ErrInvalidFormat},
		{"too-long", valid + "-00", ErrInvalidTraceparent, ErrInvalidFormat},
		{"extra-field", "00-" + validTrace + "-" + validParent + "-01-extrapadding", ErrInvalidTraceparent, ErrInvalidFormat},
		{"bad-sep-first", "00_" + validTrace + "-" + validParent + "-01", ErrInvalidTraceparent, ErrInvalidFormat},
		{"bad-sep-second", "00-" + validTrace + "_" + validParent + "-01", ErrInvalidTraceparent, ErrInvalidFormat},
		{"bad-sep-third", "00-" + validTrace + "-" + validParent + "_01", ErrInvalidTraceparent, ErrInvalidFormat},
		{"version-uppercase-hex", "0A-" + validTrace + "-" + validParent + "-01", ErrInvalidTraceparent, ErrInvalidFormat},
		{"version-nonhex-high", "zz-" + validTrace + "-" + validParent + "-01", ErrInvalidTraceparent, ErrInvalidFormat},
		{"version-nonhex-low", "0z-" + validTrace + "-" + validParent + "-01", ErrInvalidTraceparent, ErrInvalidFormat},
		{"version-01", "01-" + validTrace + "-" + validParent + "-01", ErrInvalidTraceparent, ErrUnsupportedVersion},
		{"version-ff", "ff-" + validTrace + "-" + validParent + "-01", ErrInvalidTraceparent, ErrUnsupportedVersion},
		{"version-0f", "0f-" + validTrace + "-" + validParent + "-01", ErrInvalidTraceparent, ErrUnsupportedVersion},
		{"trace-uppercase", "00-" + strings.ToUpper(validTrace) + "-" + validParent + "-01", ErrInvalidTraceparent, ErrInvalidTraceID},
		{"trace-nonhex", "00-" + strings.Repeat("g", 32) + "-" + validParent + "-01", ErrInvalidTraceparent, ErrInvalidTraceID},
		{"trace-bad-low-nibble", "00-" + strings.Repeat("0", 31) + "z-" + validParent + "-01", ErrInvalidTraceparent, ErrInvalidTraceID},
		{"trace-all-zero", "00-" + zeroTrace + "-" + validParent + "-01", ErrInvalidTraceparent, ErrInvalidTraceID},
		{"parent-uppercase", "00-" + validTrace + "-" + strings.ToUpper(validParent) + "-01", ErrInvalidTraceparent, ErrInvalidParentID},
		{"parent-nonhex", "00-" + validTrace + "-" + strings.Repeat("g", 16) + "-01", ErrInvalidTraceparent, ErrInvalidParentID},
		{"parent-bad-low-nibble", "00-" + validTrace + "-" + strings.Repeat("0", 15) + "z-01", ErrInvalidTraceparent, ErrInvalidParentID},
		{"parent-all-zero", "00-" + validTrace + "-" + zeroParent + "-01", ErrInvalidTraceparent, ErrInvalidParentID},
		{"flags-uppercase", "00-" + validTrace + "-" + validParent + "-0A", ErrInvalidTraceparent, ErrInvalidFlags},
		{"flags-nonhex", "00-" + validTrace + "-" + validParent + "-gg", ErrInvalidTraceparent, ErrInvalidFlags},
		{"flags-bad-low-nibble", "00-" + validTrace + "-" + validParent + "-0z", ErrInvalidTraceparent, ErrInvalidFlags},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, err := Parse(tc.header)
			if err == nil {
				t.Fatalf("Parse(%q) expected error, got %+v", tc.header, ctx)
			}
			if ctx != (TraceContext{}) {
				t.Fatalf("Parse(%q) returned non-zero context %+v on error", tc.header, ctx)
			}
			if !errors.Is(err, tc.wantBase) {
				t.Fatalf("err=%v missing base sentinel %v", err, tc.wantBase)
			}
			if !errors.Is(err, tc.wantSpec) {
				t.Fatalf("err=%v missing specific sentinel %v", err, tc.wantSpec)
			}
			if err.Error() == "" {
				t.Fatal("error message must not be empty")
			}
		})
	}
}

func TestZeroValueAndIsValid(t *testing.T) {
	var zero TraceContext
	if zero.IsValid() {
		t.Fatal("zero context must be invalid")
	}
	if got := zero.String(); got != "00-"+zeroTrace+"-"+zeroParent+"-00" {
		t.Fatalf("zero String()=%q", got)
	}
	if got := zero.TraceIDString(); got != zeroTrace {
		t.Fatalf("zero TraceIDString()=%q", got)
	}
	if got := zero.ParentIDString(); got != zeroParent {
		t.Fatalf("zero ParentIDString()=%q", got)
	}

	// Nonzero trace, zero parent.
	ctx := TraceContext{TraceID: [16]byte{0: 1}}
	if ctx.IsValid() {
		t.Fatal("zero parent must be invalid")
	}
	// Zero trace, nonzero parent.
	ctx = TraceContext{ParentID: [8]byte{7: 1}}
	if ctx.IsValid() {
		t.Fatal("zero trace must be invalid")
	}
	// Both nonzero.
	ctx = TraceContext{TraceID: [16]byte{15: 1}, ParentID: [8]byte{0: 1}}
	if !ctx.IsValid() {
		t.Fatal("nonzero ids must be valid")
	}
}

func FuzzParseTraceparent(f *testing.F) {
	seeds := []string{
		"00-" + validTrace + "-" + validParent + "-01",
		"00-" + validTrace + "-" + validParent + "-ff",
		"",
		" " + "00-" + validTrace + "-" + validParent + "-01",
		"01-" + validTrace + "-" + validParent + "-01",
		"00-" + strings.ToUpper(validTrace) + "-" + validParent + "-01",
		"00-" + zeroTrace + "-" + validParent + "-01",
		"00-" + validTrace + "-" + zeroParent + "-01",
		"00-" + validTrace + "-" + validParent + "-zz",
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, header string) {
		ctx, err := Parse(header)
		if err != nil {
			if !errors.Is(err, ErrInvalidTraceparent) {
				t.Fatalf("error %v does not wrap ErrInvalidTraceparent", err)
			}
			return
		}
		if !ctx.IsValid() {
			t.Fatal("parsed context must be valid")
		}
		canonical := ctx.String()
		if len(canonical) != traceparentLen {
			t.Fatalf("String() length=%d want %d", len(canonical), traceparentLen)
		}
		if header != canonical {
			t.Fatalf("accepted non-canonical header %q != %q", header, canonical)
		}
		again, err := Parse(canonical)
		if err != nil {
			t.Fatalf("re-parse %q err=%v", canonical, err)
		}
		if again != ctx {
			t.Fatalf("round trip mismatch: %+v != %+v", again, ctx)
		}
	})
}

type failingReader struct {
	err error
}

func (r failingReader) Read([]byte) (int, error) {
	return 0, r.err
}

func TestNewRandomFlagsAndRoundTrip(t *testing.T) {
	for _, flags := range []byte{0x00, 0x01, 0x09, 0xff} {
		ctx, err := NewRandom(flags)
		if err != nil {
			t.Fatalf("NewRandom(%02x) err=%v", flags, err)
		}
		if !ctx.IsValid() {
			t.Fatalf("NewRandom(%02x) produced invalid context %+v", flags, ctx)
		}
		if ctx.Flags != flags {
			t.Fatalf("NewRandom(%02x) flags=%02x", flags, ctx.Flags)
		}
		if isZero(ctx.TraceID[:]) || isZero(ctx.ParentID[:]) {
			t.Fatalf("NewRandom(%02x) produced zero id: %+v", flags, ctx)
		}
		head := ctx.String()
		if len(head) != traceparentLen {
			t.Fatalf("String() length=%d want %d", len(head), traceparentLen)
		}
		parsed, err := Parse(head)
		if err != nil {
			t.Fatalf("Parse(%q) err=%v", head, err)
		}
		if parsed != ctx {
			t.Fatalf("round trip mismatch: %+v != %+v", parsed, ctx)
		}
	}
}

func TestNewRandomManyIterationsNonZero(t *testing.T) {
	for i := 0; i < 500; i++ {
		ctx, err := NewRandom(byte(i))
		if err != nil {
			t.Fatalf("iteration %d err=%v", i, err)
		}
		if isZero(ctx.TraceID[:]) || isZero(ctx.ParentID[:]) || !ctx.IsValid() {
			t.Fatalf("iteration %d produced zero/invalid context %+v", i, ctx)
		}
		if _, err := Parse(ctx.String()); err != nil {
			t.Fatalf("iteration %d Parse(String()) err=%v", i, err)
		}
	}
}

func TestChildPreservesTraceAndRefreshesParent(t *testing.T) {
	base, err := Parse("00-" + validTrace + "-" + validParent + "-01")
	if err != nil {
		t.Fatal(err)
	}
	for _, flags := range []byte{0x00, 0x01, 0xff} {
		var fresh TraceContext
		refreshed := false
		for attempt := 0; attempt < 16; attempt++ {
			child, err := base.Child(flags)
			if err != nil {
				t.Fatalf("Child(%02x) err=%v", flags, err)
			}
			if child.TraceID != base.TraceID {
				t.Fatalf("Child(%02x) trace=%x want %x", flags, child.TraceID, base.TraceID)
			}
			if child.Flags != flags {
				t.Fatalf("Child(%02x) flags=%02x", flags, child.Flags)
			}
			if isZero(child.ParentID[:]) || !child.IsValid() {
				t.Fatalf("Child(%02x) produced zero/invalid parent %+v", flags, child)
			}
			if child.ParentID != base.ParentID {
				fresh = child
				refreshed = true
				break
			}
		}
		if !refreshed {
			t.Fatalf("Child(%02x) never produced a fresh parent within bounded attempts", flags)
		}
		parsed, err := Parse(fresh.String())
		if err != nil {
			t.Fatalf("Parse(child.String()) err=%v", err)
		}
		if parsed != fresh {
			t.Fatalf("child round trip mismatch: %+v != %+v", parsed, fresh)
		}
	}
}

func TestChildInvalidTraceErrors(t *testing.T) {
	cases := []struct {
		name string
		ctx  TraceContext
	}{
		{"zero-context", TraceContext{}},
		{"zero-trace-nonzero-parent", TraceContext{ParentID: [8]byte{0: 1}, Flags: 0x01}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			child, err := tc.ctx.Child(0x01)
			if err == nil {
				t.Fatalf("Child() expected error, got %+v", child)
			}
			if child != (TraceContext{}) {
				t.Fatalf("Child() returned non-zero context %+v on error", child)
			}
			if !errors.Is(err, ErrInvalidTraceContext) {
				t.Fatalf("err=%v missing ErrInvalidTraceContext", err)
			}
			if !errors.Is(err, ErrInvalidTraceID) {
				t.Fatalf("err=%v missing ErrInvalidTraceID", err)
			}
		})
	}
}

func TestNewFromReaderDeterministicAndZeroRetry(t *testing.T) {
	trace := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	parent := []byte{21, 22, 23, 24, 25, 26, 27, 28}

	// Direct read.
	data := append(append([]byte{}, trace...), parent...)
	ctx, err := newFromReader(bytes.NewReader(data), 0xab)
	if err != nil {
		t.Fatalf("newFromReader err=%v", err)
	}
	var wantTrace [16]byte
	copy(wantTrace[:], trace)
	var wantParent [8]byte
	copy(wantParent[:], parent)
	if ctx.TraceID != wantTrace || ctx.ParentID != wantParent || ctx.Flags != 0xab {
		t.Fatalf("newFromReader=%+v want trace=%x parent=%x flags=ab", ctx, wantTrace, wantParent)
	}

	// First trace candidate is all zero: retry and consume next 16 bytes.
	data = append(make([]byte, 16), trace...)
	data = append(data, parent...)
	ctx, err = newFromReader(bytes.NewReader(data), 0x07)
	if err != nil {
		t.Fatalf("newFromReader zero-trace retry err=%v", err)
	}
	if ctx.TraceID != wantTrace || ctx.ParentID != wantParent || ctx.Flags != 0x07 {
		t.Fatalf("newFromReader zero-trace retry=%+v", ctx)
	}

	// First parent candidate is all zero: retry parent while keeping trace.
	data = append(append([]byte{}, trace...), make([]byte, 8)...)
	data = append(data, parent...)
	ctx, err = newFromReader(bytes.NewReader(data), 0x08)
	if err != nil {
		t.Fatalf("newFromReader zero-parent retry err=%v", err)
	}
	if ctx.TraceID != wantTrace || ctx.ParentID != wantParent || ctx.Flags != 0x08 {
		t.Fatalf("newFromReader zero-parent retry=%+v", ctx)
	}
}

func TestNewFromReaderErrors(t *testing.T) {
	trace := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	parent := []byte{21, 22, 23, 24, 25, 26, 27, 28}

	t.Run("trace-eof", func(t *testing.T) {
		ctx, err := newFromReader(bytes.NewReader(nil), 0x01)
		if ctx != (TraceContext{}) {
			t.Fatalf("expected zero context, got %+v", ctx)
		}
		if !errors.Is(err, ErrEntropy) || !errors.Is(err, io.EOF) {
			t.Fatalf("err=%v want ErrEntropy+io.EOF", err)
		}
	})

	t.Run("trace-short-read", func(t *testing.T) {
		ctx, err := newFromReader(bytes.NewReader(trace[:15]), 0x01)
		if ctx != (TraceContext{}) {
			t.Fatalf("expected zero context, got %+v", ctx)
		}
		if !errors.Is(err, ErrEntropy) || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("err=%v want ErrEntropy+io.ErrUnexpectedEOF", err)
		}
	})

	t.Run("parent-eof", func(t *testing.T) {
		ctx, err := newFromReader(bytes.NewReader(trace), 0x01)
		if ctx != (TraceContext{}) {
			t.Fatalf("expected zero context, got %+v", ctx)
		}
		if !errors.Is(err, ErrEntropy) || !errors.Is(err, io.EOF) {
			t.Fatalf("err=%v want ErrEntropy+io.EOF", err)
		}
	})

	t.Run("parent-short-read", func(t *testing.T) {
		data := append(append([]byte{}, trace...), parent[:7]...)
		ctx, err := newFromReader(bytes.NewReader(data), 0x01)
		if ctx != (TraceContext{}) {
			t.Fatalf("expected zero context, got %+v", ctx)
		}
		if !errors.Is(err, ErrEntropy) || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("err=%v want ErrEntropy+io.ErrUnexpectedEOF", err)
		}
	})

	t.Run("reader-error", func(t *testing.T) {
		boom := errors.New("entropy boom")
		ctx, err := newFromReader(failingReader{err: boom}, 0x01)
		if ctx != (TraceContext{}) {
			t.Fatalf("expected zero context, got %+v", ctx)
		}
		if !errors.Is(err, ErrEntropy) || !errors.Is(err, boom) {
			t.Fatalf("err=%v want ErrEntropy+boom", err)
		}
	})

	t.Run("zero-then-eof", func(t *testing.T) {
		ctx, err := newFromReader(bytes.NewReader(make([]byte, 16)), 0x01)
		if ctx != (TraceContext{}) {
			t.Fatalf("expected zero context, got %+v", ctx)
		}
		if !errors.Is(err, ErrEntropy) || !errors.Is(err, io.EOF) {
			t.Fatalf("err=%v want ErrEntropy+io.EOF", err)
		}
	})
}

func TestChildFromReaderDeterministicAndErrors(t *testing.T) {
	base := TraceContext{
		TraceID:  [16]byte{15: 1},
		ParentID: [8]byte{0: 1},
		Flags:    0x01,
	}
	parentBytes := []byte{9, 8, 7, 6, 5, 4, 3, 2}
	child, err := base.childFromReader(bytes.NewReader(parentBytes), 0x00)
	if err != nil {
		t.Fatalf("childFromReader err=%v", err)
	}
	var wantParent [8]byte
	copy(wantParent[:], parentBytes)
	if child.TraceID != base.TraceID || child.ParentID != wantParent || child.Flags != 0x00 {
		t.Fatalf("childFromReader=%+v want trace=%x parent=%x flags=00", child, base.TraceID, wantParent)
	}

	// Zero parent candidate retries and consumes next 8 bytes.
	data := append(make([]byte, 8), parentBytes...)
	child, err = base.childFromReader(bytes.NewReader(data), 0x02)
	if err != nil {
		t.Fatalf("childFromReader zero-retry err=%v", err)
	}
	if child.TraceID != base.TraceID || child.ParentID != wantParent || child.Flags != 0x02 {
		t.Fatalf("childFromReader zero-retry=%+v", child)
	}

	// Entropy failure on parent read.
	boom := errors.New("child entropy boom")
	badCtx, err := base.childFromReader(failingReader{err: boom}, 0x02)
	if badCtx != (TraceContext{}) {
		t.Fatalf("expected zero context, got %+v", badCtx)
	}
	if !errors.Is(err, ErrEntropy) || !errors.Is(err, boom) {
		t.Fatalf("err=%v want ErrEntropy+boom", err)
	}

	// Zero trace rejected before touching the reader.
	reader := failingReader{err: errors.New("must not be read")}
	badCtx, err = (TraceContext{}).childFromReader(reader, 0x02)
	if badCtx != (TraceContext{}) {
		t.Fatalf("expected zero context, got %+v", badCtx)
	}
	if !errors.Is(err, ErrInvalidTraceContext) || !errors.Is(err, ErrInvalidTraceID) {
		t.Fatalf("err=%v want ErrInvalidTraceContext+ErrInvalidTraceID", err)
	}
}

func TestConcurrentGeneration(t *testing.T) {
	base := TraceContext{
		TraceID:  [16]byte{15: 1},
		ParentID: [8]byte{0: 1},
		Flags:    0x01,
	}
	const goroutines = 8
	const iterations = 25
	errCh := make(chan error, goroutines*iterations*2)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			flags := byte(worker)
			for i := 0; i < iterations; i++ {
				ctx, err := NewRandom(flags)
				if err != nil {
					errCh <- err
					continue
				}
				if !ctx.IsValid() || ctx.Flags != flags || isZero(ctx.TraceID[:]) || isZero(ctx.ParentID[:]) {
					errCh <- fmt.Errorf("worker %d invalid NewRandom context %+v", worker, ctx)
					continue
				}
				if _, err := Parse(ctx.String()); err != nil {
					errCh <- fmt.Errorf("worker %d Parse err: %w", worker, err)
					continue
				}
				child, err := base.Child(flags)
				if err != nil {
					errCh <- err
					continue
				}
				if !child.IsValid() || child.Flags != flags || child.TraceID != base.TraceID || isZero(child.ParentID[:]) {
					errCh <- fmt.Errorf("worker %d invalid Child context %+v", worker, child)
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}
