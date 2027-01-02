package protocol

import (
	"bytes"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jiaqinglv/wsx/internal/framepool"
)

func testViewCodecCases(t *testing.T) {
	t.Helper()
	codecs := []struct {
		name   string
		codec  Codec
		header int
	}{
		{"v1", CodecV1{}, FrameHeaderSize},
		{"v2", CodecV2{}, FrameHeaderV2Size},
	}
	for _, cc := range codecs {
		for _, payload := range [][]byte{nil, {}, []byte("view-payload")} {
			frame, err := cc.codec.EncodeFrame(AUTH, payload)
			if err != nil {
				t.Fatalf("%s encode: %v", cc.name, err)
			}
			orig := append([]byte(nil), frame...)
			wantType, wantPayload, wantErr := cc.codec.DecodeFrame(frame)
			gotType, view, gotErr := cc.codec.(interface {
				DecodeFrameView([]byte) (ClientMessageType, []byte, error)
			}).DecodeFrameView(frame)
			if !errors.Is(gotErr, wantErr) || gotType != wantType || !bytes.Equal(view, wantPayload) {
				t.Fatalf("%s view mismatch: type=%d view=%q err=%v", cc.name, gotType, view, gotErr)
			}
			if view == nil {
				t.Fatalf("%s empty/nil payload view must be non-nil", cc.name)
			}
			if len(view) != len(payload) || len(view) > cap(view) {
				t.Fatalf("%s view len/cap = %d/%d", cc.name, len(view), cap(view))
			}
			if cap(view) != len(view) {
				t.Fatalf("%s view cap = %d, want %d", cc.name, cap(view), len(view))
			}
			if len(view) > 0 {
				if &view[0] != &frame[cc.header] {
					t.Fatalf("%s view does not alias frame payload", cc.name)
				}
				// Documented view aliases input; mutating the frame is observed.
				frame[cc.header] ^= 0xff
				if view[0] != frame[cc.header] {
					t.Fatalf("%s view did not reflect frame mutation", cc.name)
				}
				frame[cc.header] ^= 0xff
				// Append on the full-slice view must not write into frame tail.
				appended := append(view, 0xAA)
				if &appended[0] == &frame[0] && !bytes.Equal(frame, orig) {
					t.Fatalf("%s append through view modified frame", cc.name)
				}
				if !bytes.Equal(frame, orig) {
					t.Fatalf("%s frame mutated unexpectedly", cc.name)
				}
			}
		}
	}

	// Error parity across all validation failures.
	badFrames := [][]byte{
		nil,
		{1, 2, 3},
		make([]byte, FrameHeaderV2Size),
	}
	oversize := make([]byte, MaxFrameSize+1)
	oversize[0], oversize[1] = 'W', 'S'
	oversize[2] = 2
	oversize[4], oversize[7] = 0, 1
	badFrames = append(badFrames, oversize)
	badV1 := make([]byte, FrameHeaderSize+1)
	badV1[3] = 1
	badV2ShortMagic := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9}
	badV2ShortMagic[0], badV2ShortMagic[1] = 'W', 'S'
	badV2ShortMagic[2] = 2
	badV2ShortMagic[4], badV2ShortMagic[7] = 0, 1
	// flags/timestamp variants are already covered by codec tests; include malformed headers.
	badFrames = append(badFrames, badV1, badV2ShortMagic)
	for _, frame := range badFrames {
		for _, cc := range []struct {
			name  string
			codec Codec
		}{{"v1", CodecV1{}}, {"v2", CodecV2{}}} {
			_, _, wantErr := cc.codec.DecodeFrame(frame)
			gotType, view, gotErr := cc.codec.(interface {
				DecodeFrameView([]byte) (ClientMessageType, []byte, error)
			}).DecodeFrameView(frame)
			if wantErr == nil {
				continue
			}
			if gotType != 0 || view != nil || gotErr == nil || gotErr.Error() != wantErr.Error() {
				t.Fatalf("%s bad frame err mismatch: got=(%d,%v,%v) want=%v", cc.name, gotType, view, gotErr, wantErr)
			}
		}
	}
}

func TestPF09DecodeFrameViewSemantics(t *testing.T) {
	testViewCodecCases(t)

	// Legacy view mapping and error parity.
	legacyFrame := EncodeFrame(LegacySYSMessage, []byte("legacy"))
	for _, opts := range []LegacyDecodeOptions{{}, {MapLegacyType7ToSYS: true}} {
		wantType, wantPayload, wantErr := DecodeLegacyFrame(legacyFrame, opts)
		gotType, view, gotErr := DecodeLegacyFrameView(legacyFrame, opts)
		if !errors.Is(gotErr, wantErr) || gotType != wantType || !bytes.Equal(view, wantPayload) {
			t.Fatalf("legacy view opts=%+v got=(%d,%q,%v) want=(%d,%q,%v)", opts, gotType, view, gotErr, wantType, wantPayload, wantErr)
		}
	}
	if _, _, err := DecodeLegacyFrameView([]byte{1}, LegacyDecodeOptions{}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("legacy view short frame err=%v", err)
	}
}

func TestPF09PooledEncodeDecodeRoundTrip(t *testing.T) {
	pool, err := framepool.New(framepool.Config{
		MaxBuffers:     4,
		MaxBufferBytes: 64,
		MaxTotalBytes:  256,
		ClearOnPut:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, cc := range []struct {
		name  string
		codec Codec
	}{{"v1", CodecV1{}}, {"v2", CodecV2{}}} {
		for _, payload := range [][]byte{nil, {}, []byte("pooled-payload")} {
			pb, err := EncodeFramePooled(pool, cc.codec, AUTH, payload)
			if err != nil {
				t.Fatalf("%s pooled encode: %v", cc.name, err)
			}
			want, err := cc.codec.EncodeFrame(AUTH, payload)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(pb.Bytes(), want) {
				t.Fatalf("%s pooled encode mismatch: %q != %q", cc.name, pb.Bytes(), want)
			}
			// Pooled encode frame owns independent bytes: mutating payload has no effect.
			released := pb.Release()
			if !released {
				t.Fatalf("%s expected pooled buffer Put accepted", cc.name)
			}
			if pb.Bytes() != nil {
				t.Fatalf("%s Bytes after Release = %v, want nil", cc.name, pb.Bytes())
			}
			if pb.Release() {
				t.Fatalf("%s duplicate Release returned true", cc.name)
			}

			typ, db, err := DecodeFramePooled(pool, cc.codec, want)
			if err != nil {
				t.Fatalf("%s pooled decode: %v", cc.name, err)
			}
			got := db.Bytes()
			if typ != AUTH || !bytes.Equal(got, payload) || got == nil {
				t.Fatalf("%s pooled decode typ=%d payload=%q nil=%v", cc.name, typ, got, got == nil)
			}
			// Decoded payload must be independent from the input frame.
			if len(want) > 0 {
				orig := want[len(want)-1]
				want[len(want)-1] = orig ^ 0xff
				if len(got) > 0 && got[len(got)-1] == orig^0xff {
					t.Fatalf("%s pooled decode payload aliases frame", cc.name)
				}
				want[len(want)-1] = orig
			}
			if len(payload) == 0 {
				if db.Release() {
					t.Fatalf("%s empty payload should not be pooled", cc.name)
				}
			} else if !db.Release() {
				t.Fatalf("%s pooled decode Release rejected", cc.name)
			}
			if db.Bytes() != nil || db.Release() {
				t.Fatalf("%s pooled decode lifecycle broken", cc.name)
			}
		}
	}
}

func TestPF09PooledFallbackAndErrors(t *testing.T) {
	// Nil pool and disabled zero-value pool fall back to fresh allocations.
	var disabled framepool.Pool
	for _, pool := range []BufferPool{nil, &disabled} {
		pb, err := EncodeFramePooled(pool, CodecV1{}, AUTH, []byte("fallback"))
		if err != nil {
			t.Fatalf("fallback encode: %v", err)
		}
		if !bytes.Equal(pb.Bytes(), EncodeFrame(AUTH, []byte("fallback"))) {
			t.Fatalf("fallback frame mismatch: %q", pb.Bytes())
		}
		if pb.Release() {
			t.Fatal("fallback buffer Release returned true")
		}
		typ, db, err := DecodeFramePooled(pool, CodecV1{}, EncodeFrame(AUTH, []byte("fallback")))
		if err != nil || typ != AUTH || string(db.Bytes()) != "fallback" {
			t.Fatalf("fallback decode typ=%d buf=%q err=%v", typ, db.Bytes(), err)
		}
		if db.Release() {
			t.Fatal("fallback decode Release returned true")
		}
	}

	// Pool too small for the frame falls back to allocation.
	small, err := framepool.New(framepool.Config{MaxBuffers: 1, MaxBufferBytes: 4, MaxTotalBytes: 4})
	if err != nil {
		t.Fatal(err)
	}
	pb, err := EncodeFramePooled(small, CodecV1{}, AUTH, []byte("too-big"))
	if err != nil {
		t.Fatalf("oversize pool fallback: %v", err)
	}
	if pb.Release() {
		t.Fatal("oversize fallback Release returned true")
	}

	// A pool that rejects Put makes Release return false after the buffer is released.
	full, err := framepool.New(framepool.Config{MaxBuffers: 1, MaxBufferBytes: 16, MaxTotalBytes: 32})
	if err != nil {
		t.Fatal(err)
	}
	first, err := EncodeFramePooled(full, CodecV1{}, AUTH, []byte("aaaa"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := EncodeFramePooled(full, CodecV1{}, AUTH, []byte("bbbb"))
	if err != nil {
		t.Fatal(err)
	}
	if !first.Release() {
		t.Fatal("first pooled Release rejected")
	}
	if second.Release() {
		t.Fatal("second pooled Release should be rejected by MaxBuffers")
	}
	if second.Bytes() != nil {
		t.Fatal("rejected buffer Bytes after Release should be nil")
	}

	// Nil lease methods are safe.
	var nilBuf *PooledBuffer
	if nilBuf.Bytes() != nil || nilBuf.Release() {
		t.Fatal("nil PooledBuffer methods should be safe")
	}

	// Validation errors match EncodeFrame.
	if _, err := EncodeFramePooled(nil, CodecV1{}, 0, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v1 type 0 err=%v", err)
	}
	if _, err := EncodeFramePooled(nil, CodecV2{}, 0, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v2 type 0 err=%v", err)
	}
	if _, err := EncodeFramePooled(nil, CodecV1{}, AUTH, make([]byte, MaxFrameSize-FrameHeaderSize+1)); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("v1 oversize err=%v", err)
	}
	if _, err := EncodeFramePooled(nil, CodecV2{}, AUTH, make([]byte, MaxFrameSize-FrameHeaderV2Size+1)); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("v2 oversize err=%v", err)
	}
	if _, db, err := DecodeFramePooled(nil, CodecV1{}, []byte{1}); !errors.Is(err, ErrInvalidMessage) || db != nil {
		t.Fatalf("v1 decode err=%v buf=%v", err, db)
	}
	if _, db, err := DecodeFramePooled(nil, CodecV2{}, []byte{1}); !errors.Is(err, ErrInvalidMessage) || db != nil {
		t.Fatalf("v2 decode err=%v buf=%v", err, db)
	}

	// Custom codec fallback paths (both success and error).
	custom, err := EncodeFramePooled(nil, coverageCodec{}, AUTH, []byte("x"))
	if err != nil || string(custom.Bytes()) != "custom" {
		t.Fatalf("custom pooled encode = %q, %v", custom.Bytes(), err)
	}
	if custom.Release() {
		t.Fatal("custom fallback Release should be false")
	}
	typ, cdb, err := DecodeFramePooled(nil, coverageCodec{}, []byte("any"))
	if err != nil || typ != 0 || cdb.Bytes() != nil || cdb.Release() {
		t.Fatalf("custom pooled decode typ=%d buf=%v err=%v", typ, cdb.Bytes(), err)
	}
	failEncode := failingPoolCodec{encodeErr: errors.New("encode boom")}
	if _, err := EncodeFramePooled(nil, failEncode, AUTH, nil); err == nil || err.Error() != "encode boom" {
		t.Fatalf("custom encode error = %v", err)
	}
	failDecode := failingPoolCodec{decodeErr: errors.New("decode boom")}
	if _, db, err := DecodeFramePooled(nil, failDecode, nil); err == nil || err.Error() != "decode boom" || db != nil {
		t.Fatalf("custom decode error = %v, buf=%v", err, db)
	}
}

type failingPoolCodec struct {
	encodeErr error
	decodeErr error
}

func (f failingPoolCodec) EncodeFrame(ClientMessageType, []byte) ([]byte, error) {
	return nil, f.encodeErr
}
func (f failingPoolCodec) DecodeFrame([]byte) (ClientMessageType, []byte, error) {
	return 0, nil, f.decodeErr
}
func (failingPoolCodec) FrameHeaderSize() int  { return 0 }
func (failingPoolCodec) Version() CodecVersion { return 0 }

func TestPF09PooledConcurrentReleaseAndStaleLease(t *testing.T) {
	pool, err := framepool.New(framepool.Config{
		MaxBuffers:     16,
		MaxBufferBytes: 64,
		MaxTotalBytes:  1024,
		ClearOnPut:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	pb, err := EncodeFramePooled(pool, CodecV1{}, AUTH, []byte("computed"))
	if err != nil {
		t.Fatal(err)
	}
	const workers = 12
	start := make(chan struct{})
	var wg sync.WaitGroup
	var wins atomic.Int32
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if pb.Release() {
				wins.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("concurrent Release winners = %d, want 1", wins.Load())
	}
	st := pool.Stats()
	if st.Put != 1 || st.Release != 1 {
		t.Fatalf("stats after concurrent Release = %+v", st)
	}

	// Reacquire may reuse the same backing array; a stale lease Release must not
	// return the new owner's buffer or touch pool state again.
	again, err := EncodeFramePooled(pool, CodecV1{}, AUTH, []byte("again!"))
	if err != nil {
		t.Fatal(err)
	}
	if pb.Release() {
		t.Fatal("stale lease Release returned true")
	}
	if st2 := pool.Stats(); st2.Put != st.Put || st2.Release != st.Release {
		t.Fatalf("stale lease mutated pool stats: %+v", st2)
	}
	if string(again.Bytes()[FrameHeaderSize:]) != "again!" {
		t.Fatalf("new owner buffer corrupted: %q", again.Bytes())
	}
	if !again.Release() {
		t.Fatal("new owner Release rejected")
	}

	// Concurrent encode/decode using the same pool and independent leases.
	var workerWG sync.WaitGroup
	errCh := make(chan error, 8)
	for i := 0; i < 8; i++ {
		workerWG.Add(1)
		go func(id int) {
			defer workerWG.Done()
			payload := []byte{byte(id), 1, 2, 3}
			for j := 0; j < 50; j++ {
				lease, err := EncodeFramePooled(pool, CodecV2{}, SYS_MESSAGE, payload)
				if err != nil {
					errCh <- err
					return
				}
				frame := append([]byte(nil), lease.Bytes()...)
				if !lease.Release() {
					errCh <- errors.New("pooled encode Release rejected")
					return
				}
				typ, db, err := DecodeFramePooled(pool, CodecV2{}, frame)
				if err != nil {
					errCh <- err
					return
				}
				if typ != SYS_MESSAGE || !bytes.Equal(db.Bytes(), payload) {
					errCh <- errors.New("pooled roundtrip mismatch")
					return
				}
				if !db.Release() {
					errCh <- errors.New("pooled decode Release rejected")
					return
				}
			}
		}(i)
	}
	workerWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
