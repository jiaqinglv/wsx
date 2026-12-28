package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"
	"testing"
)

func TestCodecV1Metadata(t *testing.T) {
	codec := NewCodecV1()
	if _, ok := codec.(CodecV1); !ok {
		t.Fatalf("NewCodecV1 type = %T, want CodecV1", codec)
	}
	if got := codec.FrameHeaderSize(); got != FrameHeaderSize {
		t.Fatalf("FrameHeaderSize = %d, want %d", got, FrameHeaderSize)
	}
	if FrameHeaderSize != 4 {
		t.Fatalf("FrameHeaderSize = %d, want 4", FrameHeaderSize)
	}
	if got := codec.Version(); got != CodecVersionV1 {
		t.Fatalf("Version = %v, want %v", got, CodecVersionV1)
	}
	if CodecVersionV1 != CurrentCodecVersion {
		t.Fatalf("CodecVersionV1 = %v, CurrentCodecVersion = %v", CodecVersionV1, CurrentCodecVersion)
	}
	if got := codec.Version().String(); got != "v1" {
		t.Fatalf("CodecVersionV1.String = %q, want %q", got, "v1")
	}
	if got := CodecVersion(9).String(); got != "unknown(9)" {
		t.Fatalf("unknown version String = %q", got)
	}
	if got := (CodecV1{}).String(); got != "codec-v1" {
		t.Fatalf("CodecV1.String = %q", got)
	}
}

func TestCodecV1EncodeGoldenMatchesEncodeFrame(t *testing.T) {
	codec := NewCodecV1()
	cases := []struct {
		name string
		typ  ClientMessageType
		data []byte
		want []byte
	}{
		{"auth", AUTH, []byte("abc"), []byte{0, 0, 0, 1, 'a', 'b', 'c'}},
		{"heartbeat_nil", HEARTBEAT, nil, []byte{0, 0, 0, 2}},
		{"heartbeat_empty", HEARTBEAT, []byte{}, []byte{0, 0, 0, 2}},
		{"sys", SYS_MESSAGE, []byte("hi"), []byte{0, 0, 0, 6, 'h', 'i'}},
		{"custom_big_endian", ClientMessageType(0x01020304), []byte{0xff}, []byte{1, 2, 3, 4, 0xff}},
	}
	for _, tc := range cases {
		got, err := codec.EncodeFrame(tc.typ, tc.data)
		if err != nil {
			t.Fatalf("%s: EncodeFrame err=%v", tc.name, err)
		}
		if !bytes.Equal(got, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.name, got, tc.want)
		}
		if legacy := EncodeFrame(tc.typ, tc.data); !bytes.Equal(got, legacy) {
			t.Fatalf("%s: codec %v != EncodeFrame %v", tc.name, got, legacy)
		}
	}
}

func TestCodecV1EncodeValidation(t *testing.T) {
	codec := NewCodecV1()
	if _, err := codec.EncodeFrame(0, []byte("x")); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("type 0 err=%v", err)
	}
	if _, err := codec.EncodeFrame(0, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("type 0 nil payload err=%v", err)
	}

	maxPayload := make([]byte, MaxFrameSize-FrameHeaderSize)
	frame, err := codec.EncodeFrame(SYS_MESSAGE, maxPayload)
	if err != nil {
		t.Fatalf("max size err=%v", err)
	}
	if len(frame) != MaxFrameSize {
		t.Fatalf("max frame len=%d, want %d", len(frame), MaxFrameSize)
	}

	oversize := make([]byte, MaxFrameSize-FrameHeaderSize+1)
	if _, err := codec.EncodeFrame(SYS_MESSAGE, oversize); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("oversize err=%v", err)
	}
}

func TestCodecV1EncodePayloadIndependence(t *testing.T) {
	codec := NewCodecV1()
	payload := []byte("abc")
	frame, err := codec.EncodeFrame(AUTH, payload)
	if err != nil {
		t.Fatal(err)
	}
	payload[0] = 'z'
	if string(frame[FrameHeaderSize:]) != "abc" {
		t.Fatal("mutating payload affected encoded frame")
	}
	frame[FrameHeaderSize] = 'q'
	if string(payload) != "zbc" {
		t.Fatal("mutating encoded frame affected payload")
	}
}

func TestCodecV1DecodeRoundTripAndIndependence(t *testing.T) {
	codec := NewCodecV1()
	cases := []struct {
		name    string
		typ     ClientMessageType
		payload []byte
	}{
		{"auth", AUTH, []byte("abc")},
		{"heartbeat_nil", HEARTBEAT, nil},
		{"sys", SYS_MESSAGE, []byte("hello")},
		{"custom", ClientMessageType(0x01020304), []byte{0, 1, 2, 3}},
	}
	for _, tc := range cases {
		frame, err := codec.EncodeFrame(tc.typ, tc.payload)
		if err != nil {
			t.Fatalf("%s: encode err=%v", tc.name, err)
		}
		gotType, gotPayload, err := codec.DecodeFrame(frame)
		if err != nil {
			t.Fatalf("%s: decode err=%v", tc.name, err)
		}
		if gotType != tc.typ {
			t.Fatalf("%s: type=%d, want %d", tc.name, gotType, tc.typ)
		}
		if !bytes.Equal(gotPayload, tc.payload) {
			t.Fatalf("%s: payload=%v, want %v", tc.name, gotPayload, tc.payload)
		}
		if gotPayload == nil {
			t.Fatalf("%s: payload is nil, want non-nil", tc.name)
		}
		if len(gotPayload) > 0 {
			// Decoded payload must not alias the input frame in either direction.
			frameBefore := append([]byte(nil), frame...)
			gotPayload[0] ^= 0xff
			if !bytes.Equal(frame, frameBefore) {
				t.Fatalf("%s: mutating decoded payload affected frame", tc.name)
			}
			payloadAfter := append([]byte(nil), gotPayload...)
			frame[FrameHeaderSize] ^= 0xff
			if !bytes.Equal(gotPayload, payloadAfter) {
				t.Fatalf("%s: mutating frame affected decoded payload", tc.name)
			}
		}
	}

	emptyFrame, err := codec.EncodeFrame(PING, nil)
	if err != nil {
		t.Fatal(err)
	}
	typ, payload, err := codec.DecodeFrame(emptyFrame)
	if err != nil || typ != PING || payload == nil || len(payload) != 0 {
		t.Fatalf("empty decode typ=%d payload=%#v err=%v", typ, payload, err)
	}
}

func TestCodecV1DecodeValidation(t *testing.T) {
	codec := NewCodecV1()
	for _, frame := range [][]byte{nil, {}, {1}, {1, 2, 3}} {
		if _, _, err := codec.DecodeFrame(frame); !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("short frame %v err=%v", frame, err)
		}
	}

	zeroType := make([]byte, FrameHeaderSize+2)
	if _, _, err := codec.DecodeFrame(zeroType); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("type 0 err=%v", err)
	}

	oversize := make([]byte, MaxFrameSize+1)
	binary.BigEndian.PutUint32(oversize[:FrameHeaderSize], uint32(SYS_MESSAGE))
	if _, _, err := codec.DecodeFrame(oversize); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("oversize err=%v", err)
	}

	// Oversize frame with type 0 follows documented priority: type 0 wins.
	binary.BigEndian.PutUint32(oversize[:FrameHeaderSize], 0)
	if _, _, err := codec.DecodeFrame(oversize); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("oversize type 0 err=%v", err)
	}
}

func TestCodecV1Concurrent(t *testing.T) {
	codec := NewCodecV1()
	const workers = 8
	const iterations = 100
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			payload := []byte{byte(id), 1, 2, 3}
			for j := 0; j < iterations; j++ {
				frame, err := codec.EncodeFrame(AUTH, payload)
				if err != nil {
					errCh <- err
					return
				}
				typ, got, err := codec.DecodeFrame(frame)
				if err != nil {
					errCh <- err
					return
				}
				if typ != AUTH || !bytes.Equal(got, payload) {
					errCh <- errors.New("concurrent codec mismatch")
					return
				}
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

var (
	benchFrame   []byte
	benchPayload []byte
	benchType    ClientMessageType
)

func BenchmarkCodecV1Encode(b *testing.B) {
	codec := NewCodecV1()
	payload := make([]byte, 256)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		frame, err := codec.EncodeFrame(SYS_MESSAGE, payload)
		if err != nil {
			b.Fatal(err)
		}
		benchFrame = frame
	}
}

func BenchmarkCodecV1Decode(b *testing.B) {
	codec := NewCodecV1()
	frame, err := codec.EncodeFrame(SYS_MESSAGE, make([]byte, 256))
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		typ, payload, err := codec.DecodeFrame(frame)
		if err != nil {
			b.Fatal(err)
		}
		benchType = typ
		benchPayload = payload
	}
}
