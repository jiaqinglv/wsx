package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"
	"testing"
)

func TestDetectCodecV1Compatibility(t *testing.T) {
	customType := ClientMessageType(0x01020304)
	frames := []struct {
		name  string
		frame []byte
	}{
		{"golden_auth", EncodeFrame(AUTH, []byte("abc"))},
		{"golden_legacy7", EncodeFrame(LegacySYSMessage, []byte("old"))},
		{"golden_custom", EncodeFrame(customType, []byte("custom"))},
		{"empty_payload", EncodeFrame(HEARTBEAT, nil)},
		{"lowercase_ws_prefix", EncodeFrame(ClientMessageType(0x77730100), []byte("x"))},
	}
	for _, tc := range frames {
		t.Run(tc.name, func(t *testing.T) {
			codec, err := DetectCodec(tc.frame)
			if err != nil {
				t.Fatalf("DetectCodec err = %v", err)
			}
			if codec == nil || codec.Version() != CodecVersionV1 || codec.FrameHeaderSize() != FrameHeaderSize {
				t.Fatalf("DetectCodec = %v", codec)
			}
			// 合法 v1 帧用识别出的 codec 解码，保持黄金帧语义。
			if len(tc.frame) >= FrameHeaderSize && binary.BigEndian.Uint32(tc.frame[:FrameHeaderSize]) != 0 {
				typ, payload, err := codec.DecodeFrame(tc.frame)
				if err != nil || typ != ClientMessageType(binary.BigEndian.Uint32(tc.frame[:FrameHeaderSize])) ||
					!bytes.Equal(payload, tc.frame[FrameHeaderSize:]) {
					t.Fatalf("decode after detect = (%d, %v, %v)", typ, payload, err)
				}
			}
		})
	}
}

func TestDetectCodecV2Frames(t *testing.T) {
	v2 := CodecV2{}
	cases := []struct {
		name    string
		typ     ClientMessageType
		payload []byte
	}{
		{"auth", AUTH, []byte("abc")},
		{"ping_empty", PING, nil},
		{"custom", ClientMessageType(0x01020304), []byte{0xff, 0x00}},
		{"legacy7", LegacySYSMessage, []byte("old")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			frame, err := v2.EncodeFrame(tc.typ, tc.payload)
			if err != nil {
				t.Fatal(err)
			}
			codec, err := DetectCodec(frame)
			if err != nil {
				t.Fatalf("DetectCodec err = %v", err)
			}
			if codec == nil || codec.Version() != CodecVersionV2 || codec.FrameHeaderSize() != FrameHeaderV2Size {
				t.Fatalf("DetectCodec = %v", codec)
			}
			typ, payload, err := codec.DecodeFrame(frame)
			if err != nil || typ != tc.typ || !bytes.Equal(payload, tc.payload) || payload == nil {
				t.Fatalf("decode after detect = (%d, %v, %v)", typ, payload, err)
			}
		})
	}
}

func TestDetectCodecErrors(t *testing.T) {
	cases := []struct {
		name  string
		frame []byte
		want  error
	}{
		{"nil", nil, ErrInvalidMessage},
		{"empty", []byte{}, ErrInvalidMessage},
		{"one_byte_W", []byte{'W'}, ErrInvalidMessage},
		{"one_byte", []byte{1}, ErrInvalidMessage},
		{"short_two", []byte{1, 2}, ErrInvalidMessage},
		{"short_three", []byte{1, 2, 3}, ErrInvalidMessage},
		{"v1_zero_type", []byte{0, 0, 0, 0}, ErrInvalidMessage},
		{"ws_only_truncated", []byte{'W', 'S'}, ErrInvalidMessage},
		{"ws_truncated_v2_header", []byte{'W', 'S', 2, 0, 0, 0, 0}, ErrInvalidMessage},
		{"ws_truncated_unknown_version", []byte{'W', 'S', 3}, ErrInvalidMessage},
		{"ws_version_0", []byte{'W', 'S', 0, 0, 0, 0, 0, 1, 'a'}, ErrUnsupportedVersion},
		{"ws_version_1", []byte{'W', 'S', 1, 0, 0, 0, 0, 1, 'a'}, ErrUnsupportedVersion},
		{"ws_version_3", []byte{'W', 'S', 3, 1, 0, 0, 0, 0, 'a'}, ErrUnsupportedVersion},
		{"ws_version_255", []byte{'W', 'S', 255, 0, 0, 0, 0, 1}, ErrUnsupportedVersion},
		{"ws_bad_flags", []byte{'W', 'S', 2, 1, 0, 0, 0, 1, 'a'}, ErrInvalidMessage},
		{"ws_bad_flags_high_bit", []byte{'W', 'S', 2, 0x80, 0, 0, 0, 1, 'a'}, ErrInvalidMessage},
		{"ws_zero_type", []byte{'W', 'S', 2, 0, 0, 0, 0, 0, 'a'}, ErrInvalidMessage},
		{"v1_custom_ws_prefix_downgrade", EncodeFrame(ClientMessageType(0x57530100), []byte("xxxx")), ErrUnsupportedVersion},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			codec, err := DetectCodec(tc.frame)
			if !errors.Is(err, tc.want) || codec != nil {
				t.Fatalf("DetectCodec = (%v, %v), want (nil, %v)", codec, err, tc.want)
			}
		})
	}

	oversize := make([]byte, MaxFrameSize+1)
	oversize[0], oversize[1], oversize[2], oversize[3] = v2Magic0, v2Magic1, v2Version, v2FlagMask
	binary.BigEndian.PutUint32(oversize[4:FrameHeaderV2Size], uint32(SYS_MESSAGE))
	if codec, err := DetectCodec(oversize); !errors.Is(err, ErrMessageTooLarge) || codec != nil {
		t.Fatalf("oversize DetectCodec = (%v, %v), want ErrMessageTooLarge", codec, err)
	}
	oversizeV1 := make([]byte, MaxFrameSize+1)
	binary.BigEndian.PutUint32(oversizeV1[:FrameHeaderSize], uint32(SYS_MESSAGE))
	if codec, err := DetectCodec(oversizeV1); !errors.Is(err, ErrMessageTooLarge) || codec != nil {
		t.Fatalf("oversize v1 DetectCodec = (%v, %v), want ErrMessageTooLarge", codec, err)
	}
}

func TestDetectCodecStatelessConcurrentAndNoAlloc(t *testing.T) {
	v1Frame := EncodeFrame(AUTH, []byte("v1"))
	v2Frame, err := (CodecV2{}).EncodeFrame(AUTH, []byte("v2"))
	if err != nil {
		t.Fatal(err)
	}

	if allocs := testing.AllocsPerRun(100, func() {
		if c, err := DetectCodec(v1Frame); err != nil || c.Version() != CodecVersionV1 {
			panic("v1 detect failed")
		}
		if c, err := DetectCodec(v2Frame); err != nil || c.Version() != CodecVersionV2 {
			panic("v2 detect failed")
		}
	}); allocs != 0 {
		t.Fatalf("DetectCodec success path allocs = %v, want 0", allocs)
	}

	const workers = 16
	const iterations = 200
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				if id%2 == 0 {
					c, err := DetectCodec(v1Frame)
					if err != nil || c.Version() != CodecVersionV1 {
						errs <- err
						return
					}
				} else {
					c, err := DetectCodec(v2Frame)
					if err != nil || c.Version() != CodecVersionV2 {
						errs <- err
						return
					}
				}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent DetectCodec err = %v", err)
	}
}
