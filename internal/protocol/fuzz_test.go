package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

func fuzzFrameErrorSentinel(err error) error {
	switch {
	case errors.Is(err, ErrInvalidMessage):
		return ErrInvalidMessage
	case errors.Is(err, ErrMessageTooLarge):
		return ErrMessageTooLarge
	case errors.Is(err, ErrUnsupportedVersion):
		return ErrUnsupportedVersion
	default:
		return nil
	}
}

// fuzzCheckFrameDecodeInvariants 校验任意输入（畸形/截断/降级帧）在 v1/v2/Legacy
// 解码下的错误哨兵、规范帧往返、payload 独立性以及 Legacy 映射语义。
func fuzzCheckFrameDecodeInvariants(t *testing.T, data []byte) {
	t.Helper()
	frameBefore := append([]byte(nil), data...)
	v1 := CodecV1{}
	v2 := CodecV2{}

	t1, p1, err1 := v1.DecodeFrame(data)
	if len(data) < FrameHeaderSize && !errors.Is(err1, ErrInvalidMessage) {
		t.Fatalf("v1 short frame err=%v, want ErrInvalidMessage", err1)
	}
	if err1 != nil {
		if fuzzFrameErrorSentinel(err1) == nil || errors.Is(err1, ErrUnsupportedVersion) {
			t.Fatalf("v1 unexpected error=%v", err1)
		}
	} else {
		if t1 == 0 || p1 == nil {
			t.Fatalf("v1 success type=%d payload=%#v", t1, p1)
		}
		if reencoded := EncodeFrame(t1, p1); !bytes.Equal(reencoded, data) {
			t.Fatalf("v1 canonical frame mismatch: got %v want %v", reencoded, data)
		}
		if len(p1) > 0 {
			p1[0] ^= 0xff
			if !bytes.Equal(data, frameBefore) {
				t.Fatal("v1 decoded payload aliases input frame")
			}
		}
	}

	t2, p2, err2 := v2.DecodeFrame(data)
	if len(data) < FrameHeaderV2Size && !errors.Is(err2, ErrInvalidMessage) {
		t.Fatalf("v2 short frame err=%v, want ErrInvalidMessage", err2)
	}
	if len(data) >= FrameHeaderV2Size && data[0] == v2Magic0 && data[1] == v2Magic1 && data[2] != v2Version {
		if !errors.Is(err2, ErrUnsupportedVersion) {
			t.Fatalf("v2 downgraded version byte=%d err=%v, want ErrUnsupportedVersion", data[2], err2)
		}
	}
	if err2 != nil {
		if fuzzFrameErrorSentinel(err2) == nil {
			t.Fatalf("v2 unexpected error=%v", err2)
		}
	} else {
		if t2 == 0 || p2 == nil {
			t.Fatalf("v2 success type=%d payload=%#v", t2, p2)
		}
		reencoded, err := v2.EncodeFrame(t2, p2)
		if err != nil {
			t.Fatalf("v2 reencode success frame: %v", err)
		}
		if !bytes.Equal(reencoded, data) {
			t.Fatalf("v2 canonical frame mismatch: got %v want %v", reencoded, data)
		}
		if len(p2) > 0 {
			p2[0] ^= 0xff
			if !bytes.Equal(data, frameBefore) {
				t.Fatal("v2 decoded payload aliases input frame")
			}
		}
	}

	baseType, basePayload, baseErr := v1.DecodeFrame(data)
	for _, opts := range []LegacyDecodeOptions{{}, {MapLegacyType7ToSYS: true}} {
		gotType, gotPayload, gotErr := DecodeLegacyFrame(data, opts)
		if baseErr != nil {
			if gotErr == nil || fuzzFrameErrorSentinel(gotErr) != fuzzFrameErrorSentinel(baseErr) {
				t.Fatalf("legacy opts=%+v err=%v, base err=%v", opts, gotErr, baseErr)
			}
			continue
		}
		if gotErr != nil {
			t.Fatalf("legacy opts=%+v unexpected err=%v", opts, gotErr)
		}
		wantType := baseType
		if opts.MapLegacyType7ToSYS && baseType == LegacySYSMessage {
			wantType = SYS_MESSAGE
		}
		if gotType != wantType || gotPayload == nil || !bytes.Equal(gotPayload, basePayload) {
			t.Fatalf("legacy opts=%+v got=(%d,%v), want=(%d,%v)", opts, gotType, gotPayload, wantType, basePayload)
		}
	}

	// DetectCodec 必须无 panic，且与 "WS" 前缀分类规则及版本校验一致。
	detected, detectErr := DetectCodec(data)
	if len(data) >= 2 && data[0] == v2Magic0 && data[1] == v2Magic1 {
		switch {
		case len(data) < FrameHeaderV2Size:
			if !errors.Is(detectErr, ErrInvalidMessage) || detected != nil {
				t.Fatalf("detect truncated WS len=%d = (%v,%v)", len(data), detected, detectErr)
			}
		case data[2] != v2Version:
			if !errors.Is(detectErr, ErrUnsupportedVersion) || detected != nil {
				t.Fatalf("detect WS version=%d = (%v,%v)", data[2], detected, detectErr)
			}
		case data[3] != v2FlagMask || binary.BigEndian.Uint32(data[4:FrameHeaderV2Size]) == 0:
			if !errors.Is(detectErr, ErrInvalidMessage) || detected != nil {
				t.Fatalf("detect invalid v2 header = (%v,%v)", detected, detectErr)
			}
		case len(data) > MaxFrameSize:
			if !errors.Is(detectErr, ErrMessageTooLarge) || detected != nil {
				t.Fatalf("detect oversize v2 = (%v,%v)", detected, detectErr)
			}
		default:
			if detectErr != nil || detected == nil || detected.Version() != CodecVersionV2 {
				t.Fatalf("detect v2 = (%v,%v)", detected, detectErr)
			}
			if err2 != nil {
				t.Fatalf("v2 header passed detect but decode err=%v", err2)
			}
		}
	} else {
		switch {
		case len(data) < FrameHeaderSize:
			if !errors.Is(detectErr, ErrInvalidMessage) || detected != nil {
				t.Fatalf("detect short len=%d = (%v,%v)", len(data), detected, detectErr)
			}
		case binary.BigEndian.Uint32(data[:FrameHeaderSize]) == 0:
			if !errors.Is(detectErr, ErrInvalidMessage) || detected != nil {
				t.Fatalf("detect zero type = (%v,%v)", detected, detectErr)
			}
		case len(data) > MaxFrameSize:
			if !errors.Is(detectErr, ErrMessageTooLarge) || detected != nil {
				t.Fatalf("detect oversize v1 = (%v,%v)", detected, detectErr)
			}
		default:
			if detectErr != nil || detected == nil || detected.Version() != CodecVersionV1 {
				t.Fatalf("detect v1 = (%v,%v)", detected, detectErr)
			}
		}
	}
}

func FuzzCodecFrameDecode(f *testing.F) {
	v1Auth := EncodeFrame(AUTH, []byte("abc"))
	v2Auth, err := (CodecV2{}).EncodeFrame(AUTH, []byte("abc"))
	if err != nil {
		f.Fatal(err)
	}
	f.Add([]byte(nil))
	f.Add([]byte{})
	f.Add([]byte{1})
	f.Add([]byte{1, 2, 3})
	f.Add([]byte{0, 0, 0, 0, 1})
	f.Add(v1Auth)
	f.Add(v2Auth)
	f.Add([]byte{'W', 'S', 1, 0, 0, 0, 0, 1, 'a'})
	f.Add([]byte{'W', 'S', 0, 0, 0, 0, 0, 1, 'a'})
	f.Add([]byte{'W', 'S', 3, 1, 0, 0, 0, 0, 'a'})
	f.Add([]byte{'W', 'S', 2, 1, 0, 0, 0, 1, 'a'})
	f.Add([]byte{'W', 'S', 2, 0, 0, 0, 0, 0, 'a'})
	f.Add([]byte{'X', 'S', 2, 0, 0, 0, 0, 1, 'a'})
	f.Add([]byte{'W', 'S'})
	f.Add(EncodeFrame(ClientMessageType(0x57530100), []byte("xxxx")))
	f.Add(EncodeFrame(LegacySYSMessage, []byte("old")))
	for i := 0; i < len(v2Auth); i++ {
		f.Add(append([]byte(nil), v2Auth[:i]...))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		fuzzCheckFrameDecodeInvariants(t, data)
	})
}

func FuzzCodecFrameTruncation(f *testing.F) {
	v1Frame := EncodeFrame(SYS_MESSAGE, []byte("hello"))
	v2Frame, err := (CodecV2{}).EncodeFrame(SYS_MESSAGE, []byte("hello"))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(v1Frame, uint8(0))
	f.Add(v1Frame, uint8(3))
	f.Add(v1Frame, uint8(4))
	f.Add(v1Frame, uint8(len(v1Frame)))
	f.Add(v2Frame, uint8(0))
	f.Add(v2Frame, uint8(4))
	f.Add(v2Frame, uint8(7))
	f.Add(v2Frame, uint8(8))
	f.Add(v2Frame, uint8(len(v2Frame)))

	f.Fuzz(func(t *testing.T, frame []byte, cut uint8) {
		n := int(cut)
		if n > len(frame) {
			n = len(frame)
		}
		fuzzCheckFrameDecodeInvariants(t, frame[:n])
	})
}

func FuzzCodecV2HeaderVersionDowngrade(f *testing.F) {
	f.Add(uint32(AUTH), []byte("abc"), uint8(2), uint8(0))
	f.Add(uint32(SYS_MESSAGE), []byte{}, uint8(2), uint8(0))
	f.Add(uint32(0), []byte("x"), uint8(2), uint8(0))
	f.Add(uint32(PING), []byte("x"), uint8(1), uint8(0))
	f.Add(uint32(PING), []byte("x"), uint8(0), uint8(0))
	f.Add(uint32(PING), []byte("x"), uint8(3), uint8(0))
	f.Add(uint32(PING), []byte("x"), uint8(2), uint8(1))
	f.Add(uint32(PING), []byte("x"), uint8(2), uint8(0xff))
	f.Add(uint32(0xffffffff), []byte{0xff, 0x00}, uint8(2), uint8(0))
	f.Add(uint32(1), []byte("x"), uint8(1), uint8(1))

	f.Fuzz(func(t *testing.T, rawType uint32, payload []byte, version, flags uint8) {
		frame := make([]byte, FrameHeaderV2Size+len(payload))
		frame[0] = v2Magic0
		frame[1] = v2Magic1
		frame[2] = version
		frame[3] = flags
		binary.BigEndian.PutUint32(frame[4:FrameHeaderV2Size], rawType)
		copy(frame[FrameHeaderV2Size:], payload)

		c := CodecV2{}
		gotType, gotPayload, err := c.DecodeFrame(frame)

		var wantErr error
		switch {
		case version != v2Version:
			wantErr = ErrUnsupportedVersion
		case flags != v2FlagMask:
			wantErr = ErrInvalidMessage
		case rawType == 0:
			wantErr = ErrInvalidMessage
		case len(frame) > MaxFrameSize:
			wantErr = ErrMessageTooLarge
		}
		if wantErr != nil {
			if !errors.Is(err, wantErr) || gotPayload != nil {
				t.Fatalf("version=%d flags=%d type=%d err=%v payload=%v, want %v", version, flags, rawType, err, gotPayload, wantErr)
			}
			return
		}
		if err != nil {
			t.Fatalf("unexpected decode err=%v", err)
		}
		if gotType != ClientMessageType(rawType) || !bytes.Equal(gotPayload, payload) || gotPayload == nil {
			t.Fatalf("decode mismatch: type=%d payload=%v", gotType, gotPayload)
		}
		if reencoded, err := c.EncodeFrame(gotType, gotPayload); err != nil || !bytes.Equal(reencoded, frame) {
			t.Fatalf("canonical encode err=%v frame mismatch", err)
		}
	})
}
