package protocol

import (
	"bytes"
	"errors"
	"reflect"
	"testing"
)

func TestCodecVersionStringAndSupported(t *testing.T) {
	if got := CodecVersionV1.String(); got != "v1" {
		t.Fatalf("v1 String = %q", got)
	}
	if got := CodecVersionV2.String(); got != "v2" {
		t.Fatalf("v2 String = %q", got)
	}
	if got := CodecVersion(9).String(); got != "unknown(9)" {
		t.Fatalf("unknown String = %q", got)
	}
	got := SupportedVersions()
	want := []CodecVersion{CodecVersionV1, CodecVersionV2}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("SupportedVersions = %v", got)
	}
	got[0] = 0
	if next := SupportedVersions(); !reflect.DeepEqual(next, want) {
		t.Fatalf("SupportedVersions not isolated: %v", next)
	}
}

func TestCodecForVersion(t *testing.T) {
	c1, err := CodecForVersion(CodecVersionV1)
	if err != nil || c1.Version() != CodecVersionV1 {
		t.Fatalf("CodecForVersion(v1) = %v, %v", c1, err)
	}
	c2, err := CodecForVersion(CodecVersionV2)
	if err != nil || c2.Version() != CodecVersionV2 {
		t.Fatalf("CodecForVersion(v2) = %v, %v", c2, err)
	}
	if got := NewCodecV2(); got.Version() != CodecVersionV2 || got.FrameHeaderSize() != FrameHeaderV2Size {
		t.Fatalf("NewCodecV2 = %v", got)
	}
	if _, err := CodecForVersion(CodecVersion(9)); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("CodecForVersion(9) err = %v", err)
	}
}

func TestNegotiateVersion(t *testing.T) {
	if _, err := NegotiateVersion(nil, nil); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("empty offered err = %v", err)
	}
	if _, err := NegotiateVersion([]CodecVersion{0}, nil); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("zero offered err = %v", err)
	}
	if _, err := NegotiateVersion([]CodecVersion{9}, nil); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("no common err = %v", err)
	}
	v, err := NegotiateVersion([]CodecVersion{CodecVersionV1, CodecVersionV2, CodecVersionV2, 0}, nil)
	if err != nil || v != CodecVersionV2 {
		t.Fatalf("negotiate highest = %v, %v", v, err)
	}
	v, err = NegotiateVersion([]CodecVersion{CodecVersionV2}, []CodecVersion{CodecVersionV1, CodecVersionV2})
	if err != nil || v != CodecVersionV2 {
		t.Fatalf("negotiate explicit = %v, %v", v, err)
	}
	v, err = NegotiateVersion([]CodecVersion{CodecVersionV1, CodecVersionV2}, []CodecVersion{CodecVersionV1})
	if err != nil || v != CodecVersionV1 {
		t.Fatalf("negotiate capped = %v, %v", v, err)
	}
}

func TestCodecV2EncodeDecode(t *testing.T) {
	var c CodecV2
	if c.String() != "codec-v2" || c.Version() != CodecVersionV2 || c.FrameHeaderSize() != FrameHeaderV2Size {
		t.Fatalf("CodecV2 metadata mismatch: %s %v %d", c.String(), c.Version(), c.FrameHeaderSize())
	}
	if _, err := c.EncodeFrame(0, nil); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("encode type 0 err = %v", err)
	}
	tooLarge := make([]byte, MaxFrameSize-FrameHeaderV2Size+1)
	if _, err := c.EncodeFrame(SYS_MESSAGE, tooLarge); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("encode oversize err = %v", err)
	}

	// 空 payload 往返与独立切片语义。
	frame, err := c.EncodeFrame(PING, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(frame) != FrameHeaderV2Size || frame[0] != 'W' || frame[1] != 'S' || frame[2] != 2 || frame[3] != 0 {
		t.Fatalf("v2 empty frame = %v", frame)
	}
	typ, payload, err := c.DecodeFrame(frame)
	if err != nil || typ != PING || payload == nil || len(payload) != 0 {
		t.Fatalf("decode empty = %v %v %v", typ, payload, err)
	}

	src := []byte("hello")
	frame, err = c.EncodeFrame(AUTH, src)
	if err != nil {
		t.Fatal(err)
	}
	src[0] = 'X'
	typ, payload, err = c.DecodeFrame(frame)
	if err != nil || typ != AUTH || !bytes.Equal(payload, []byte("hello")) {
		t.Fatalf("decode payload = %v %q %v", typ, payload, err)
	}
	payload[0] = 'Y'
	typ2, payload2, err := c.DecodeFrame(frame)
	if err != nil || typ2 != AUTH || !bytes.Equal(payload2, []byte("hello")) {
		t.Fatalf("decode independent payload = %v %q %v", typ, payload2, err)
	}
}

func TestCodecV2DecodeErrors(t *testing.T) {
	var c CodecV2
	if _, _, err := c.DecodeFrame([]byte{1, 2, 3}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("short frame err = %v", err)
	}
	base, _ := c.EncodeFrame(PING, []byte("x"))

	badMagic := append([]byte(nil), base...)
	badMagic[0] = 0
	if _, _, err := c.DecodeFrame(badMagic); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("bad magic err = %v", err)
	}
	badVersion := append([]byte(nil), base...)
	badVersion[2] = 3
	if _, _, err := c.DecodeFrame(badVersion); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("bad version err = %v", err)
	}
	badFlags := append([]byte(nil), base...)
	badFlags[3] = 1
	if _, _, err := c.DecodeFrame(badFlags); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("bad flags err = %v", err)
	}
	zeroType := append([]byte(nil), base...)
	zeroType[4], zeroType[5], zeroType[6], zeroType[7] = 0, 0, 0, 0
	if _, _, err := c.DecodeFrame(zeroType); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("zero type err = %v", err)
	}
	oversize := make([]byte, MaxFrameSize+1)
	copy(oversize, base)
	if _, _, err := c.DecodeFrame(oversize); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("oversize err = %v", err)
	}
}

func TestCodecVersionInteropAndLegacyDecode(t *testing.T) {
	v1, err := CodecForVersion(CodecVersionV1)
	if err != nil {
		t.Fatal(err)
	}
	v2, err := CodecForVersion(CodecVersionV2)
	if err != nil {
		t.Fatal(err)
	}
	f1, err := v1.EncodeFrame(SYS_MESSAGE, []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	f2, err := v2.EncodeFrame(SYS_MESSAGE, []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(f1, f2) {
		t.Fatal("v1 and v2 frames must differ")
	}
	if _, _, err := (CodecV2{}).DecodeFrame(f1); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v2 decoding v1 frame err = %v", err)
	}
	// v1 解码器保持黄金帧行为（v2 帧头前 4 字节被解释为类型）。
	typ, _, err := v1.DecodeFrame(f2)
	if err != nil || typ == 0 {
		t.Fatalf("v1 decoding v2 frame = %v, %v", typ, err)
	}

	legacy7, err := v1.EncodeFrame(LegacySYSMessage, []byte("old"))
	if err != nil {
		t.Fatal(err)
	}
	typ, payload, err := DecodeLegacyFrame(legacy7, LegacyDecodeOptions{})
	if err != nil || typ != LegacySYSMessage || string(payload) != "old" {
		t.Fatalf("legacy decode default = %v %q %v", typ, payload, err)
	}
	typ, payload, err = DecodeLegacyFrame(legacy7, LegacyDecodeOptions{MapLegacyType7ToSYS: true})
	if err != nil || typ != SYS_MESSAGE || string(payload) != "old" {
		t.Fatalf("legacy decode mapped = %v %q %v", typ, payload, err)
	}
	// 非 7 类型不受映射影响。
	typ, _, err = DecodeLegacyFrame(f1, LegacyDecodeOptions{MapLegacyType7ToSYS: true})
	if err != nil || typ != SYS_MESSAGE {
		t.Fatalf("legacy decode non-7 = %v %v", typ, err)
	}
	if _, _, err := DecodeLegacyFrame([]byte{1, 2}, LegacyDecodeOptions{}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("legacy decode invalid err = %v", err)
	}
}
