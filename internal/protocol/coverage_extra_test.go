package protocol

import (
	"bytes"
	"testing"
)

func TestCoverageAppendJSONNumericAndNilBranches(t *testing.T) {
	if _, err := AppendJSON(nil, []any(nil)); err != nil {
		t.Fatalf("nil []any: %v", err)
	}
	if _, err := AppendJSON(nil, map[string]any(nil)); err != nil {
		t.Fatalf("nil map[string]any: %v", err)
	}
	if _, err := AppendJSON(nil, []any{make(chan int)}); err == nil {
		t.Fatal("unsupported []any element should error")
	}
	manyS := map[string]string{}
	manyA := map[string]any{}
	for i := 0; i < 10; i++ {
		k := string(rune('a' + i))
		manyS[k] = "v"
		manyA[k] = i
	}
	if _, err := AppendJSON(nil, manyS); err != nil {
		t.Fatalf("many map[string]string: %v", err)
	}
	if _, err := AppendJSON(nil, manyA); err != nil {
		t.Fatalf("many map[string]any: %v", err)
	}
	values := []any{
		int8(-1), int16(-2), int32(-3),
		uint(1), uint8(6), uint16(2), uint32(3), uint64(4), uintptr(5),
	}
	for _, v := range values {
		if _, err := AppendJSON(nil, v); err != nil {
			t.Fatalf("value %T: %v", v, err)
		}
	}
	var deep any = 1
	for i := 0; i < 66; i++ {
		deep = []any{deep}
	}
	if got, err := AppendJSON(nil, deep); err != nil || len(got) == 0 {
		t.Fatalf("deep AppendJSON = %q, %v", got, err)
	}
}

func TestCoverageSealFrameEdges(t *testing.T) {
	// payloadStart beyond buffer is clamped to len(buf).
	buf := make([]byte, FrameHeaderSize)
	got, err := SealFrame(buf, len(buf)+100, CodecV1{}, ClientMessageType(1))
	if err != nil || len(got) != FrameHeaderSize {
		t.Fatalf("v1 clamped SealFrame = %x, %v", got, err)
	}
	// v2 relocates payload when payloadStart != V2 header size.
	payload := []byte("hi")
	v2buf := append(make([]byte, 12), payload...)
	sealed, err := SealFrame(v2buf, 12, CodecV2{}, ClientMessageType(2))
	if err != nil {
		t.Fatalf("v2 relocate SealFrame: %v", err)
	}
	want, err := CodecV2{}.EncodeFrame(ClientMessageType(2), payload)
	if err != nil {
		t.Fatalf("v2 EncodeFrame: %v", err)
	}
	if !bytes.Equal(sealed, want) {
		t.Fatalf("v2 relocated = %x want %x", sealed, want)
	}
	// Unknown codec falls back to EncodeFrame.
	uc := coverageCodec{}
	frame, err := SealFrame([]byte{9, 8, 7}, 1, uc, ClientMessageType(3)) // custom codec fallback
	if err != nil || !bytes.Equal(frame, []byte("custom")) {
		t.Fatalf("unknown codec SealFrame = %q, %v", frame, err)
	}
}

type coverageCodec struct{}

func (coverageCodec) EncodeFrame(ClientMessageType, []byte) ([]byte, error) {
	return []byte("custom"), nil
}
func (coverageCodec) DecodeFrame([]byte) (ClientMessageType, []byte, error) {
	return 0, nil, nil
}
func (coverageCodec) FrameHeaderSize() int  { return 0 }
func (coverageCodec) Version() CodecVersion { return 0 }
