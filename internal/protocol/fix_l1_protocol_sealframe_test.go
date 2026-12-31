package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
)

func TestFixL1SealFrameRejectsInvalidPayloadStart(t *testing.T) {
	cases := []struct {
		name         string
		buf          []byte
		payloadStart int
		codec        Codec
	}{
		{"v1_zero", make([]byte, 12), 0, CodecV1{}},
		{"v1_below_header", make([]byte, 12), FrameHeaderSize - 1, CodecV1{}},
		{"v2_four", make([]byte, 12), 4, CodecV2{}},
		{"v2_below_header", make([]byte, 12), FrameHeaderV2Size - 1, CodecV2{}},
		{"v1_negative", make([]byte, 12), -1, CodecV1{}},
		{"v2_negative", make([]byte, 12), -1, CodecV2{}},
		{"unknown_negative", []byte{1, 2, 3}, -1, coverageCodec{}},
		{"v1_short_buffer", make([]byte, 2), FrameHeaderSize, CodecV1{}},
		{"v2_short_buffer", make([]byte, 4), FrameHeaderV2Size, CodecV2{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				got      []byte
				err      error
				panicked any
			)
			func() {
				defer func() { panicked = recover() }()
				got, err = SealFrame(tc.buf, tc.payloadStart, tc.codec, AUTH)
			}()
			if panicked != nil {
				t.Fatalf("SealFrame panicked: %v", panicked)
			}
			if !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("SealFrame err=%v, want ErrInvalidMessage", err)
			}
			if got != nil {
				t.Fatalf("SealFrame returned frame %x on error", got)
			}
			if !strings.Contains(err.Error(), "payload start") {
				t.Fatalf("SealFrame err=%q does not describe payload start", err)
			}
		})
	}
}

func TestFixL1SealFrameValidPayloadStartsAndBounds(t *testing.T) {
	type validCase struct {
		name         string
		codec        Codec
		payloadStart int
		payload      []byte
	}
	payload := []byte("payload")
	validCases := []validCase{
		{"v1_exact_header", CodecV1{}, FrameHeaderSize, payload},
		{"v1_relocate_from_eight", CodecV1{}, 8, payload},
		{"v1_empty_payload_from_eight", CodecV1{}, 8, nil},
		{"v2_exact_header", CodecV2{}, FrameHeaderV2Size, payload},
		{"v2_relocate_from_twelve", CodecV2{}, 12, payload},
		{"v2_empty_payload_from_twelve", CodecV2{}, 12, nil},
	}
	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			buf := make([]byte, tc.payloadStart, tc.payloadStart+len(tc.payload))
			buf = append(buf, tc.payload...)
			got, err := SealFrame(buf, tc.payloadStart, tc.codec, SYS_MESSAGE)
			if err != nil {
				t.Fatalf("SealFrame err=%v", err)
			}
			want, err := tc.codec.EncodeFrame(SYS_MESSAGE, tc.payload)
			if err != nil {
				t.Fatalf("EncodeFrame err=%v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("SealFrame=%x want=%x", got, want)
			}
		})
	}

	// payloadStart 超过 len(buf) 时仍按既有语义夹取为 len(buf)，
	// 缓冲恰好只够帧头时输出空 payload 合法帧。
	for _, tc := range []struct {
		name  string
		codec Codec
		size  int
	}{
		{"v1_clamped_empty_payload", CodecV1{}, FrameHeaderSize},
		{"v2_clamped_empty_payload", CodecV2{}, FrameHeaderV2Size},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := make([]byte, tc.size)
			got, err := SealFrame(buf, tc.size+100, tc.codec, AUTH)
			if err != nil {
				t.Fatalf("SealFrame err=%v", err)
			}
			want, err := tc.codec.EncodeFrame(AUTH, nil)
			if err != nil {
				t.Fatalf("EncodeFrame err=%v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("SealFrame=%x want=%x", got, want)
			}
		})
	}

	// payloadStart 合法但完整帧越界仍返回 ErrMessageTooLarge。
	oversized := make([]byte, MaxFrameHeaderSize, MaxFrameHeaderSize+MaxFrameSize)
	oversized = oversized[:MaxFrameHeaderSize+MaxFrameSize]
	for _, codec := range []Codec{CodecV1{}, CodecV2{}} {
		if _, err := SealFrame(oversized, MaxFrameHeaderSize, codec, AUTH); !errors.Is(err, ErrMessageTooLarge) {
			t.Fatalf("codec %s oversize err=%v, want ErrMessageTooLarge", codec.Version(), err)
		}
	}
}

func TestFixL1AppendJSONStringMultibyteInvalidUTF8AndReuse(t *testing.T) {
	cases := []string{
		"中文🙂é",
		"a<>&\"\\\n\t中文\u2028\u2029b",
		"café\u00e9\u4e2d\U0001F600",
		"\ufffd\u2028",
		"中文<>&\"\\\n\t\U0001F600\u2028\u2029\xfftail",
		"é\xe4\xb8",
		"a\xf0\x9f\x98",
		"🙂\xfftail",
		"é\u2028\x80more",
		"ascii\x7f中文\x00",
	}
	for _, s := range cases {
		want, err := json.Marshal(s)
		if err != nil {
			t.Fatalf("json.Marshal(%q): %v", s, err)
		}
		if got := appendJSONString(nil, s); !bytes.Equal(got, want) {
			t.Fatalf("appendJSONString(%q)=%q want=%q", s, got, want)
		}
		if got, err := AppendJSON(nil, s); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("AppendJSON(%q)=(%q,%v) want=%q", s, got, err, want)
		}

		// 前缀保留：容量不足时触发扩容。
		tight := make([]byte, 4)
		copy(tight, "PRE:")
		out := appendJSONString(tight, s)
		wantPrefixed := append([]byte("PRE:"), want...)
		if !bytes.Equal(out, wantPrefixed) {
			t.Fatalf("tight appendJSONString(%q)=%q want=%q", s, out, wantPrefixed)
		}

		// 前缀保留：容量充足时原地复用底层数组。
		reuse := make([]byte, 4, 4+len(want))
		copy(reuse, "PRE:")
		base := &reuse[0]
		out = appendJSONString(reuse, s)
		if !bytes.Equal(out, wantPrefixed) {
			t.Fatalf("reuse appendJSONString(%q)=%q want=%q", s, out, wantPrefixed)
		}
		if &out[0] != base {
			t.Fatalf("appendJSONString(%q) did not reuse destination capacity", s)
		}
	}
}

func TestFixL1ParseEventMessageTrailingSemanticsMatchLegacy(t *testing.T) {
	const base = `{"event_name":"evt"}`

	for _, raw := range []string{
		"  " + base,
		base + " \t\r\n",
		" \n" + base + "\t ",
	} {
		ev, err := ParseEventMessage([]byte(raw))
		if err != nil || ev == nil || ev.EventName != "evt" {
			t.Fatalf("ParseEventMessage(%q)=(%+v,%v)", raw, ev, err)
		}
	}

	for _, raw := range []string{
		base + " {}",
		base + "\n\t {\"event_name\":\"second\"}",
		base + " null",
		base + " 1",
	} {
		_, err := ParseEventMessage([]byte(raw))
		if !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("ParseEventMessage(%q) err=%v, want ErrInvalidMessage", raw, err)
		}
		want := fmt.Sprintf("%v: unexpected trailing JSON data", ErrInvalidMessage)
		if err.Error() != want {
			t.Fatalf("ParseEventMessage(%q) err=%q want=%q", raw, err, want)
		}
	}

	for _, raw := range []string{
		base + " trailing",
		base + "   ]",
		base + " \x00",
		base + "  {",
	} {
		_, err := ParseEventMessage([]byte(raw))
		if !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("ParseEventMessage(%q) err=%v, want ErrInvalidMessage", raw, err)
		}
		// 旧实现第一次 Decode 后直接第二次 Decode，错误消息必须保持一致。
		dec := json.NewDecoder(bytes.NewReader([]byte(raw)))
		dec.DisallowUnknownFields()
		var event EventMessage
		if derr := dec.Decode(&event); derr != nil {
			t.Fatalf("legacy first decode(%q): %v", raw, derr)
		}
		var extra any
		derr := dec.Decode(&extra)
		if derr == nil || derr == io.EOF {
			t.Fatalf("legacy second decode(%q) err=%v, want syntax error", raw, derr)
		}
		want := fmt.Sprintf("%v: parse event message trailing: %v", ErrInvalidMessage, derr)
		if err.Error() != want {
			t.Fatalf("ParseEventMessage(%q) err=%q want=%q", raw, err, want)
		}
	}
}
