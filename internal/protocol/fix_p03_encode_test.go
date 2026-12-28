package protocol

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
)

func TestFixP03AppendJSONMatchesStandardLibrary(t *testing.T) {
	values := []any{
		nil,
		true,
		false,
		"simple",
		"a<b>&c\"d\\e\n\t\r\x08\x0c\x01",
		"中文\u2028\u2029",
		string([]byte{0xff, 0xfe, 'a'}),
		int(-42),
		int64(1 << 40),
		uint64(1<<63 + 1),
		[]byte(nil),
		[]byte{},
		[]byte("hello"),
		[]string(nil),
		[]string{"b", "a", "x<y"},
		[]any{"x", true, int(3), nil, []any{}},
		map[string]string(nil),
		map[string]string{},
		map[string]string{"k": "v"},
		map[string]string{"z": "1", "a": "2", "Z": "3", "ä": "4"},
		map[string]any{
			"z": 1,
			"a": nil,
			"b": []any{"x", true, int(2), map[string]any{"nested": "v"}},
		},
		map[string]any{"unsupported": make(chan int)},
		[]any{map[string]string{"k": "中文"}, "a&b"},
	}
	for _, v := range values {
		want, wantErr := json.Marshal(v)
		got, gotErr := AppendJSON([]byte("HDR:"), v)
		if (wantErr != nil) != (gotErr != nil) {
			t.Fatalf("value %#v: err mismatch want=%v got=%v", v, wantErr, gotErr)
		}
		if wantErr != nil {
			continue
		}
		want = append([]byte("HDR:"), want...)
		if !bytes.Equal(got, want) {
			t.Fatalf("value %#v: json mismatch\nwant %s\ngot  %s", v, want, got)
		}
	}
}

func TestFixP03AppendJSONFallbackErrorAndCycle(t *testing.T) {
	if _, err := AppendJSON(nil, make(chan int)); err == nil {
		t.Fatal("expected error for unsupported type")
	}
	if _, err := AppendJSON(nil, map[string]any{"bad": make(chan int)}); err == nil {
		t.Fatal("expected error for nested unsupported type")
	}
	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	if _, err := AppendJSON(nil, cyclic); err == nil {
		t.Fatal("expected cycle error")
	}
}

func TestFixP03SealFrameMatchesCodecEncodeFrame(t *testing.T) {
	payloads := [][]byte{nil, {}, []byte("abc"), bytes.Repeat([]byte("x"), 300)}
	codecs := []Codec{CodecV1{}, CodecV2{}}
	for _, codec := range codecs {
		for _, payload := range payloads {
			want, err := codec.EncodeFrame(ClientMessageType(100), payload)
			if err != nil {
				t.Fatalf("encode want: %v", err)
			}
			buf := make([]byte, MaxFrameHeaderSize, MaxFrameHeaderSize+len(payload))
			buf = append(buf, payload...)
			got, err := SealFrame(buf, MaxFrameHeaderSize, codec, ClientMessageType(100))
			if err != nil {
				t.Fatalf("seal: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("codec %s payload %d mismatch: want=%x got=%x", codec.Version(), len(payload), want, got)
			}
		}
		if _, err := SealFrame(make([]byte, MaxFrameHeaderSize), MaxFrameHeaderSize, codec, 0); err == nil {
			t.Fatalf("codec %s: expected type 0 error", codec.Version())
		}
		big := make([]byte, MaxFrameHeaderSize, MaxFrameHeaderSize+MaxFrameSize)
		big = big[:MaxFrameHeaderSize+MaxFrameSize]
		if _, err := SealFrame(big, MaxFrameHeaderSize, codec, ClientMessageType(1)); err == nil {
			t.Fatalf("codec %s: expected frame too large error", codec.Version())
		}
	}
}

type fixP03NamedString string

func (fixP03NamedString) MarshalJSON() ([]byte, error) { return []byte(`"custom"`), nil }

type fixP03NamedBytes []byte

func TestFixP03AppendJSONCustomTypes(t *testing.T) {
	values := []any{
		json.RawMessage(`{"a":1}`),
		fixP03NamedString("raw"),
		fixP03NamedBytes("bytes"),
		map[string]json.RawMessage{"k": json.RawMessage(`[1,2]`)},
	}
	for _, v := range values {
		want, wantErr := json.Marshal(v)
		got, gotErr := AppendJSON(nil, v)
		if (wantErr != nil) != (gotErr != nil) {
			t.Fatalf("value %#v: err mismatch want=%v got=%v", v, wantErr, gotErr)
		}
		if wantErr == nil && !bytes.Equal(got, want) {
			t.Fatalf("value %#v: want=%s got=%s", v, want, got)
		}
	}
}
