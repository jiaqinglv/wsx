package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"
)

func TestCodecGoldenFrameInteropMatrix(t *testing.T) {
	v1 := CodecV1{}
	v2 := CodecV2{}
	cases := []struct {
		name    string
		typ     ClientMessageType
		payload []byte
		wantV1  []byte
		wantV2  []byte
	}{
		{
			name:    "auth",
			typ:     AUTH,
			payload: []byte("abc"),
			wantV1:  []byte{0, 0, 0, 1, 'a', 'b', 'c'},
			wantV2:  []byte{'W', 'S', 2, 0, 0, 0, 0, 1, 'a', 'b', 'c'},
		},
		{
			name:    "heartbeat_nil",
			typ:     HEARTBEAT,
			payload: nil,
			wantV1:  []byte{0, 0, 0, 2},
			wantV2:  []byte{'W', 'S', 2, 0, 0, 0, 0, 2},
		},
		{
			name:    "ping_empty",
			typ:     PING,
			payload: []byte{},
			wantV1:  []byte{0, 0, 0, 3},
			wantV2:  []byte{'W', 'S', 2, 0, 0, 0, 0, 3},
		},
		{
			name:    "pong_binary",
			typ:     PONG,
			payload: []byte{0x00, 0xff},
			wantV1:  []byte{0, 0, 0, 4, 0x00, 0xff},
			wantV2:  []byte{'W', 'S', 2, 0, 0, 0, 0, 4, 0x00, 0xff},
		},
		{
			name:    "res_connect",
			typ:     RES_CONNECT,
			payload: []byte("r"),
			wantV1:  []byte{0, 0, 0, 5, 'r'},
			wantV2:  []byte{'W', 'S', 2, 0, 0, 0, 0, 5, 'r'},
		},
		{
			name:    "sys",
			typ:     SYS_MESSAGE,
			payload: []byte("hi"),
			wantV1:  []byte{0, 0, 0, 6, 'h', 'i'},
			wantV2:  []byte{'W', 'S', 2, 0, 0, 0, 0, 6, 'h', 'i'},
		},
		{
			name:    "legacy_sys_7",
			typ:     LegacySYSMessage,
			payload: []byte("old"),
			wantV1:  []byte{0, 0, 0, 7, 'o', 'l', 'd'},
			wantV2:  []byte{'W', 'S', 2, 0, 0, 0, 0, 7, 'o', 'l', 'd'},
		},
		{
			name:    "deprecated_bl_alias_6",
			typ:     BL_MESSAGE,
			payload: []byte("bl"),
			wantV1:  []byte{0, 0, 0, 6, 'b', 'l'},
			wantV2:  []byte{'W', 'S', 2, 0, 0, 0, 0, 6, 'b', 'l'},
		},
		{
			name:    "deprecated_unknown_8",
			typ:     UNKNOWN,
			payload: nil,
			wantV1:  []byte{0, 0, 0, 8},
			wantV2:  []byte{'W', 'S', 2, 0, 0, 0, 0, 8},
		},
		{
			name:    "deprecated_log_upload_19",
			typ:     LOG_UPLOAD,
			payload: []byte{0x7f},
			wantV1:  []byte{0, 0, 0, 19, 0x7f},
			wantV2:  []byte{'W', 'S', 2, 0, 0, 0, 0, 19, 0x7f},
		},
		{
			name:    "custom_big_endian",
			typ:     ClientMessageType(0x01020304),
			payload: []byte{0xff},
			wantV1:  []byte{1, 2, 3, 4, 0xff},
			wantV2:  []byte{'W', 'S', 2, 0, 1, 2, 3, 4, 0xff},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f1, err := v1.EncodeFrame(tc.typ, tc.payload)
			if err != nil {
				t.Fatalf("v1 encode: %v", err)
			}
			if !bytes.Equal(f1, tc.wantV1) {
				t.Fatalf("v1 golden = %v, want %v", f1, tc.wantV1)
			}
			if raw := EncodeFrame(tc.typ, tc.payload); !bytes.Equal(raw, f1) {
				t.Fatalf("EncodeFrame raw = %v, want %v", raw, f1)
			}

			f2, err := v2.EncodeFrame(tc.typ, tc.payload)
			if err != nil {
				t.Fatalf("v2 encode: %v", err)
			}
			if !bytes.Equal(f2, tc.wantV2) {
				t.Fatalf("v2 golden = %v, want %v", f2, tc.wantV2)
			}

			for _, item := range []struct {
				name  string
				codec Codec
				frame []byte
			}{
				{"v1", v1, f1},
				{"v2", v2, f2},
			} {
				gotType, gotPayload, err := item.codec.DecodeFrame(item.frame)
				if err != nil {
					t.Fatalf("%s decode: %v", item.name, err)
				}
				if gotType != tc.typ || !bytes.Equal(gotPayload, tc.payload) || gotPayload == nil {
					t.Fatalf("%s decode = (%d, %v), want (%d, %v)", item.name, gotType, gotPayload, tc.typ, tc.payload)
				}

				before := append([]byte(nil), item.frame...)
				if len(gotPayload) > 0 {
					gotPayload[0] ^= 0xff
					if !bytes.Equal(item.frame, before) {
						t.Fatalf("%s decoded payload aliases frame", item.name)
					}
				}
			}

			// v2 严格拒绝 v1 帧：短帧或魔数不符均为 ErrInvalidMessage。
			if _, _, err := v2.DecodeFrame(f1); !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("v2 decoding v1 frame err = %v, want ErrInvalidMessage", err)
			}

			// v1 黄金帧语义保持不变：把 v2 前 4 字节解释为大端类型，剩余字节作为 payload。
			const v2HeaderAsV1Type = ClientMessageType(0x57530200)
			t1, p1, err := v1.DecodeFrame(f2)
			if err != nil {
				t.Fatalf("v1 decoding v2 frame: %v", err)
			}
			if t1 != v2HeaderAsV1Type || !bytes.Equal(p1, f2[FrameHeaderSize:]) || p1 == nil {
				t.Fatalf("v1 decoding v2 frame = (%#x, %v), want (%#x, %v)", t1, p1, v2HeaderAsV1Type, f2[FrameHeaderSize:])
			}
			tl, pl, err := DecodeLegacyFrame(f2, LegacyDecodeOptions{MapLegacyType7ToSYS: true})
			if err != nil || tl != v2HeaderAsV1Type || !bytes.Equal(pl, f2[FrameHeaderSize:]) {
				t.Fatalf("legacy decoding v2 frame = (%#x, %v, %v)", tl, pl, err)
			}
		})
	}
}

func TestCodecFrameSizeBoundaries(t *testing.T) {
	t.Run("v1", func(t *testing.T) {
		c := CodecV1{}
		maxPayload := make([]byte, MaxFrameSize-FrameHeaderSize)
		frame, err := c.EncodeFrame(SYS_MESSAGE, maxPayload)
		if err != nil || len(frame) != MaxFrameSize {
			t.Fatalf("v1 max encode len=%d err=%v", len(frame), err)
		}
		typ, payload, err := c.DecodeFrame(frame)
		if err != nil || typ != SYS_MESSAGE || len(payload) != len(maxPayload) {
			t.Fatalf("v1 max decode typ=%d len=%d err=%v", typ, len(payload), err)
		}
		if _, err := c.EncodeFrame(SYS_MESSAGE, append(maxPayload, 0)); !errors.Is(err, ErrMessageTooLarge) {
			t.Fatalf("v1 oversize encode err=%v", err)
		}
		oversize := make([]byte, MaxFrameSize+1)
		binary.BigEndian.PutUint32(oversize[:FrameHeaderSize], uint32(SYS_MESSAGE))
		if _, _, err := c.DecodeFrame(oversize); !errors.Is(err, ErrMessageTooLarge) {
			t.Fatalf("v1 oversize decode err=%v", err)
		}
		// 类型 0 优先于长度校验。
		binary.BigEndian.PutUint32(oversize[:FrameHeaderSize], 0)
		if _, _, err := c.DecodeFrame(oversize); !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("v1 oversize type0 err=%v", err)
		}
		// Legacy 解码共享 v1 边界与错误优先级，映射不影响超限判定。
		binary.BigEndian.PutUint32(oversize[:FrameHeaderSize], uint32(LegacySYSMessage))
		for _, opts := range []LegacyDecodeOptions{{}, {MapLegacyType7ToSYS: true}} {
			if _, _, err := DecodeLegacyFrame(oversize, opts); !errors.Is(err, ErrMessageTooLarge) {
				t.Fatalf("legacy oversize decode opts=%+v err=%v", opts, err)
			}
		}
	})

	t.Run("v2", func(t *testing.T) {
		c := CodecV2{}
		maxPayload := make([]byte, MaxFrameSize-FrameHeaderV2Size)
		frame, err := c.EncodeFrame(SYS_MESSAGE, maxPayload)
		if err != nil || len(frame) != MaxFrameSize {
			t.Fatalf("v2 max encode len=%d err=%v", len(frame), err)
		}
		typ, payload, err := c.DecodeFrame(frame)
		if err != nil || typ != SYS_MESSAGE || len(payload) != len(maxPayload) {
			t.Fatalf("v2 max decode typ=%d len=%d err=%v", typ, len(payload), err)
		}
		if _, err := c.EncodeFrame(SYS_MESSAGE, append(maxPayload, 0)); !errors.Is(err, ErrMessageTooLarge) {
			t.Fatalf("v2 oversize encode err=%v", err)
		}
		oversize := make([]byte, MaxFrameSize+1)
		oversize[0], oversize[1], oversize[2], oversize[3] = v2Magic0, v2Magic1, v2Version, v2FlagMask
		binary.BigEndian.PutUint32(oversize[4:FrameHeaderV2Size], uint32(SYS_MESSAGE))
		if _, _, err := c.DecodeFrame(oversize); !errors.Is(err, ErrMessageTooLarge) {
			t.Fatalf("v2 oversize decode err=%v", err)
		}
		// 类型 0 优先于长度校验。
		binary.BigEndian.PutUint32(oversize[4:FrameHeaderV2Size], 0)
		if _, _, err := c.DecodeFrame(oversize); !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("v2 oversize type0 err=%v", err)
		}
	})
}

func TestCodecV2DecodePriorityAndDowngrade(t *testing.T) {
	shortV2 := []byte{'W', 'S', 2, 0, 0, 0, 0, 1}[:7]
	badMagic := []byte{'X', 'S', 1, 1, 0, 0, 0, 0}
	downgradeV1 := []byte{'W', 'S', 1, 0, 0, 0, 0, 1, 'a'}
	downgradeV0 := []byte{'W', 'S', 0, 0, 0, 0, 0, 1, 'a'}
	downgradeV3 := []byte{'W', 'S', 3, 1, 0, 0, 0, 0, 'a'}
	badFlags := []byte{'W', 'S', 2, 1, 0, 0, 0, 1, 'a'}
	badFlagsHigh := []byte{'W', 'S', 2, 0x80, 0, 0, 0, 1, 'a'}
	zeroType := []byte{'W', 'S', 2, 0, 0, 0, 0, 0, 'a'}
	longV1 := EncodeFrame(SYS_MESSAGE, []byte("long payload"))

	cases := []struct {
		name  string
		frame []byte
		want  error
	}{
		{"short_header_checked_first", shortV2, ErrInvalidMessage},
		{"bad_magic_before_version", badMagic, ErrInvalidMessage},
		{"downgrade_to_v1_unsupported", downgradeV1, ErrUnsupportedVersion},
		{"version_zero_unsupported", downgradeV0, ErrUnsupportedVersion},
		{"version_checked_before_flags_and_type", downgradeV3, ErrUnsupportedVersion},
		{"bad_flags", badFlags, ErrInvalidMessage},
		{"bad_flags_high_bit", badFlagsHigh, ErrInvalidMessage},
		{"zero_type_rejected", zeroType, ErrInvalidMessage},
		{"v1_long_frame_rejected_by_v2", longV1, ErrInvalidMessage},
	}
	c := CodecV2{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := c.DecodeFrame(tc.frame); !errors.Is(err, tc.want) {
				t.Fatalf("DecodeFrame err = %v, want %v", err, tc.want)
			}
		})
	}

	// 合法 v2 帧改写版本字节做降级攻击时必须被拒绝，而不是回退 v1 解析成功。
	valid, err := c.EncodeFrame(PING, []byte("p"))
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []byte{0, 1, 3, 255} {
		frame := append([]byte(nil), valid...)
		frame[2] = version
		if _, payload, err := c.DecodeFrame(frame); !errors.Is(err, ErrUnsupportedVersion) || payload != nil {
			t.Fatalf("downgrade version=%d err=%v payload=%v", version, err, payload)
		}
		if lt, _, lerr := DecodeLegacyFrame(frame, LegacyDecodeOptions{MapLegacyType7ToSYS: true}); lerr == nil && lt == PING {
			t.Fatalf("legacy misinterpreted v2 downgrade frame version=%d as PING", version)
		}
	}
}

func TestDecodeLegacyFrameTypeBoundaries(t *testing.T) {
	// 类型 1..19 完整遍历：仅类型 7 在 MapLegacyType7ToSYS=true 时映射为 SYS_MESSAGE(6)。
	for typ := ClientMessageType(1); typ <= LOG_UPLOAD; typ++ {
		frame := EncodeFrame(typ, []byte("p"))
		for _, opts := range []LegacyDecodeOptions{{}, {MapLegacyType7ToSYS: true}} {
			wantType := typ
			if opts.MapLegacyType7ToSYS && typ == LegacySYSMessage {
				wantType = SYS_MESSAGE
			}
			gotType, payload, err := DecodeLegacyFrame(frame, opts)
			if err != nil {
				t.Fatalf("type=%d opts=%+v err=%v", typ, opts, err)
			}
			if gotType != wantType || !bytes.Equal(payload, []byte("p")) || payload == nil {
				t.Fatalf("type=%d opts=%+v got=(%d,%q), want=%d", typ, opts, gotType, payload, wantType)
			}
		}
	}

	// 旧类型 6（BL_MESSAGE 别名）始终按当前 SYS_MESSAGE(6) 解码，不受映射开关影响。
	frame6 := EncodeFrame(BL_MESSAGE, []byte("six"))
	for _, opts := range []LegacyDecodeOptions{{}, {MapLegacyType7ToSYS: true}} {
		typ, payload, err := DecodeLegacyFrame(frame6, opts)
		if err != nil || typ != SYS_MESSAGE || string(payload) != "six" {
			t.Fatalf("legacy type6 opts=%+v = (%d,%q,%v)", opts, typ, payload, err)
		}
	}

	// 旧类型 7 空 payload 映射后仍返回非 nil 空切片。
	legacy7Empty := EncodeFrame(LegacySYSMessage, nil)
	typ, payload, err := DecodeLegacyFrame(legacy7Empty, LegacyDecodeOptions{MapLegacyType7ToSYS: true})
	if err != nil || typ != SYS_MESSAGE || payload == nil || len(payload) != 0 {
		t.Fatalf("legacy type7 empty = (%d,%#v,%v)", typ, payload, err)
	}

	// 与 CodecV1 相同的错误校验边界与映射不干扰错误路径。
	for _, frame := range [][]byte{nil, {}, {1}, {1, 2, 3}} {
		for _, opts := range []LegacyDecodeOptions{{}, {MapLegacyType7ToSYS: true}} {
			if _, _, err := DecodeLegacyFrame(frame, opts); !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("legacy short frame %v opts=%+v err=%v", frame, opts, err)
			}
		}
	}
	zeroType := make([]byte, FrameHeaderSize+2)
	for _, opts := range []LegacyDecodeOptions{{}, {MapLegacyType7ToSYS: true}} {
		if _, _, err := DecodeLegacyFrame(zeroType, opts); !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("legacy type0 opts=%+v err=%v", opts, err)
		}
	}

	// Legacy 解码返回独立 payload，不随输入或输出切片变化。
	frame7 := EncodeFrame(LegacySYSMessage, []byte("old"))
	_, payload, err = DecodeLegacyFrame(frame7, LegacyDecodeOptions{MapLegacyType7ToSYS: true})
	if err != nil {
		t.Fatal(err)
	}
	before := append([]byte(nil), frame7...)
	payload[0] = 'X'
	if !bytes.Equal(frame7, before) {
		t.Fatal("legacy decoded payload aliases input frame")
	}
	_, payload, err = DecodeLegacyFrame(frame7, LegacyDecodeOptions{MapLegacyType7ToSYS: true})
	if err != nil || string(payload) != "old" {
		t.Fatalf("legacy second decode = %q, %v", payload, err)
	}
}

func TestNegotiateVersionMatrix(t *testing.T) {
	cases := []struct {
		name      string
		offered   []CodecVersion
		supported []CodecVersion
		want      CodecVersion
		wantErr   bool
	}{
		{"empty_offered_default_supported", nil, nil, 0, true},
		{"empty_offered_explicit_supported", []CodecVersion{}, []CodecVersion{CodecVersionV1, CodecVersionV2}, 0, true},
		{"zero_only_offered", []CodecVersion{0}, nil, 0, true},
		{"unsupported_only_offered", []CodecVersion{9}, nil, 0, true},
		{"zero_and_unsupported_offered", []CodecVersion{0, 3}, nil, 0, true},
		{"disjoint_versions", []CodecVersion{CodecVersionV1}, []CodecVersion{CodecVersionV2}, 0, true},
		{"supported_only_zero", []CodecVersion{CodecVersionV1, CodecVersionV2}, []CodecVersion{0}, 0, true},
		{"supported_only_zero_and_unknown", []CodecVersion{CodecVersionV1, CodecVersionV2}, []CodecVersion{0, 3}, 0, true},
		{"only_v1_default_supported", []CodecVersion{CodecVersionV1}, nil, CodecVersionV1, false},
		{"only_v2_default_supported", []CodecVersion{CodecVersionV2}, nil, CodecVersionV2, false},
		{"v2_before_v1", []CodecVersion{CodecVersionV2, CodecVersionV1}, nil, CodecVersionV2, false},
		{"v1_before_v2", []CodecVersion{CodecVersionV1, CodecVersionV2}, nil, CodecVersionV2, false},
		{"duplicates_and_zero", []CodecVersion{0, CodecVersionV1, CodecVersionV2, CodecVersionV1, CodecVersionV2, 0}, nil, CodecVersionV2, false},
		{"capped_to_v1", []CodecVersion{CodecVersionV1, CodecVersionV2}, []CodecVersion{CodecVersionV1}, CodecVersionV1, false},
		{"only_v2_supported", []CodecVersion{CodecVersionV1, CodecVersionV2}, []CodecVersion{CodecVersionV2}, CodecVersionV2, false},
		{"empty_supported_slice_uses_default", []CodecVersion{CodecVersionV1, CodecVersionV2, 3}, []CodecVersion{}, CodecVersionV2, false},
		{"supported_with_noise", []CodecVersion{CodecVersionV1, CodecVersionV2}, []CodecVersion{0, 9, CodecVersionV1, CodecVersionV1}, CodecVersionV1, false},
		{"offered_with_noise", []CodecVersion{9, CodecVersionV2, 0}, []CodecVersion{0, CodecVersionV1, CodecVersionV2, 3}, CodecVersionV2, false},
		{"offered_unknown_and_v1", []CodecVersion{3, CodecVersionV1}, nil, CodecVersionV1, false},
		{"full_supported_with_noise", []CodecVersion{CodecVersionV1, CodecVersionV2}, []CodecVersion{3, CodecVersionV2, 0, CodecVersionV1}, CodecVersionV2, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			offeredBefore := append([]CodecVersion{}, tc.offered...)
			supportedBefore := append([]CodecVersion{}, tc.supported...)
			for i := 0; i < 3; i++ {
				got, err := NegotiateVersion(tc.offered, tc.supported)
				if tc.wantErr {
					if !errors.Is(err, ErrUnsupportedVersion) || got != 0 {
						t.Fatalf("got=(%v,%v), want ErrUnsupportedVersion", got, err)
					}
					continue
				}
				if err != nil || got != tc.want {
					t.Fatalf("got=(%v,%v), want %v", got, err, tc.want)
				}
				wantHeader := FrameHeaderSize
				if got == CodecVersionV2 {
					wantHeader = FrameHeaderV2Size
				}
				codec, err := CodecForVersion(got)
				if err != nil || codec.Version() != got || codec.FrameHeaderSize() != wantHeader {
					t.Fatalf("CodecForVersion(%v) = (%v,%v)", got, codec, err)
				}
			}
			if !reflect.DeepEqual(append([]CodecVersion{}, tc.offered...), offeredBefore) ||
				!reflect.DeepEqual(append([]CodecVersion{}, tc.supported...), supportedBefore) {
				t.Fatal("NegotiateVersion mutated caller slices")
			}
		})
	}
}
