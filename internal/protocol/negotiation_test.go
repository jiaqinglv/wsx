package protocol

import (
	"bytes"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type negoTestState struct {
	codec   Codec
	version CodecVersion
	locked  bool
	hb      []byte
}

func (s negoTestState) ProtocolCodec() Codec          { return s.codec }
func (s negoTestState) ProtocolVersion() CodecVersion { return s.version }
func (s negoTestState) ProtocolLocked() bool          { return s.locked }

var negoTestAutoState = &negoTestState{}

func negoTestHooks(heartbeat func(Codec) []byte) StateHooks[negoTestState] {
	return StateHooks[negoTestState]{
		NewLocked: func(codec Codec, version CodecVersion, hb []byte) *negoTestState {
			return &negoTestState{codec: codec, version: version, locked: true, hb: hb}
		},
		Auto: negoTestAutoState,
		V1:   &negoTestState{codec: CodecV1{}, version: CodecVersionV1, locked: true},
		V2:   &negoTestState{codec: CodecV2{}, version: CodecVersionV2, locked: true},
	}
}

type negoFakeCodec struct {
	version uint8
	calls   int
}

func (c *negoFakeCodec) EncodeFrame(t ClientMessageType, payload []byte) ([]byte, error) {
	c.calls++
	return append([]byte{byte(c.version)}, payload...), nil
}
func (c *negoFakeCodec) DecodeFrame(frame []byte) (ClientMessageType, []byte, error) {
	return PING, append([]byte(nil), frame...), nil
}
func (c *negoFakeCodec) FrameHeaderSize() int  { return 1 }
func (c *negoFakeCodec) Version() CodecVersion { return CodecVersion(c.version) }

func waitNegoStack(t *testing.T, substr string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		if bytes.Contains(buf[:n], []byte(substr)) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("stack did not contain %q", substr)
		}
		runtime.Gosched()
	}
}

func TestNegotiationHelpersAndClassification(t *testing.T) {
	if NormalizeMode("") != uint8(ModeAuto) || NormalizeMode("auto") != uint8(ModeAuto) ||
		NormalizeMode("v1") != uint8(ModeV1) || NormalizeMode("v2") != uint8(ModeV2) {
		t.Fatal("NormalizeMode mismatch")
	}
	hooks := negoTestHooks(nil)
	if InitialState(uint8(ModeV1), hooks) != hooks.V1 ||
		InitialState(uint8(ModeV2), hooks) != hooks.V2 ||
		InitialState(uint8(ModeAuto), hooks) != hooks.Auto ||
		InitialState(99, hooks) != hooks.V1 {
		t.Fatal("InitialState mismatch")
	}

	if got := DefaultHeartbeatFrame(CodecV1{}); !bytes.Equal(got, EncodeFrame(HEARTBEAT, []byte{20})) {
		t.Fatalf("default v1 heartbeat=%v", got)
	}
	v2HB, _ := CodecV2{}.EncodeFrame(HEARTBEAT, []byte{20})
	if got := DefaultHeartbeatFrame(CodecV2{}); !bytes.Equal(got, v2HB) {
		t.Fatalf("default v2 heartbeat=%v", got)
	}
	if got := (Options{}).heartbeat(CodecV1{}); !bytes.Equal(got, DefaultHeartbeatFrame(CodecV1{})) {
		t.Fatalf("nil heartbeat option=%v", got)
	}
	custom := Options{HeartbeatFrame: func(Codec) []byte { return []byte("custom") }}
	if got := custom.heartbeat(CodecV1{}); string(got) != "custom" {
		t.Fatalf("custom heartbeat=%q", got)
	}

	fake := &negoFakeCodec{version: 3}
	customState := LockedStateForCodec[negoTestState](fake, custom, hooks)
	if customState.version != CodecVersion(3) || !customState.locked || string(customState.hb) != "custom" || customState.codec != fake {
		t.Fatalf("custom state=%+v", customState)
	}
	if LockedStateForCodec[negoTestState](CodecV1{}, Options{}, hooks) != hooks.V1 ||
		LockedStateForCodec[negoTestState](CodecV2{}, Options{}, hooks) != hooks.V2 {
		t.Fatal("builtin state not shared")
	}

	if ClassifyDecodeError(ErrMessageTooLarge) != ErrorClassTooLarge ||
		ClassifyDecodeError(ErrInvalidMessage) != ErrorClassMalformed {
		t.Fatal("ClassifyDecodeError mismatch")
	}
	if DecodeErrorClass(ErrMessageTooLarge, Options{}) != ErrorClassTooLarge {
		t.Fatal("DecodeErrorClass default mismatch")
	}
	customClass := Options{ClassifyError: func(error) ErrorClass { return ErrorClassTooLarge }}
	if DecodeErrorClass(ErrInvalidMessage, customClass) != ErrorClassTooLarge {
		t.Fatal("DecodeErrorClass custom mismatch")
	}

	if DecideMalformedFrame("default", 15) != true ||
		DecideMalformedFrame("default", DefaultMaxMalformedFrames) != false ||
		DecideMalformedFrame("lenient", 1<<30) != true ||
		DecideMalformedFrame("strict", 0) != false ||
		DecideMalformedFrame("", 0) != false ||
		DecideMalformedFrame("other", 0) != false {
		t.Fatal("DecideMalformedFrame mismatch")
	}
}

func TestConnStateLockAndEncode(t *testing.T) {
	hooks := negoTestHooks(nil)
	v1Frame := EncodeFrame(100, []byte("v1"))
	v2Frame, _ := CodecV2{}.EncodeFrame(100, []byte("v2"))
	if err := VersionMismatch(CodecVersionV2, CodecVersionV1); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("VersionMismatch err=%v", err)
	}

	// 非 auto：不锁状态直接返回。
	state := atomic.Pointer[negoTestState]{}
	state.Store(hooks.V1)
	var mu sync.Mutex
	if got := ConnLockedState(&state, &mu, uint8(ModeV1), hooks); got != hooks.V1 {
		t.Fatal("v1 LockedState mismatch")
	}
	if ConnOutboundVersion(&state, &mu, uint8(ModeV2), hooks) != CodecVersionV1 {
		t.Fatal("non-auto outboundVersion should use stored state")
	}

	// auto 已锁定：快速路径返回。
	autoState := atomic.Pointer[negoTestState]{}
	autoState.Store(hooks.V1)
	if got := ConnLockedState(&autoState, &mu, uint8(ModeAuto), hooks); got != hooks.V1 {
		t.Fatal("auto locked state mismatch")
	}

	// auto 未锁定：出站先发先锁 v2。
	autoUnlocked := atomic.Pointer[negoTestState]{}
	autoUnlocked.Store(hooks.Auto)
	if got := ConnLockedState(&autoUnlocked, &mu, uint8(ModeAuto), hooks); got != hooks.V2 {
		t.Fatal("auto outbound should lock v2")
	}
	if ConnOutboundVersion(&autoUnlocked, &mu, uint8(ModeAuto), hooks) != CodecVersionV2 {
		t.Fatal("auto outbound version mismatch")
	}

	// auto 并发出站锁定：等锁期间已被锁定必须保持既有锁定（double-check 分支）。
	autoRace := atomic.Pointer[negoTestState]{}
	autoRace.Store(hooks.Auto)
	mu.Lock()
	done := make(chan *negoTestState, 1)
	go func() { done <- ConnLockedState(&autoRace, &mu, uint8(ModeAuto), hooks) }()
	waitNegoStack(t, "ConnLockedState")
	autoRace.Store(hooks.V1)
	mu.Unlock()
	if got := <-done; got != hooks.V1 {
		t.Fatalf("auto race should keep queued lock, got %+v", got)
	}

	// encodeFrame / encodeJSONFrame 分支。
	enc := atomic.Pointer[negoTestState]{}
	enc.Store(hooks.V1)
	if frame, err := ConnEncodeFrame(&enc, &mu, uint8(ModeV1), hooks, PING, []byte("x")); err != nil || !bytes.Equal(frame, EncodeFrame(PING, []byte("x"))) {
		t.Fatalf("ConnEncodeFrame=%v err=%v", frame, err)
	}
	encV2 := atomic.Pointer[negoTestState]{}
	encV2.Store(hooks.V2)
	wantEncV2, _ := CodecV2{}.EncodeFrame(PING, []byte("x"))
	if frame, err := ConnEncodeFrame(&encV2, &mu, uint8(ModeV2), hooks, PING, []byte("x")); err != nil || !bytes.Equal(frame, wantEncV2) {
		t.Fatalf("ConnEncodeFrame v2 branch=%v err=%v", frame, err)
	}
	jsonPayload := map[string]any{"a": 1}
	wantJSON, _ := AppendJSON(nil, jsonPayload)
	for _, tc := range []struct {
		name   string
		mode   uint8
		locked *negoTestState
		codec  Codec
	}{
		{"v1", uint8(ModeV1), hooks.V1, CodecV1{}},
		{"v2", uint8(ModeV2), hooks.V2, CodecV2{}},
		{"auto-unlocked", uint8(ModeAuto), hooks.Auto, CodecV2{}},
		{"auto-locked-v1", uint8(ModeAuto), hooks.V1, CodecV1{}},
		{"auto-locked-v2", uint8(ModeAuto), hooks.V2, CodecV2{}},
	} {
		st := atomic.Pointer[negoTestState]{}
		st.Store(tc.locked)
		got, err := ConnEncodeJSONFrame(&st, &mu, tc.mode, hooks, SYS_MESSAGE, jsonPayload)
		if err != nil {
			t.Fatalf("%s encodeJSON err=%v", tc.name, err)
		}
		want, _ := tc.codec.EncodeFrame(SYS_MESSAGE, wantJSON)
		if !bytes.Equal(got, want) {
			t.Fatalf("%s encodeJSON got=%x want=%x", tc.name, got, want)
		}
	}
	st := atomic.Pointer[negoTestState]{}
	st.Store(hooks.Auto)
	if _, err := ConnEncodeJSONFrame(&st, &mu, uint8(ModeAuto), hooks, SYS_MESSAGE, make(chan int)); err == nil {
		t.Fatal("expected JSON error")
	}
	if (*st.Load()).locked {
		t.Fatal("JSON error must not lock auto state")
	}
	_ = v1Frame
	_ = v2Frame
}

func TestConnValidateOutboundAndDecodeWithCodec(t *testing.T) {
	hooks := negoTestHooks(nil)
	var mu sync.Mutex
	v1Frame := EncodeFrame(100, []byte("v1"))
	v2Frame, _ := CodecV2{}.EncodeFrame(100, []byte("v2"))

	// v1 直通。
	st := atomic.Pointer[negoTestState]{}
	st.Store(hooks.V1)
	if err := ConnValidateOutboundFrame(&st, &mu, uint8(ModeV1), hooks, []byte("raw")); err != nil {
		t.Fatalf("v1 validate err=%v", err)
	}
	// auto：畸形、v1 混用、v2 成功锁定。
	au := atomic.Pointer[negoTestState]{}
	au.Store(hooks.Auto)
	if err := ConnValidateOutboundFrame(&au, &mu, uint8(ModeAuto), hooks, []byte{'W', 'S', 2}); !errors.Is(err, ErrInvalidMessage) || (*au.Load()).locked {
		t.Fatalf("auto malformed err=%v locked=%v", err, (*au.Load()).locked)
	}
	if err := ConnValidateOutboundFrame(&au, &mu, uint8(ModeAuto), hooks, v1Frame); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("auto v1 outbound err=%v", err)
	}
	if err := ConnValidateOutboundFrame(&au, &mu, uint8(ModeAuto), hooks, v2Frame); err != nil || (*au.Load()).version != CodecVersionV2 {
		t.Fatalf("auto v2 outbound err=%v state=%+v", err, *au.Load())
	}
	// v2：成功/不匹配。
	vv2 := atomic.Pointer[negoTestState]{}
	vv2.Store(hooks.V2)
	if err := ConnValidateOutboundFrame(&vv2, &mu, uint8(ModeV2), hooks, v2Frame); err != nil {
		t.Fatalf("v2 validate err=%v", err)
	}
	if err := ConnValidateOutboundFrame(&vv2, &mu, uint8(ModeV2), hooks, v1Frame); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v2 mismatch err=%v", err)
	}

	// DecodeWithCodec 全分支。
	v1 := Codec(CodecV1{})
	if _, _, err := DecodeWithCodec(v1, []byte{0, 0, 1}, 0, false); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("short err=%v", err)
	}
	if _, _, err := DecodeWithCodec(v1, v1Frame, -1, false); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("negative max err=%v", err)
	}
	if _, _, err := DecodeWithCodec(v1, v1Frame, 3, false); !errors.Is(err, ErrInvalidMessage) || !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("small max err=%v", err)
	}
	if _, _, err := DecodeWithCodec(v1, []byte{0, 0, 0, 0}, 0, false); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("type zero err=%v", err)
	}
	if _, _, err := DecodeWithCodec(v1, v1Frame, 4, false); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("over max err=%v", err)
	}
	legacyFrame := EncodeFrame(LegacySYSMessage, []byte("p"))
	if typ, payload, err := DecodeWithCodec(v1, legacyFrame, 0, true); err != nil || typ != SYS_MESSAGE || string(payload) != "p" {
		t.Fatalf("legacy decode=(%d,%q,%v)", typ, payload, err)
	}
	if typ, _, err := DecodeWithCodec(v1, legacyFrame, 0, false); err != nil || typ != LegacySYSMessage {
		t.Fatalf("non legacy decode=(%d,%v)", typ, err)
	}
	v2 := Codec(CodecV2{})
	if _, _, err := DecodeWithCodec(v2, v2Frame[:7], 0, false); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v2 short err=%v", err)
	}
	if _, _, err := DecodeWithCodec(v2, v2Frame, 7, false); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("v2 small max err=%v", err)
	}
	if _, _, err := DecodeWithCodec(v2, v2Frame, 8, false); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("v2 over max err=%v", err)
	}
}

func TestConnLockAutoInboundAndDecodeUnlockedAuto(t *testing.T) {
	hooks := negoTestHooks(nil)
	var mu sync.Mutex
	opts := Options{MapLegacyType7ToSYS: true}
	v1Legacy := EncodeFrame(LegacySYSMessage, []byte("p"))

	// 正常锁定 v1 并映射 legacy。
	st := atomic.Pointer[negoTestState]{}
	st.Store(hooks.Auto)
	typ, payload, protoErr, err := ConnDecodeUnlockedAuto(&st, &mu, CodecV1{}, v1Legacy, 0, opts, hooks)
	if err != nil || protoErr || typ != SYS_MESSAGE || string(payload) != "p" || (*st.Load()).version != CodecVersionV1 {
		t.Fatalf("unlocked auto v1=(%d,%q,%v,%v) state=%+v", typ, payload, protoErr, err, *st.Load())
	}
	// 解码失败不锁定。
	stErr := atomic.Pointer[negoTestState]{}
	stErr.Store(hooks.Auto)
	if _, _, protoErr, err := ConnDecodeUnlockedAuto(&stErr, &mu, CodecV2{}, []byte{1}, 0, opts, hooks); !protoErr || !errors.Is(err, ErrInvalidMessage) || (*stErr.Load()).locked {
		t.Fatalf("unlocked auto decode err protoErr=%v err=%v state=%+v", protoErr, err, *stErr.Load())
	}
	// 已锁定：LockAutoInbound 直接返回，不覆盖。
	stLocked := atomic.Pointer[negoTestState]{}
	stLocked.Store(hooks.V2)
	ConnLockAutoInbound(&stLocked, &mu, CodecV1{}, opts, hooks)
	if (*stLocked.Load()).version != CodecVersionV2 {
		t.Fatal("locked state overwritten")
	}
	// 并发锁定为不同版本：DecodeUnlockedAuto 返回版本混用。
	raceState := atomic.Pointer[negoTestState]{}
	raceState.Store(hooks.Auto)
	v1Payload := EncodeFrame(PING, []byte("x"))
	mu.Lock()
	raceDone := make(chan struct {
		protoErr bool
		err      error
	}, 1)
	go func() {
		_, _, protoErr, err := ConnDecodeUnlockedAuto(&raceState, &mu, CodecV1{}, v1Payload, 0, opts, hooks)
		raceDone <- struct {
			protoErr bool
			err      error
		}{protoErr, err}
	}()
	waitNegoStack(t, "ConnLockAutoInbound")
	raceState.Store(hooks.V2)
	mu.Unlock()
	got := <-raceDone
	if !got.protoErr || !errors.Is(got.err, ErrInvalidMessage) {
		t.Fatalf("auto lock race protoErr=%v err=%v", got.protoErr, got.err)
	}
}

func TestConnDecodeInboundAllModes(t *testing.T) {
	hooks := negoTestHooks(nil)
	var mu sync.Mutex
	opts := Options{MapLegacyType7ToSYS: true}
	v1Frame := EncodeFrame(100, []byte("v1"))
	v2Frame, _ := CodecV2{}.EncodeFrame(100, []byte("v2"))

	// 显式 v1：成功/legacy/错误 protocolErr=false。
	v1 := atomic.Pointer[negoTestState]{}
	v1.Store(hooks.V1)
	if typ, payload, protoErr, err := ConnDecodeInbound(&v1, &mu, uint8(ModeV1), opts, EncodeFrame(LegacySYSMessage, []byte("l")), 0, hooks); err != nil || protoErr || typ != SYS_MESSAGE || string(payload) != "l" {
		t.Fatalf("v1 legacy decode=(%d,%q,%v,%v)", typ, payload, protoErr, err)
	}
	if _, _, protoErr, err := ConnDecodeInbound(&v1, &mu, uint8(ModeV1), opts, []byte{0, 0, 0, 0}, 0, hooks); protoErr || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v1 decode error protoErr=%v err=%v", protoErr, err)
	}

	// auto 未解锁：首帧 v2 锁定、首帧 detect 失败不锁定、首帧 v1 锁定。
	auto := atomic.Pointer[negoTestState]{}
	auto.Store(hooks.Auto)
	if typ, payload, protoErr, err := ConnDecodeInbound(&auto, &mu, uint8(ModeAuto), opts, v2Frame, 0, hooks); err != nil || protoErr || typ != 100 || string(payload) != "v2" || (*auto.Load()).version != CodecVersionV2 {
		t.Fatalf("auto first v2=(%d,%q,%v,%v) state=%+v", typ, payload, protoErr, err, *auto.Load())
	}
	autoBad := atomic.Pointer[negoTestState]{}
	autoBad.Store(hooks.Auto)
	if _, _, protoErr, err := ConnDecodeInbound(&autoBad, &mu, uint8(ModeAuto), opts, []byte{'W', 'S', 2}, 0, hooks); !protoErr || !errors.Is(err, ErrInvalidMessage) || (*autoBad.Load()).locked {
		t.Fatalf("auto malformed protoErr=%v err=%v locked=%v", protoErr, err, (*autoBad.Load()).locked)
	}
	autoV1 := atomic.Pointer[negoTestState]{}
	autoV1.Store(hooks.Auto)
	if _, _, protoErr, err := ConnDecodeInbound(&autoV1, &mu, uint8(ModeAuto), opts, v1Frame, 0, hooks); err != nil || protoErr || (*autoV1.Load()).version != CodecVersionV1 {
		t.Fatalf("auto first v1 protoErr=%v err=%v state=%+v", protoErr, err, *autoV1.Load())
	}

	// auto 锁定 v2 快速路径：成功、解码失败+detect失败、解码失败+版本混用、解码失败+同版本错误。
	autoV2 := atomic.Pointer[negoTestState]{}
	autoV2.Store(hooks.V2)
	if typ, payload, protoErr, err := ConnDecodeInbound(&autoV2, &mu, uint8(ModeAuto), opts, v2Frame, 0, hooks); err != nil || protoErr || typ != 100 || string(payload) != "v2" {
		t.Fatalf("auto locked v2=(%d,%q,%v,%v)", typ, payload, protoErr, err)
	}
	if _, _, protoErr, err := ConnDecodeInbound(&autoV2, &mu, uint8(ModeAuto), opts, []byte{'W', 'S', 2}, 0, hooks); !protoErr || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("auto locked short protoErr=%v err=%v", protoErr, err)
	}
	if _, _, protoErr, err := ConnDecodeInbound(&autoV2, &mu, uint8(ModeAuto), opts, v1Frame, 0, hooks); !protoErr || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("auto locked v1 mismatch protoErr=%v err=%v", protoErr, err)
	}
	if _, _, protoErr, err := ConnDecodeInbound(&autoV2, &mu, uint8(ModeAuto), opts, v2Frame, 1, hooks); !protoErr || !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("auto locked oversize protoErr=%v err=%v", protoErr, err)
	}

	// auto 锁定 v1：走 detect 后按锁定版本解码，覆盖 legacy 映射与混用。
	autoLockedV1 := atomic.Pointer[negoTestState]{}
	autoLockedV1.Store(hooks.V1)
	if typ, _, protoErr, err := ConnDecodeInbound(&autoLockedV1, &mu, uint8(ModeAuto), opts, EncodeFrame(LegacySYSMessage, []byte("l")), 0, hooks); err != nil || protoErr || typ != SYS_MESSAGE {
		t.Fatalf("auto locked v1 legacy=(%d,%v,%v)", typ, protoErr, err)
	}
	if _, _, protoErr, err := ConnDecodeInbound(&autoLockedV1, &mu, uint8(ModeAuto), opts, v2Frame, 0, hooks); !protoErr || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("auto locked v1 mismatch protoErr=%v err=%v", protoErr, err)
	}
	if _, _, protoErr, err := ConnDecodeInbound(&autoLockedV1, &mu, uint8(ModeAuto), opts, []byte{1, 2}, 0, hooks); !protoErr || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("auto locked v1 detect err protoErr=%v err=%v", protoErr, err)
	}
	if _, _, protoErr, err := ConnDecodeInbound(&autoLockedV1, &mu, uint8(ModeAuto), opts, v1Frame, 1, hooks); !protoErr || !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("auto locked v1 oversize protoErr=%v err=%v", protoErr, err)
	}

	// auto 锁定未知版本：DetectCodec 只能识别 v1/v2，按版本混用拒绝。
	unknown := &negoFakeCodec{version: 5}
	unknownState := atomic.Pointer[negoTestState]{}
	unknownState.Store(&negoTestState{codec: unknown, version: CodecVersion(5), locked: true})
	if _, _, protoErr, err := ConnDecodeInbound(&unknownState, &mu, uint8(ModeAuto), opts, EncodeFrame(PING, []byte("u")), 0, hooks); !protoErr || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("auto unknown version protoErr=%v err=%v", protoErr, err)
	}

	// 显式 v2：成功、不匹配（detect 版本不同）、同版本解码错误、detect 错误。
	v2 := atomic.Pointer[negoTestState]{}
	v2.Store(hooks.V2)
	if typ, payload, protoErr, err := ConnDecodeInbound(&v2, &mu, uint8(ModeV2), opts, v2Frame, 0, hooks); err != nil || protoErr || typ != 100 || string(payload) != "v2" {
		t.Fatalf("v2 decode=(%d,%q,%v,%v)", typ, payload, protoErr, err)
	}
	if _, _, protoErr, err := ConnDecodeInbound(&v2, &mu, uint8(ModeV2), opts, v1Frame, 0, hooks); !protoErr || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v2 mismatch protoErr=%v err=%v", protoErr, err)
	}
	if _, _, protoErr, err := ConnDecodeInbound(&v2, &mu, uint8(ModeV2), opts, []byte{'W', 'S', 2, 0, 0, 0, 0, 0}, 0, hooks); !protoErr || !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("v2 same-version decode err protoErr=%v err=%v", protoErr, err)
	}
	if _, _, protoErr, err := ConnDecodeInbound(&v2, &mu, uint8(ModeV2), opts, []byte{'W', 'S', 9, 0, 0, 0, 0, 0}, 0, hooks); !protoErr || !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("v2 detect err protoErr=%v err=%v", protoErr, err)
	}
}
