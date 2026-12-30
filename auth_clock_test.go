package ws

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/clock"
)

func TestAuthReadDeadlineClockBoundary(t *testing.T) {
	// 真实 clock：逻辑截止直接作为 socket 读截止。
	realClient := covNewClient(9001, nil, nil)
	deadline := time.Now().Add(time.Second)
	realClient.setAuthDeadline(deadline)
	if got := realClient.authReadDeadline(); !got.Equal(deadline) {
		t.Fatalf("real authReadDeadline = %v, want %v", got, deadline)
	}

	// Fake clock：剩余逻辑时间投影到真实墙钟，避免把 1970 时间传给 net.Conn。
	fake := clock.NewFake(time.Unix(100, 0))
	srv := newHBIndexServer(t, "legacy", 0, 1000, 5, 10, fake)
	fakeClient := NewWebSocketClient(9002, "fake", "/", PC_WEB, nil, srv)
	fakeClient.setAuthDeadline(fake.Now().Add(2 * time.Second))
	got := fakeClient.authReadDeadline()
	nowReal := time.Now()
	if got.Before(nowReal.Add(time.Second)) || got.After(nowReal.Add(3*time.Second)) {
		t.Fatalf("fake authReadDeadline = %v, want about now+2s (%v)", got, nowReal)
	}

	// 逻辑截止已过期：返回过去时间而非未来假时间。
	fakeClient.setAuthDeadline(fake.Now().Add(-time.Second))
	if got := fakeClient.authReadDeadline(); got.After(time.Now()) {
		t.Fatalf("expired fake authReadDeadline = %v, want past", got)
	}

	// 零值 Fake（零时间起点）不得导致 ensureAuthDeadline 自旋/误判。
	zeroFake := &clock.Fake{}
	zSrv := newHBIndexServer(t, "legacy", 0, 1000, 5, 10, zeroFake)
	zeroClient := NewWebSocketClient(9003, "zero", "/", PC_WEB, nil, zSrv)
	first := zeroClient.ensureAuthDeadline()
	second := zeroClient.ensureAuthDeadline()
	if first.IsZero() || !first.Equal(second) {
		t.Fatalf("zero fake deadline first=%v second=%v", first, second)
	}
	if zeroClient.authDeadlineExceeded() {
		t.Fatal("zero fake deadline should not be exceeded initially")
	}
	zeroFake.Advance(defaultAuthTimeout + time.Second)
	if !zeroClient.authDeadlineExceeded() {
		t.Fatal("zero fake deadline should be exceeded after advance")
	}

	// 无 Server/无单调投影时仍使用 atomic.Pointer fallback 判定。
	manual := &Client{}
	manual.setAuthDeadline(time.Now().Add(time.Minute))
	if manual.authDeadlineExceeded() {
		t.Fatal("future manual deadline should not be exceeded")
	}
	manual.setAuthDeadline(time.Now().Add(-time.Second))
	if !manual.authDeadlineExceeded() {
		t.Fatal("past manual deadline should be exceeded")
	}
}

func TestInvokeAuthUsesInstanceClockTimer(t *testing.T) {
	fake := clock.NewFake(time.Unix(1000, 0))
	srv := newHBIndexServer(t, "legacy", 0, 1000, 5, 10, fake)
	started := make(chan struct{})
	gate := make(chan struct{})
	srv.OnAuth = func(_ *Client, _ *[]byte) error {
		close(started)
		<-gate
		return nil
	}
	client := NewWebSocketClient(9010, "auth", "/", PC_WEB, nil, srv)
	result := make(chan [2]error, 1)
	go func() {
		cbErr, panicErr := client.invokeAuth(srv, nil)
		result <- [2]error{cbErr, panicErr}
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("OnAuth did not start")
	}
	fake.Advance(defaultAuthTimeout + time.Second)
	select {
	case res := <-result:
		if !errors.Is(res[0], context.DeadlineExceeded) {
			t.Fatalf("invokeAuth err = %v panic=%v fakeNow=%v", res[0], res[1], fake.Now())
		}
	case <-time.After(time.Second):
		t.Fatal("invokeAuth did not time out on fake clock advance")
	}
	close(gate)
	deadline := time.Now().Add(time.Second)
	for srv.authResidual.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("auth residual did not drain after callback release")
		}
		time.Sleep(time.Millisecond)
	}
}
