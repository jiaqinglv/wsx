package ws

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/apierror"
	"github.com/jiaqinglv/wsx/internal/clock"
)

func newUnauthControlPolicyServer(t *testing.T, policy string, fake *clock.Fake) *Server {
	t.Helper()
	srv := newHBIndexServer(t, "legacy", 0, 1000, 5, 10, fake)
	cfg := srv.configSnapshot().Clone()
	cfg.AuthTimeoutSeconds = 10
	cfg.UnauthControlFramePolicy = policy
	srv.cfg = cfg
	srv.config = cfg.Clone()
	return srv
}

func TestUnauthControlFramePolicyErrorCodeStable(t *testing.T) {
	if apierror.ConfigErrorCodeUnauthControlFramePolicy != 1045 {
		t.Fatalf("ConfigErrorCodeUnauthControlFramePolicy = %d, want 1045", apierror.ConfigErrorCodeUnauthControlFramePolicy)
	}
}

func TestUnauthControlFramePolicyDefaultsReject(t *testing.T) {
	for _, policy := range []string{"", "reject"} {
		t.Run("policy="+policy, func(t *testing.T) {
			for _, tc := range []struct {
				name string
				typ  ClientMessageType
			}{
				{"HEARTBEAT", HEARTBEAT},
				{"PING", PING},
				{"PONG", PONG},
				{"RES_CONNECT", RES_CONNECT},
				{"SYS_MESSAGE", SYS_MESSAGE},
				{"CUSTOM", ClientMessageType(99)},
			} {
				fake := clock.NewFake(time.Unix(2000, 0))
				srv := newUnauthControlPolicyServer(t, policy, fake)
				c := covNewClient(9801, nil, srv)
				var pingCalls, pongCalls, hbCalls int
				c.OnPing = func(*[]byte) error { pingCalls++; return nil }
				c.OnPong = func(*[]byte) error { pongCalls++; return nil }
				c.OnHeartbeat = func(*[]byte) error { hbCalls++; return nil }
				c.setAuthDeadline(fake.Now().Add(5 * time.Second))
				before := c.ensureAuthDeadline()
				fake.Advance(time.Second)
				if c.handleMessageWithScope(websocket.BinaryMessage, covFrame(tc.typ, []byte("x")), nil, nil) {
					t.Fatalf("policy %q %s should be rejected while unauthenticated", policy, tc.name)
				}
				if c.GetStatus() != CLOSED {
					t.Fatalf("policy %q %s client status = %v, want CLOSED", policy, tc.name, c.GetStatus())
				}
				if pingCalls != 0 || pongCalls != 0 || hbCalls != 0 {
					t.Fatalf("policy %q %s callbacks = ping:%d pong:%d hb:%d, want 0", policy, tc.name, pingCalls, pongCalls, hbCalls)
				}
				if !c.ensureAuthDeadline().Equal(before) {
					t.Fatalf("policy %q %s changed auth deadline: before=%v after=%v", policy, tc.name, before, c.ensureAuthDeadline())
				}
			}

			// 已认证连接不受该策略影响，默认 policy 下 PING/PONG 仍正常处理。
			fake := clock.NewFake(time.Unix(2000, 0))
			srv := newUnauthControlPolicyServer(t, policy, fake)
			auth := covNewClient(9802, nil, srv)
			auth.SetAuth(true)
			pingCallbacks := 0
			auth.OnPing = func(*[]byte) error { pingCallbacks++; return nil }
			if !auth.handleMessageWithScope(websocket.BinaryMessage, covFrame(PING, []byte("p")), nil, nil) {
				t.Fatalf("policy %q authenticated PING should continue", policy)
			}
			if auth.GetStatus() == CLOSED || pingCallbacks != 1 {
				t.Fatalf("policy %q authenticated PING status=%v callbacks=%d", policy, auth.GetStatus(), pingCallbacks)
			}
		})
	}
}

func TestUnauthControlFramePolicyAllowPingPong(t *testing.T) {
	fake := clock.NewFake(time.Unix(3000, 0))
	srv := newUnauthControlPolicyServer(t, "allow_ping_pong", fake)
	c := covNewClient(9810, nil, srv)
	var gotPing, gotPong []byte
	c.OnPing = func(message *[]byte) error {
		gotPing = append([]byte(nil), (*message)...)
		return nil
	}
	c.OnPong = func(message *[]byte) error {
		gotPong = append([]byte(nil), (*message)...)
		return nil
	}
	c.setAuthDeadline(fake.Now().Add(5 * time.Second))
	before := c.ensureAuthDeadline()
	oldHeartbeat := c.GetHeartbeatTime()
	fake.Advance(2 * time.Second)

	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(PING, []byte("ping-data")), nil, nil) {
		t.Fatal("allow_ping_pong unauth PING should continue")
	}
	if c.GetStatus() == CLOSED {
		t.Fatal("allow_ping_pong unauth PING should not close client")
	}
	if string(gotPing) != "ping-data" {
		t.Fatalf("OnPing payload = %q, want ping-data", gotPing)
	}
	if !c.GetHeartbeatTime().After(oldHeartbeat) {
		t.Fatalf("unauth PING should update heartbeat: old=%v now=%v", oldHeartbeat, c.GetHeartbeatTime())
	}
	if !c.ensureAuthDeadline().Equal(before) {
		t.Fatalf("unauth PING extended auth deadline: before=%v after=%v", before, c.ensureAuthDeadline())
	}

	if !c.handleMessageWithScope(websocket.BinaryMessage, covFrame(PONG, []byte("pong-data")), nil, nil) {
		t.Fatal("allow_ping_pong unauth PONG should continue")
	}
	if c.GetStatus() == CLOSED {
		t.Fatal("allow_ping_pong unauth PONG should not close client")
	}
	if string(gotPong) != "pong-data" {
		t.Fatalf("OnPong payload = %q, want pong-data", gotPong)
	}
	if !c.ensureAuthDeadline().Equal(before) {
		t.Fatalf("unauth PONG extended auth deadline: before=%v after=%v", before, c.ensureAuthDeadline())
	}

	// HEARTBEAT、其它二进制类型与文本帧在允许策略下仍按默认拒绝/关闭。
	for _, tc := range []struct {
		name string
		typ  ClientMessageType
	}{
		{"HEARTBEAT", HEARTBEAT},
		{"RES_CONNECT", RES_CONNECT},
		{"SYS_MESSAGE", SYS_MESSAGE},
		{"CUSTOM", ClientMessageType(99)},
	} {
		other := covNewClient(9811, nil, srv)
		hbCalls := 0
		other.OnHeartbeat = func(*[]byte) error { hbCalls++; return nil }
		other.OnReConnect = func(*[]byte) error { return nil }
		if other.handleMessageWithScope(websocket.BinaryMessage, covFrame(tc.typ, []byte("x")), nil, nil) {
			t.Fatalf("allow_ping_pong unauth %s should be rejected", tc.name)
		}
		if other.GetStatus() != CLOSED {
			t.Fatalf("allow_ping_pong unauth %s status = %v, want CLOSED", tc.name, other.GetStatus())
		}
		if hbCalls != 0 {
			t.Fatalf("allow_ping_pong unauth %s invoked heartbeat callback", tc.name)
		}
	}
	textClient := covNewClient(9812, nil, srv)
	if textClient.handleMessageWithScope(websocket.TextMessage, []byte(`{}`), nil, nil) {
		t.Fatal("allow_ping_pong unauth text should be rejected")
	}
	if textClient.GetStatus() != CLOSED {
		t.Fatalf("allow_ping_pong unauth text status = %v, want CLOSED", textClient.GetStatus())
	}

	// AUTH 仍放行，认证后 HEARTBEAT/PING/PONG 行为保持不变。
	authSrv := covManualServer()
	authSrv.config = &WSConfig{Addr: "x", AuthTimeoutSeconds: 10, UnauthControlFramePolicy: "allow_ping_pong"}
	authSrv.cfg = nil
	authSrv.OnAuth = func(c *Client, _ *[]byte) error { c.SetAuth(true); return nil }
	auth := covNewClient(9813, nil, authSrv)
	hbCalls := 0
	pingCalls := 0
	pongCalls := 0
	auth.OnHeartbeat = func(*[]byte) error { hbCalls++; return nil }
	auth.OnPing = func(*[]byte) error { pingCalls++; return nil }
	auth.OnPong = func(*[]byte) error { pongCalls++; return nil }
	if !auth.handleMessageWithScope(websocket.BinaryMessage, covFrame(AUTH, []byte(`{"id":1}`)), nil, nil) {
		t.Fatal("allow_ping_pong AUTH should succeed")
	}
	if !auth.IsAuthenticated() {
		t.Fatal("AUTH should authenticate client")
	}
	if !auth.handleMessageWithScope(websocket.BinaryMessage, covFrame(HEARTBEAT, []byte("hb")), nil, nil) {
		t.Fatal("authenticated HEARTBEAT should continue")
	}
	if !auth.handleMessageWithScope(websocket.BinaryMessage, covFrame(PING, []byte("p")), nil, nil) ||
		!auth.handleMessageWithScope(websocket.BinaryMessage, covFrame(PONG, []byte("q")), nil, nil) {
		t.Fatal("authenticated PING/PONG should continue")
	}
	if hbCalls != 1 || pingCalls != 1 || pongCalls != 1 {
		t.Fatalf("authenticated callbacks = hb:%d ping:%d pong:%d, want 1 each", hbCalls, pingCalls, pongCalls)
	}
}

func TestUnauthControlFramePolicyAllowPingPongReadDeadline(t *testing.T) {
	cc, peer, cleanup := covWSPair(t)
	defer cleanup()
	cfg := &WSConfig{IdleTimeout: 10, AuthTimeoutSeconds: 1, UnauthControlFramePolicy: "allow_ping_pong"}
	srv := covServer()
	srv.config = cfg
	srv.logger = covDiscardLogger()
	c := covNewClient(9820, cc, srv)
	var pingCalls, pongCalls atomic.Int32
	c.OnPing = func(*[]byte) error { pingCalls.Add(1); return nil }
	c.OnPong = func(*[]byte) error { pongCalls.Add(1); return nil }
	deadline := time.Now().Add(300 * time.Millisecond)
	c.setAuthDeadline(deadline)
	done := make(chan struct{})
	go func() {
		c.reciveData()
		close(done)
	}()
	start := time.Now()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			elapsed := time.Since(start)
			if elapsed > 1500*time.Millisecond {
				t.Fatalf("unauth control frame extended read deadline: %v", elapsed)
			}
			if pingCalls.Load() == 0 || pongCalls.Load() == 0 {
				t.Fatalf("unauth PING/PONG callbacks = ping:%d pong:%d, want non-zero", pingCalls.Load(), pongCalls.Load())
			}
			if !c.ensureAuthDeadline().Equal(deadline) {
				t.Fatalf("auth deadline changed: want %v got %v", deadline, c.ensureAuthDeadline())
			}
			return
		case <-ticker.C:
			if time.Since(start) > 3*time.Second {
				t.Fatal("unauth reciveData did not exit under absolute auth read deadline")
			}
			_ = peer.WriteMessage(websocket.BinaryMessage, covFrame(PING, []byte("p")))
			_ = peer.WriteMessage(websocket.BinaryMessage, covFrame(PONG, []byte("q")))
		}
	}
}
