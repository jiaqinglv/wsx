package ws

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func startFixF8RootLimitServer(t *testing.T, policy string, handled chan<- []byte) (*Server, chan *Client, chan EventError) {
	t.Helper()
	cfg := covValidConfig()
	cfg.AllowAllOrigins = true
	cfg.ProtocolVersion = "auto"
	cfg.MaxMessageSize = 32
	cfg.MalformedFramePolicy = policy
	cfg.AuthTimeoutSeconds = 5
	cfg.DefaultAcceptAuth = true
	cfg.IdleTimeout = 10
	clientCh := make(chan *Client, 1)
	errCh := make(chan EventError, 8)
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), func(s *Server) {
		s.SetOnBinaryMessage(func(_ uint32, _ *Client, message *[]byte) error {
			if message != nil {
				handled <- append([]byte(nil), (*message)...)
			}
			return nil
		})
	}, func(_ *http.Request, c *Client) error {
		c.OnError = func(et EventError, _ error) {
			errCh <- et
		}
		clientCh <- c
		return nil
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	return srv, clientCh, errCh
}

func TestF8RootLenientOverLimitFrameContinues(t *testing.T) {
	for _, policy := range []string{"default", "lenient"} {
		t.Run(policy, func(t *testing.T) {
			handled := make(chan []byte, 4)
			srv, clientCh, errCh := startFixF8RootLimitServer(t, policy, handled)
			conn, _, err := websocket.DefaultDialer.Dial("ws://"+srv.Addr()+"/", nil)
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			defer conn.Close()
			client := <-clientCh
			if err := conn.WriteMessage(websocket.BinaryMessage, covFrame(AUTH, []byte(`{}`))); err != nil {
				t.Fatalf("send auth: %v", err)
			}
			waitForCondition(t, 2*time.Second, client.IsAuthenticated, "client not authenticated")

			over := covFrame(100, make([]byte, 29)) // 4+29=33 > MaxMessageSize(32)，但在读上限余量内
			if len(over) != 33 {
				t.Fatalf("over frame len = %d, want 33", len(over))
			}
			if err := conn.WriteMessage(websocket.BinaryMessage, over); err != nil {
				t.Fatalf("write over-limit frame: %v", err)
			}
			select {
			case et := <-errCh:
				if et != MESSAGE_TOO_LARGE {
					t.Fatalf("over-limit event = %v, want MESSAGE_TOO_LARGE", et)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("over-limit frame not reported")
			}
			if err := conn.WriteMessage(websocket.BinaryMessage, covFrame(100, []byte("ok"))); err != nil {
				t.Fatalf("write valid frame after over-limit: %v", err)
			}
			select {
			case got := <-handled:
				if string(got) != "ok" {
					t.Fatalf("handled payload = %q, want ok", got)
				}
			case et := <-errCh:
				t.Fatalf("unexpected error after valid frame: %v status=%v", et, client.GetStatus())
			case <-time.After(2 * time.Second):
				t.Fatalf("valid frame after over-limit frame was not handled: status=%v stats=%+v", client.GetStatus(), client.Stats())
			}
			if got := client.GetStatus(); got != CONNECTED {
				t.Fatalf("client status = %v, want CONNECTED", got)
			}
			if client.Stats().MalformedFrames != 1 {
				t.Fatalf("malformed frames = %d, want 1", client.Stats().MalformedFrames)
			}
		})
	}
}

func TestF8RootStrictOverLimitFrameCloses(t *testing.T) {
	handled := make(chan []byte, 4)
	srv, clientCh, errCh := startFixF8RootLimitServer(t, "strict", handled)
	conn, _, err := websocket.DefaultDialer.Dial("ws://"+srv.Addr()+"/", nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	client := <-clientCh
	if err := conn.WriteMessage(websocket.BinaryMessage, covFrame(AUTH, []byte(`{}`))); err != nil {
		t.Fatalf("send auth: %v", err)
	}
	waitForCondition(t, 2*time.Second, client.IsAuthenticated, "client not authenticated")

	over := covFrame(100, make([]byte, 29))
	if err := conn.WriteMessage(websocket.BinaryMessage, over); err != nil {
		t.Fatalf("write over-limit frame: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool { return client.GetStatus() == CLOSED }, "strict over-limit client not closed")
	select {
	case et := <-errCh:
		if et != MESSAGE_TOO_LARGE {
			t.Fatalf("strict over-limit event = %v, want MESSAGE_TOO_LARGE", et)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("strict over-limit read error not reported")
	}
	if len(handled) != 0 {
		t.Fatalf("strict over-limit frame reached handler: %q", <-handled)
	}
	if client.Stats().MalformedFrames != 0 {
		t.Fatalf("strict malformed frames = %d, want 0", client.Stats().MalformedFrames)
	}
}
