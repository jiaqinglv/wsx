package connect

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func newFixF8ConnectLimitClient(t *testing.T, policy string, binaryCh chan<- string, errCh chan<- error) (*ClientConnect, *websocket.Conn) {
	t.Helper()
	ts := newTestWSServer(t, nil)
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl: ts.wsURL,
		// auto 首帧嗅探 v1 后按共享协议解码与畸形策略处理；超限帧仍属协议级错误，
		// default/lenient 策略继续，与根包 default 阈值 16/lenient 放行一致。
		ProtocolVersion:      "auto",
		MaxMessageSize:       8, // 4 字节头 + 4 字节 payload
		MalformedFramePolicy: policy,
		HeartbeatTime:        time.Hour,
	}, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	c.OnBinaryMessage = func(_ uint32, _ *ClientConnect, message *[]byte) error {
		if message != nil {
			binaryCh <- string(*message)
		}
		return nil
	}
	c.OnError = func(et ws.EventError, err error) {
		if et == ws.MESSAGE_TOO_LARGE || et == ws.WS_READ_MESSAGE_ERROR {
			errCh <- err
		}
	}
	c.rwMutex.Lock()
	c.authReady = true
	c.rwMutex.Unlock()
	c.Listen()
	select {
	case serverConn := <-ts.newConn:
		return c, serverConn
	case <-time.After(2 * time.Second):
		t.Fatal("server conn not ready")
		return nil, nil
	}
}

func TestF8ConnectLenientOverLimitFrameContinues(t *testing.T) {
	for _, policy := range []string{"default", "lenient"} {
		t.Run(policy, func(t *testing.T) {
			binaryCh := make(chan string, 4)
			errCh := make(chan error, 4)
			c, serverConn := newFixF8ConnectLimitClient(t, policy, binaryCh, errCh)
			over := connectCovRawFrame(connectBinaryType, []byte("12345")) // 9 > 8
			if len(over) != 9 {
				t.Fatalf("over frame len = %d, want 9", len(over))
			}
			if err := serverConn.WriteMessage(websocket.BinaryMessage, over); err != nil {
				t.Fatalf("write over-limit frame: %v", err)
			}
			select {
			case err := <-errCh:
				if !errors.Is(err, ws.ErrMessageTooLarge) {
					t.Fatalf("over-limit err = %v, want ErrMessageTooLarge", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("over-limit frame not reported")
			}
			valid := connectCovRawFrame(connectBinaryType, []byte("1234")) // 8 == limit
			if err := serverConn.WriteMessage(websocket.BinaryMessage, valid); err != nil {
				t.Fatalf("write valid frame after over-limit: %v", err)
			}
			select {
			case got := <-binaryCh:
				if got != "1234" {
					t.Fatalf("payload = %q, want 1234", got)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("valid frame after over-limit was not delivered")
			}
			if got := c.GetStatus(); got != ws.CONNECTED {
				t.Fatalf("client status = %v, want CONNECTED", got)
			}
		})
	}
}

func TestF8ConnectStrictOverLimitFrameCloses(t *testing.T) {
	binaryCh := make(chan string, 4)
	errCh := make(chan error, 4)
	c, serverConn := newFixF8ConnectLimitClient(t, "strict", binaryCh, errCh)
	over := connectCovRawFrame(connectBinaryType, []byte("12345"))
	if err := serverConn.WriteMessage(websocket.BinaryMessage, over); err != nil {
		t.Fatalf("write over-limit frame: %v", err)
	}
	select {
	case err := <-errCh:
		if !errors.Is(err, websocket.ErrReadLimit) {
			t.Fatalf("strict over-limit err = %v, want ErrReadLimit", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("strict over-limit read error not reported")
	}
	waitFor(t, 2*time.Second, func() bool { return c.GetStatus() == ws.CLOSED }, "strict over-limit client not closed")
	if len(binaryCh) != 0 {
		t.Fatalf("strict over-limit frame reached callback: %q", <-binaryCh)
	}
}
