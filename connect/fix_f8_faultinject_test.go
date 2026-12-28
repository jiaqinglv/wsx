//go:build ws_faultinject

package connect

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

func TestF8FaultInjectConnectStrictOverLimitClosePoints(t *testing.T) {
	var stateHits, closeHits atomic.Int32
	unregisterState := faultpoint.Register(faultpoint.PointStateTransition, func() { stateHits.Add(1) })
	unregisterClose := faultpoint.Register(faultpoint.PointClose, func() { closeHits.Add(1) })
	defer unregisterState()
	defer unregisterClose()

	ts := newTestWSServer(t, nil)
	c, err := NewWebSocketClientWithContext(context.Background(), &ClientConfig{
		ConnectUrl:           ts.wsURL,
		ProtocolVersion:      "v1",
		MaxMessageSize:       8,
		MalformedFramePolicy: "strict",
		HeartbeatTime:        time.Hour,
	}, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	c.rwMutex.Lock()
	c.authReady = true
	c.rwMutex.Unlock()
	c.Listen()
	select {
	case serverConn := <-ts.newConn:
		if err := serverConn.WriteMessage(websocket.BinaryMessage, connectCovRawFrame(connectBinaryType, []byte("12345"))); err != nil {
			t.Fatalf("write over-limit frame: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server conn not ready")
	}
	waitFor(t, 2*time.Second, func() bool { return c.GetStatus() == ws.CLOSED }, "strict over-limit client not closed")
	waitFor(t, 2*time.Second, func() bool {
		return stateHits.Load() > 0 && closeHits.Load() > 0
	}, "strict over-limit close faultpoints not triggered")
}
