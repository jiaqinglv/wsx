package connect

import (
	"errors"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func TestFixP03EncodeJSONFrameAllocations(t *testing.T) {
	p := newConnectProtocol("v1", false)
	payload := map[string]string{"k": "v"}
	// Warm up lazy state; 1 allocation (final frame slice) expected on fast path.
	if _, err := p.encodeJSONFrame(ws.ClientMessageType(100), payload); err != nil {
		t.Fatalf("encodeJSONFrame failed: %v", err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		frame, err := p.encodeJSONFrame(ws.ClientMessageType(100), payload)
		if err != nil || len(frame) != 13 {
			t.Fatalf("encodeJSONFrame frame=%v err=%v", frame, err)
		}
	})
	if allocs > 2 {
		t.Fatalf("encodeJSONFrame allocs = %v, want <= 2", allocs)
	}
}

func TestFixP03EncodeJSONFrameJSONErrorDoesNotLockAuto(t *testing.T) {
	p := newConnectProtocol("auto", false)
	if _, err := p.encodeJSONFrame(ws.ClientMessageType(100), make(chan int)); err == nil {
		t.Fatal("expected JSON encode error")
	}
	if p.state.Load().locked {
		t.Fatal("JSON encode error must not lock auto protocol version")
	}
}

func TestFixP03AsyncFullQueueRejectDoesNotAllocate(t *testing.T) {
	q := newSendQueue(SendQueueConfig{
		Enabled:        true,
		Size:           1,
		MaxQueuedBytes: 1024,
		FullPolicy:     SendFullPolicyReject,
	})
	q.started = true
	c := &ClientConnect{
		status:    ws.CONNECTED,
		authReady: true,
		rwMutex:   new(sync.RWMutex),
		closed:    make(chan struct{}),
		sendQueue: q,
	}
	c.proto.Store(newConnectProtocol("v1", false))
	q.mu.Lock()
	if err := q.enqueueFrameLocked(asyncFrame{kind: asyncFrameData, messageType: websocket.BinaryMessage, data: []byte("full"), size: 4}, false); err != nil {
		q.mu.Unlock()
		t.Fatalf("prefill failed: %v", err)
	}
	q.mu.Unlock()
	payload := []byte{0, 0, 0, 100, 'x'}
	if err := c.SendBytes(&payload); !errors.Is(err, ws.ErrSendQueueFull) {
		t.Fatalf("SendBytes err = %v, want ErrSendQueueFull", err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		if err := c.SendBytes(&payload); !errors.Is(err, ws.ErrSendQueueFull) {
			t.Fatalf("SendBytes err = %v, want ErrSendQueueFull", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("full queue reject allocs = %v, want 0", allocs)
	}
}
