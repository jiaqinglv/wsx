package ws

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestReviewH1ReadIdleNotShortenedOnRealSocket 验证已认证连接在两次消息间隔
// 均小于 idle 时不会被旧缓存阈值提前超时：idle=2s，首条消息在约 400ms 到达
// （旧实现会复用 t0+2s 截止），第二条消息在约 2.1s 到达（仍小于首条后完整
// idle=2s），应正常收到两条消息且读循环不退出。
func TestReviewH1ReadIdleNotShortenedOnRealSocket(t *testing.T) {
	cc, sc, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	srv.config = &WSConfig{IdleTimeout: 2}
	var received atomic.Int32
	srv.SetOnBinaryMessage(func(uint32, *Client, *[]byte) error {
		received.Add(1)
		return nil
	})
	c := covNewClient(9940, cc, srv)
	c.SetAuth(true)
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.reciveData()
	}()
	t.Cleanup(func() {
		_ = c.Close()
		_ = cc.Close()
		_ = sc.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
	})

	frame := covFrame(ClientMessageType(123), []byte("tick"))
	start := time.Now()
	time.Sleep(400 * time.Millisecond)
	if err := sc.WriteMessage(websocket.BinaryMessage, frame); err != nil {
		t.Fatalf("first write: %v", err)
	}
	if wait := time.Until(start.Add(2100 * time.Millisecond)); wait > 0 {
		time.Sleep(wait)
	}
	if err := sc.WriteMessage(websocket.BinaryMessage, frame); err != nil {
		t.Fatalf("second write: %v", err)
	}
	waitForCondition(t, time.Second, func() bool { return received.Load() == 2 }, "second message not received before idle timeout")
	select {
	case <-done:
		t.Fatal("read loop exited early: effective idle window was shortened")
	default:
	}
}

// TestReviewL3CloseClearsReadDeadlineCache 验证 panic 关闭与正常关闭路径都在
// 清空 c.conn 的同一临界区清空 readDeadlineCache。
func TestReviewL3CloseClearsReadDeadlineCache(t *testing.T) {
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	srv := covServer()
	srv.config = &WSConfig{IdleTimeout: 1}
	c := covNewClient(9941, cc, srv)
	c.refreshReadDeadline(cc)
	if c.readDeadlineCache.Load() == nil {
		t.Fatal("expected read deadline cache populated before panic close")
	}
	_, _, _, _ = c.finishCloseAfterPanicLocked(c.rwMutex)
	if c.readDeadlineCache.Load() != nil {
		t.Fatal("panic close must clear read deadline cache")
	}

	cc2, _, cleanup2 := covWSPair(t)
	defer cleanup2()
	srv2 := covServer()
	srv2.config = &WSConfig{IdleTimeout: 1}
	c2 := covNewClient(9942, cc2, srv2)
	c2.refreshReadDeadline(cc2)
	if c2.readDeadlineCache.Load() == nil {
		t.Fatal("expected read deadline cache populated before close")
	}
	if err := c2.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if c2.readDeadlineCache.Load() != nil {
		t.Fatal("normal close must clear read deadline cache")
	}
}
