package connect

import (
	"errors"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

// TestP0WriterCallbackGuardDirect 验证统一单写 worker 内同步提交的最小前置保护：
// 当前 goroutine 等于 workerGID 时 submitSingleWriterSync/submitEngineControl 立即
// 返回 ErrWouldBlock，避免等待自身。实际 owned onRelease 路径另见 ws_faultinject 测试。
func TestP0WriterCallbackGuardDirect(t *testing.T) {
	c := &ClientConnect{rwMutex: &sync.RWMutex{}}
	c.workerGID.Store(currentGoroutineID())
	if err := c.submitSingleWriterSync(nil, websocket.BinaryMessage, []byte("x"), nil); !errors.Is(err, ws.ErrWouldBlock) {
		t.Fatalf("submitSingleWriterSync guard err = %v, want ErrWouldBlock", err)
	}
	if err := c.submitEngineControl(websocket.PingMessage, []byte("ping")); !errors.Is(err, ws.ErrWouldBlock) {
		t.Fatalf("submitEngineControl guard err = %v, want ErrWouldBlock", err)
	}
	c.workerGID.Store(0)
	if err := c.submitEngineControl(websocket.PingMessage, []byte("ping")); !errors.Is(err, errConnectionClosed) {
		t.Fatalf("guard cleared submitEngineControl err = %v, want errConnectionClosed", err)
	}
}
