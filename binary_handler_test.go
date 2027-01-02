package ws

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

// TestSetOnBinaryMessageAtomicRuntimeUpdates 验证 Setter 在启动前后发布/替换/禁用
// 处理器均通过原子快照生效，清空后无处理器回退路径。
func TestSetOnBinaryMessageAtomicRuntimeUpdates(t *testing.T) {
	srv := &Server{}
	var firstCalls, secondCalls atomic.Int64
	first := func(uint32, *Client, *[]byte) error {
		firstCalls.Add(1)
		return nil
	}
	second := func(uint32, *Client, *[]byte) error {
		secondCalls.Add(1)
		return nil
	}

	srv.SetOnBinaryMessage(first)
	if srv.binaryHandler.Load() == nil {
		t.Fatal("setter did not publish atomic handler")
	}
	handler := srv.currentBinaryHandler()
	if handler == nil {
		t.Fatal("current handler is nil after setter")
	}
	if err := handler(1, nil, nil); err != nil || firstCalls.Load() != 1 {
		t.Fatalf("first handler err=%v calls=%d", err, firstCalls.Load())
	}

	// 运行期替换：旧快照不得继续被调用（M1 运行期更新语义）。
	srv.SetOnBinaryMessage(second)
	handler = srv.currentBinaryHandler()
	if err := handler(2, nil, nil); err != nil || secondCalls.Load() != 1 || firstCalls.Load() != 1 {
		t.Fatalf("second handler err=%v first=%d second=%d", err, firstCalls.Load(), secondCalls.Load())
	}

	// 禁用：快照清零，currentBinaryHandler 返回 nil。
	srv.SetOnBinaryMessage(nil)
	if srv.binaryHandler.Load() != nil {
		t.Fatal("nil setter left atomic handler published")
	}
	if handler := srv.currentBinaryHandler(); handler != nil {
		t.Fatalf("current handler = %p after nil setter, want nil", handler)
	}

	// nil 接收者安全。
	var nilServer *Server
	nilServer.SetOnBinaryMessage(first)
	nilServer.publishBinaryHandler(first)
	if nilServer.currentBinaryHandler() != nil {
		t.Fatal("nil server should not have a handler")
	}
}

// TestSetOnBinaryMessageConcurrentDispatch 验证 Setter 并发替换/禁用与热路径读取无竞态、
// 且每次读取拿到完整不可变快照（允许读到旧或新快照，但不得混用或调用 nil）。
func TestSetOnBinaryMessageConcurrentDispatch(t *testing.T) {
	srv := &Server{}
	handlerA := func(uint32, *Client, *[]byte) error { return nil }
	handlerB := func(uint32, *Client, *[]byte) error { return nil }
	srv.SetOnBinaryMessage(handlerA)

	const readers = 8
	const swaps = 200
	var readersWG, setterWG sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < readers; i++ {
		readersWG.Add(1)
		go func() {
			defer readersWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				handler := srv.currentBinaryHandler()
				if handler != nil {
					_ = handler(1, nil, nil)
				}
			}
		}()
	}
	setterWG.Add(1)
	go func() {
		defer setterWG.Done()
		for i := 0; i < swaps; i++ {
			if i%3 == 0 {
				srv.SetOnBinaryMessage(nil)
			} else if i%2 == 0 {
				srv.SetOnBinaryMessage(handlerA)
			} else {
				srv.SetOnBinaryMessage(handlerB)
			}
		}
	}()
	setterWG.Wait()
	close(stop)
	readersWG.Wait()
}

// TestBinaryRouterRuntimeRouteUpdates 验证 BindServer 发布的闭包读取路由表快照：
// 绑定后 Use 仍可在运行期增删路由，无需重新改 Server 处理器。
func TestBinaryRouterRuntimeRouteUpdates(t *testing.T) {
	router := NewBinaryRouter()
	var firstCalls, secondCalls atomic.Int64
	router.Use(1, func(*Client, *[]byte) error {
		firstCalls.Add(1)
		return nil
	})
	srv := &Server{}
	if err := router.BindServer(srv); err != nil {
		t.Fatalf("BindServer: %v", err)
	}
	handler := srv.currentBinaryHandler()
	if handler == nil {
		t.Fatal("bind did not publish handler")
	}
	if err := handler(1, nil, nil); err != nil || firstCalls.Load() != 1 {
		t.Fatalf("first route err=%v calls=%d", err, firstCalls.Load())
	}
	router.Use(1, func(*Client, *[]byte) error {
		secondCalls.Add(1)
		return nil
	})
	if err := handler(1, nil, nil); err != nil || secondCalls.Load() != 1 {
		t.Fatalf("updated route err=%v calls=%d", err, secondCalls.Load())
	}
	router.Use(1, nil)
	if err := handler(1, nil, nil); !errors.Is(err, ErrEventNotFound) {
		t.Fatalf("removed route err = %v, want ErrEventNotFound", err)
	}
}
