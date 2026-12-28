package clientstate

import (
	"errors"
	"sync"
	"testing"
)

func TestCloseResult(t *testing.T) {
	var r CloseResult
	if r.Get() != nil {
		t.Fatal("zero CloseResult should be nil")
	}
	first := errors.New("first")
	second := errors.New("second")
	r.SetFirst(first)
	r.SetFirst(second)
	if got := r.Get(); got != first {
		t.Fatalf("CloseResult.Get = %v, want first", got)
	}
	// nil 不覆盖已有错误。
	r.SetFirst(nil)
	if got := r.Get(); got != first {
		t.Fatalf("CloseResult.Get after nil SetFirst = %v, want first", got)
	}

	// 并发 SetFirst/Get。
	var c CloseResult
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c.SetFirst(errors.New("err"))
			_ = c.Get()
		}(i)
	}
	wg.Wait()
	if c.Get() == nil {
		t.Fatal("concurrent CloseResult should record first error")
	}
}
