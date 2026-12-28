package wstransport

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestHeaderCarrier(t *testing.T) {
	var zero HeaderCarrier
	if zero.Get("k") != "" || len(zero.Keys()) != 0 || zero.Values("k") != nil {
		t.Fatal("zero header carrier should be empty")
	}
	zero.Set("k", "v")
	zero.Add("k", "v")
	if zero.Header() != nil {
		t.Fatal("zero header carrier header should be nil")
	}

	empty := NewHeaderCarrier(nil)
	if empty.Get("k") != "" || empty.Header() == nil {
		t.Fatal("new header carrier should initialize header")
	}
	empty.Set("k", "one")
	empty.Add("k", "two")
	if empty.Get("k") != "one" || len(empty.Values("k")) != 2 || len(empty.Keys()) != 1 {
		t.Fatalf("header carrier values=%v keys=%v", empty.Values("k"), empty.Keys())
	}

	pop := NewHeaderCarrier(http.Header{"A": {"1", "2"}, "B": {"3"}})
	if pop.Get("A") != "1" || len(pop.Values("A")) != 2 || len(pop.Keys()) != 2 {
		t.Fatalf("populated carrier get=%q values=%v keys=%v", pop.Get("A"), pop.Values("A"), pop.Keys())
	}
}

type otherTransport struct{}

func (otherTransport) Kind() Kind             { return "other" }
func (otherTransport) Endpoint() string       { return "" }
func (otherTransport) Operation() string      { return "" }
func (otherTransport) RequestHeader() Header  { return HeaderCarrier{} }
func (otherTransport) ReplyHeader() Header    { return HeaderCarrier{} }
func (otherTransport) Request() *http.Request { return nil }
func (otherTransport) PathTemplate() string   { return "" }

func TestTransportMethodsAndSetOperation(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/ws/123", nil)
	tr := New("ws://127.0.0.1:9000", "original-op", http.Header{"X-Req": {"r"}}, http.Header{"X-Rep": {"p"}}, req, "/ws/{id}")
	if tr.Kind() != KindWebsocket || tr.Endpoint() != "ws://127.0.0.1:9000" || tr.Operation() != "original-op" ||
		tr.Request() != req || tr.PathTemplate() != "/ws/{id}" {
		t.Fatalf("transport fields mismatch: %+v", tr)
	}
	if tr.RequestHeader().Get("X-Req") != "r" || tr.ReplyHeader().Get("X-Rep") != "p" || tr.ReplyHeaderHTTP().Get("X-Rep") != "p" {
		t.Fatal("transport header mismatch")
	}
	tr.SetRequest(req)
	tr.RefreshHandshake("ws://127.0.0.1:9000/ws", "/ws/{id}", http.Header{"X-Req": {"r2"}}, req, "default-op")
	if tr.Operation() != "original-op" || tr.RequestHeader().Get("X-Req") != "r2" || tr.Request() != req {
		t.Fatalf("refresh should preserve operation and update headers: %+v", tr)
	}
	tr2 := New("", "", nil, nil, nil, "")
	tr2.RefreshHandshake("ws://e", "/p", nil, req, "default-op")
	if tr2.Operation() != "default-op" {
		t.Fatalf("refresh default operation=%q", tr2.Operation())
	}

	SetOperation(context.Background(), "ignored")
	otherCtx := NewServerContext(context.Background(), otherTransport{})
	SetOperation(otherCtx, "ignored")
	if tr.Operation() != "original-op" {
		t.Fatal("SetOperation should ignore non-transport contexts")
	}
	ctx := NewServerContext(context.Background(), tr)
	SetOperation(ctx, "updated-op")
	if tr.Operation() != "updated-op" {
		t.Fatal("SetOperation did not update transport")
	}

	// Concurrent operation/request access.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				tr.RefreshHandshake("ws://e", "/p", nil, req, "op")
				tr.SetRequest(req)
				_ = tr.Request()
				_ = tr.ReplyHeaderHTTP()
				_ = tr.Endpoint()
				_ = tr.PathTemplate()
			}
		}()
	}
	wg.Wait()
}
