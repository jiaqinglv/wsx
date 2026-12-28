package kratosadapter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	ws "github.com/jiaqinglv/wsx"
)

func newTestServer(t *testing.T) *ws.Server {
	t.Helper()
	srv, err := ws.NewServer(context.Background(), &ws.WSConfig{Addr: "127.0.0.1:0"}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

// fakeRegistrar 模拟 Kratos *http.Server 的最小 Handle(path, http.Handler) 接口。
type fakeRegistrar struct {
	paths    []string
	handlers map[string]http.Handler
}

func (f *fakeRegistrar) Handle(path string, h http.Handler) {
	if f.handlers == nil {
		f.handlers = make(map[string]http.Handler)
	}
	f.paths = append(f.paths, path)
	f.handlers[path] = h
}

func TestHandler(t *testing.T) {
	// nil server -> 503。
	rec := httptest.NewRecorder()
	Handler(nil).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "server is nil\n" {
		t.Fatalf("nil handler response code=%d body=%q", rec.Code, rec.Body.String())
	}

	// 非 nil server -> 委托 UpgradeHTTP（缺少 Upgrade 头返回 400）。
	srv := newTestServer(t)
	rec = httptest.NewRecorder()
	Handler(srv).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("upgrade without header code=%d body=%q", rec.Code, rec.Body.String())
	}
}

func TestRegister(t *testing.T) {
	if Register(nil, newTestServer(t)) != nil {
		t.Fatal("Register(nil, srv) should return nil")
	}

	srv := newTestServer(t)
	reg := &fakeRegistrar{}
	if got := Register(reg, srv); got != reg {
		t.Fatal("Register should return provided registrar")
	}
	if len(reg.paths) != 1 || reg.paths[0] != "/" {
		t.Fatalf("registered paths = %v, want [/]", reg.paths)
	}
	rec := httptest.NewRecorder()
	reg.handlers["/"].ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("upgrade without header code=%d body=%q", rec.Code, rec.Body.String())
	}
}

func TestRegisterPath(t *testing.T) {
	if RegisterPath(nil, "/ws", newTestServer(t)) != nil {
		t.Fatal("RegisterPath(nil, path, srv) should return nil")
	}

	srv := newTestServer(t)
	reg := &fakeRegistrar{}
	if got := RegisterPath(reg, "", nil); got != reg {
		t.Fatal("RegisterPath should return provided registrar")
	}
	if len(reg.paths) != 1 || reg.paths[0] != "/" {
		t.Fatalf("empty path fallback = %v, want [/]", reg.paths)
	}
	rec := httptest.NewRecorder()
	reg.handlers["/"].ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("nil ws server code=%d body=%q", rec.Code, rec.Body.String())
	}

	reg2 := &fakeRegistrar{}
	if got := RegisterPath(reg2, "/ws", srv); got != reg2 {
		t.Fatal("RegisterPath should return provided registrar")
	}
	if len(reg2.paths) != 1 || reg2.paths[0] != "/ws" {
		t.Fatalf("registered paths = %v, want [/ws]", reg2.paths)
	}
	rec = httptest.NewRecorder()
	reg2.handlers["/ws"].ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ws", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("upgrade without header code=%d body=%q", rec.Code, rec.Body.String())
	}
}
