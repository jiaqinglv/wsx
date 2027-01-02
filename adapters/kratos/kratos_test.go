package kratosadapter

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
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

// nonHijackRecorder 包装 ResponseRecorder 且不实现 http.Hijacker，模拟丢失 Hijacker 的中间件。
type nonHijackRecorder struct {
	*httptest.ResponseRecorder
}

// hijackRecorder 在 ResponseRecorder 基础上实现 http.Hijacker（Hijack 本身不被调用）。
type hijackRecorder struct {
	*httptest.ResponseRecorder
}

func (h hijackRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return nil, nil, errors.New("hijack not implemented in test")
}

func TestHandlerHijackerCheck(t *testing.T) {
	srv := newTestServer(t)

	// 带 Upgrade 头但 ResponseWriter 不实现 http.Hijacker -> 清晰 500。
	req := httptest.NewRequest(http.MethodGet, "/ws", nil)
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	req.Header.Set("Sec-WebSocket-Version", "13")
	w := nonHijackRecorder{httptest.NewRecorder()}
	Handler(srv).ServeHTTP(w, req)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("non-hijacker upgrade code=%d body=%q, want 500", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "http.Hijacker") {
		t.Fatalf("non-hijacker upgrade body=%q, want Hijacker hint", w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("non-hijacker upgrade Content-Type=%q, want text/plain", ct)
	}

	// 无 Upgrade 头但 ResponseWriter 不实现 Hijacker -> 维持原有 400 语义。
	rec := nonHijackRecorder{httptest.NewRecorder()}
	Handler(srv).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("no-upgrade non-hijacker code=%d body=%q, want 400", rec.Code, rec.Body.String())
	}

	// nil server 即使带 Upgrade 头也维持 503。
	rec = nonHijackRecorder{httptest.NewRecorder()}
	req = httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Upgrade", "websocket")
	Handler(nil).ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "server is nil\n" {
		t.Fatalf("nil server upgrade code=%d body=%q, want 503", rec.Code, rec.Body.String())
	}

	// ResponseWriter 实现 Hijacker 且带 Upgrade 头 -> 委托 UpgradeHTTP（缺握手头仍为 400）。
	rec2 := hijackRecorder{httptest.NewRecorder()}
	req2 := httptest.NewRequest(http.MethodGet, "/ws", nil)
	req2.Header.Set("Upgrade", "websocket")
	Handler(srv).ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusBadRequest {
		t.Fatalf("hijacker upgrade code=%d body=%q, want 400", rec2.Code, rec2.Body.String())
	}

	// nil request 不触发 Hijacker 检查，委托 UpgradeHTTP 返回 400/500 语义（不 panic）。
	rec3 := nonHijackRecorder{httptest.NewRecorder()}
	Handler(srv).ServeHTTP(rec3, nil)
	if rec3.Code != http.StatusInternalServerError {
		t.Fatalf("nil request code=%d body=%q", rec3.Code, rec3.Body.String())
	}
}

func wsHandshakeRequest(method string) *http.Request {
	req := httptest.NewRequest(method, "/ws", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	req.Header.Set("Sec-WebSocket-Version", "13")
	return req
}

func TestHandlerHijackerPrecheckScopedToWebSocketUpgrade(t *testing.T) {
	srv := newTestServer(t)

	// 非 WebSocket 升级请求（Upgrade: h2c）、POST、缺少 Key/Version 或缺少
	// Connection upgrade token 时，即使 writer 不是 Hijacker 也不返回预检查 500，
	// 而是交给 wsx 原有握手校验语义。
	cases := []struct {
		name   string
		mutate func(*http.Request)
		status int
	}{
		{
			name: "h2c upgrade",
			mutate: func(r *http.Request) {
				r.Header.Set("Upgrade", "h2c")
			},
			status: http.StatusBadRequest,
		},
		{
			name: "post method",
			mutate: func(r *http.Request) {
				r.Method = http.MethodPost
			},
			status: http.StatusMethodNotAllowed,
		},
		{
			name: "missing key",
			mutate: func(r *http.Request) {
				r.Header.Del("Sec-WebSocket-Key")
			},
			status: http.StatusBadRequest,
		},
		{
			name: "missing version",
			mutate: func(r *http.Request) {
				r.Header.Del("Sec-WebSocket-Version")
			},
			status: http.StatusBadRequest,
		},
		{
			name: "missing connection upgrade token",
			mutate: func(r *http.Request) {
				r.Header.Set("Connection", "keep-alive")
			},
			status: http.StatusBadRequest,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := wsHandshakeRequest(http.MethodGet)
			tc.mutate(req)
			w := nonHijackRecorder{httptest.NewRecorder()}
			Handler(srv).ServeHTTP(w, req)
			if w.Code != tc.status {
				t.Fatalf("code=%d body=%q, want %d", w.Code, w.Body.String(), tc.status)
			}
			if strings.Contains(w.Body.String(), "http.Hijacker") {
				t.Fatalf("body=%q, should not be hijacker precheck error", w.Body.String())
			}
		})
	}

	// Connection 多 token、多值、大小写不敏感，Upgrade 大小写不敏感，合法 WS 握手
	// 仍触发 Hijacker 预检查返回 500。
	req := wsHandshakeRequest(http.MethodGet)
	req.Header.Del("Connection")
	req.Header.Add("Connection", "keep-alive, foo")
	req.Header.Add("Connection", "UpGrAdE")
	req.Header.Set("Upgrade", " WebSocket ")
	w := nonHijackRecorder{httptest.NewRecorder()}
	Handler(srv).ServeHTTP(w, req)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("multi-token connection code=%d body=%q, want 500", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "requires http.Hijacker") {
		t.Fatalf("multi-token connection body=%q, want Hijacker hint", w.Body.String())
	}

	// 单值逗号列表 + 小写 token 也识别为 WebSocket 升级。
	req = wsHandshakeRequest(http.MethodGet)
	req.Header.Set("Connection", "keep-alive, upgrade")
	w = nonHijackRecorder{httptest.NewRecorder()}
	Handler(srv).ServeHTTP(w, req)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("comma connection code=%d body=%q, want 500", w.Code, w.Body.String())
	}

	// 直接验证 helper 的边界：nil 请求与空头。
	if isWebSocketUpgradeRequest(nil) {
		t.Fatal("nil request should not be websocket upgrade")
	}
	if isWebSocketUpgradeRequest(&http.Request{Method: http.MethodGet}) {
		t.Fatal("request without upgrade headers should not be websocket upgrade")
	}
}
