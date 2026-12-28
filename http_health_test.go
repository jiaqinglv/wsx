package ws

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestHealthAndHandler(t *testing.T) {
	var nilSrv *Server
	if h := nilSrv.Health(); h.Healthy || h.State != "unknown" {
		t.Fatalf("nil Health = %+v", h)
	}

	srv := &Server{}
	cases := []struct {
		state   int32
		healthy bool
		name    string
	}{
		{serverStateCreated, false, "created"},
		{serverStateRunning, true, "running"},
		{serverStateStopping, false, "stopping"},
		{serverStateStopped, false, "stopped"},
		{int32(99), false, "unknown"},
	}
	for _, tc := range cases {
		atomic.StoreInt32(&srv.state, tc.state)
		h := srv.Health()
		if h.Healthy != tc.healthy || h.State != tc.name {
			t.Fatalf("state %d Health = %+v, want healthy=%v state=%s", tc.state, h, tc.healthy, tc.name)
		}
	}

	handler := srv.HealthHandler()
	// running -> 200 JSON
	atomic.StoreInt32(&srv.state, serverStateRunning)
	rec := httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("healthy response code=%d ct=%q", rec.Code, rec.Header().Get("Content-Type"))
	}
	var decoded ServerHealth
	if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil || !decoded.Healthy || decoded.State != "running" {
		t.Fatalf("healthy body = %q err=%v", rec.Body.String(), err)
	}
	if rec.Header().Get("Content-Length") != strconv.Itoa(rec.Body.Len()) {
		t.Fatalf("GET Content-Length = %q, want %d", rec.Header().Get("Content-Length"), rec.Body.Len())
	}
	getLen := rec.Header().Get("Content-Length")
	// HEAD -> 200 无 body，Content-Length 与 GET 表示一致
	rec = httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodHead, "/healthz", nil))
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("HEAD response code=%d body=%q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Length"); got != getLen || got == "" {
		t.Fatalf("HEAD Content-Length = %q, want %q", got, getLen)
	}
	// created -> 503 JSON
	atomic.StoreInt32(&srv.state, serverStateCreated)
	rec = httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"healthy":false`) {
		t.Fatalf("unhealthy response code=%d body=%q", rec.Code, rec.Body.String())
	}
	// POST -> 405 + Allow
	rec = httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodPost, "/healthz", nil))
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != "GET, HEAD" {
		t.Fatalf("POST response code=%d allow=%q", rec.Code, rec.Header().Get("Allow"))
	}
	// nil Server handler 返回 503 unknown。
	nilRec := httptest.NewRecorder()
	nilSrv.HealthHandler()(nilRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if nilRec.Code != http.StatusServiceUnavailable || !strings.Contains(nilRec.Body.String(), `"state":"unknown"`) {
		t.Fatalf("nil server health code=%d body=%q", nilRec.Code, nilRec.Body.String())
	}
}

func TestWriteHTTPStringPreservesContentType(t *testing.T) {
	rec := httptest.NewRecorder()
	rec.Header().Set("Content-Type", "application/json")
	writeHTTPString(rec, http.StatusOK, "ok")
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "application/json" || rec.Body.String() != "ok" {
		t.Fatalf("writeHTTPString preserved response code=%d ct=%q body=%q", rec.Code, rec.Header().Get("Content-Type"), rec.Body.String())
	}
	// 自定义 body 为空时不写内容。
	rec = httptest.NewRecorder()
	writeHTTPString(rec, http.StatusBadRequest, "")
	if rec.Code != http.StatusBadRequest || rec.Body.Len() != 0 ||
		rec.Header().Get("Content-Type") != "text/plain; charset=utf-8" {
		t.Fatalf("writeHTTPString empty response code=%d ct=%q body=%q", rec.Code, rec.Header().Get("Content-Type"), rec.Body.String())
	}
}

func TestUpgradeHTTPAndServeHTTPResponses(t *testing.T) {
	var _ http.Handler = (*Server)(nil)

	// stopped -> 503 server stopped
	stopped := &Server{state: serverStateStopped, logger: covDiscardLogger()}
	rec := httptest.NewRecorder()
	stopped.UpgradeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "server stopped" ||
		rec.Header().Get("Content-Type") != "text/plain; charset=utf-8" {
		t.Fatalf("stopped UpgradeHTTP code=%d body=%q ct=%q", rec.Code, rec.Body.String(), rec.Header().Get("Content-Type"))
	}

	// connection limit -> 503 connection limit reached
	limitSrv := &Server{
		state:   serverStateCreated,
		logger:  covDiscardLogger(),
		config:  &WSConfig{MaxConnections: 1},
		clients: NewMap[int64, *Client](),
	}
	limitSrv.clients.Insert(1, covNewClient(1, nil, nil))
	rec = httptest.NewRecorder()
	limitSrv.UpgradeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "connection limit reached" {
		t.Fatalf("limit UpgradeHTTP code=%d body=%q", rec.Code, rec.Body.String())
	}

	// missing Upgrade header -> 400 empty
	created := &Server{state: serverStateCreated, logger: covDiscardLogger()}
	rec = httptest.NewRecorder()
	created.UpgradeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusBadRequest || rec.Body.Len() != 0 {
		t.Fatalf("missing upgrade header code=%d body=%q", rec.Code, rec.Body.String())
	}

	// 内部 setRequest 钩子（原 gin 适配入口使用）在 Transport 注入后收到改写请求。
	hookReq := httptest.NewRequest(http.MethodGet, "/", nil)
	hookReq.Header.Set("Upgrade", "websocket")
	hookReq.Header.Set("Connection", "Upgrade")
	hookReq.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	hookReq.Header.Set("Sec-WebSocket-Version", "13")
	hookCalled := false
	rec = httptest.NewRecorder()
	created.upgradeHTTP(rec, hookReq, func(r *http.Request) {
		hookCalled = r != nil
	})
	if !hookCalled {
		t.Fatal("upgradeHTTP setRequest hook was not called")
	}

	// panic (nil request) -> 500 Internal server error and reservation released
	panicSrv := &Server{state: serverStateCreated, logger: covDiscardLogger()}
	rec = httptest.NewRecorder()
	panicSrv.UpgradeHTTP(rec, nil)
	if rec.Code != http.StatusInternalServerError || rec.Body.String() != "Internal server error" {
		t.Fatalf("panic UpgradeHTTP code=%d body=%q", rec.Code, rec.Body.String())
	}

	// ServeHTTP 404 routing semantics (match gin default 404).
	for _, tc := range []struct {
		method string
		path   string
		code   int
		body   string
	}{
		{http.MethodGet, "/other", http.StatusNotFound, "404 page not found"},
		{http.MethodPost, "/", http.StatusNotFound, "404 page not found"},
		{http.MethodGet, "/?q=1", http.StatusBadRequest, ""},
	} {
		rec = httptest.NewRecorder()
		created.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != tc.code || rec.Body.String() != tc.body {
			t.Fatalf("ServeHTTP %s %s = %d %q, want %d %q", tc.method, tc.path, rec.Code, rec.Body.String(), tc.code, tc.body)
		}
	}
	rec = httptest.NewRecorder()
	created.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/other", nil))
	if rec.Header().Get("Content-Type") != "text/plain" {
		t.Fatalf("ServeHTTP 404 Content-Type = %q, want text/plain", rec.Header().Get("Content-Type"))
	}
}

func TestUpgradeHTTPDirectHandshakeTransport(t *testing.T) {
	cfg := covValidConfig()
	cfg.AllowAllOrigins = true
	var hookOp, hookHeader string
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), func(s *Server) {
		s.OnHandshake = func(r *http.Request, h Header) {
			h.Set("X-Handshake", "direct-ok")
			SetOperation(r.Context(), "direct-op")
			if tr, ok := FromServerContext(r.Context()); ok {
				if wsTr, ok := tr.(*Transport); ok {
					hookOp = wsTr.Operation()
					hookHeader = h.Get("X-Handshake")
				}
			}
		}
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()
	ts := httptest.NewServer(http.HandlerFunc(srv.UpgradeHTTP))
	defer ts.Close()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("direct UpgradeHTTP dial: %v", err)
	}
	defer conn.Close()
	defer resp.Body.Close()
	if got := resp.Header.Get("X-Handshake"); got != "direct-ok" {
		t.Fatalf("direct handshake header = %q, want direct-ok", got)
	}
	if hookOp != "direct-op" || hookHeader != "direct-ok" {
		t.Fatalf("direct OnHandshake op/header = %q/%q", hookOp, hookHeader)
	}
}
