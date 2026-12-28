package ginadapter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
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

func TestHandler(t *testing.T) {
	gin.SetMode(gin.TestMode)

	// nil server -> 503。
	engine := gin.New()
	engine.GET("/", Handler(nil))
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "server is nil" {
		t.Fatalf("nil handler response code=%d body=%q", rec.Code, rec.Body.String())
	}

	// 非 nil server -> 委托 UpgradeHTTP（缺少 Upgrade 头返回 400）。
	srv := newTestServer(t)
	engine = Register(gin.New(), srv)
	rec = httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("upgrade without header code=%d body=%q", rec.Code, rec.Body.String())
	}
}

func TestRegister(t *testing.T) {
	gin.SetMode(gin.TestMode)
	srv := newTestServer(t)

	// nil engine 自动创建并挂载。
	engine := Register(nil, srv)
	if engine == nil {
		t.Fatal("Register(nil) returned nil engine")
	}
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/other", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unregistered path code=%d", rec.Code)
	}
}
