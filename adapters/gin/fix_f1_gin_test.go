package ginadapter

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestF1HandlerAbortsAfterUpgradeAttempt(t *testing.T) {
	gin.SetMode(gin.TestMode)
	srv := newTestServer(t)
	engine := gin.New()
	var after atomic.Bool
	engine.GET("/", func(_ *gin.Context) {}, Handler(srv), func(_ *gin.Context) {
		after.Store(true)
	})
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if after.Load() {
		t.Fatal("subsequent gin handler executed after upgrade attempt")
	}

	nilEngine := gin.New()
	var afterNil atomic.Bool
	nilEngine.GET("/", func(_ *gin.Context) {}, Handler(nil), func(_ *gin.Context) {
		afterNil.Store(true)
	})
	rec = httptest.NewRecorder()
	nilEngine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("nil server status = %d, want 503", rec.Code)
	}
	if afterNil.Load() {
		t.Fatal("subsequent gin handler executed after nil server response")
	}
}
