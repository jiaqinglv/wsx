package ws

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func uaNewServer(t *testing.T, limit int, configure func(*Server)) *Server {
	t.Helper()
	cfg := covValidConfig()
	cfg.MaxConcurrentUpgrades = limit
	srv, err := NewServer(context.Background(), cfg, covDiscardLogger(), configure, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	return srv
}

func uaWSURL(ts *httptest.Server) string {
	return "ws" + strings.TrimPrefix(ts.URL, "http")
}

func uaWaitInFlight(t *testing.T, srv *Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.inFlight.wait(ctx); err != nil {
		t.Fatalf("upgrade in-flight did not drain: %v", err)
	}
}

func uaRequireFullCapacity(t *testing.T, srv *Server, limit int) {
	t.Helper()
	held := make([]chan struct{}, 0, limit)
	for i := 0; i < limit; i++ {
		sem, ok := srv.acquireUpgradeSlot()
		if !ok || sem == nil {
			for _, s := range held {
				releaseUpgradeSlot(s)
			}
			t.Fatalf("admission slot %d/%d unavailable (leaked)", i+1, limit)
		}
		held = append(held, sem)
	}
	if sem, ok := srv.acquireUpgradeSlot(); ok || sem != nil {
		if sem != nil {
			releaseUpgradeSlot(sem)
		}
		for _, s := range held {
			releaseUpgradeSlot(s)
		}
		t.Fatalf("acquired beyond configured limit %d", limit)
	}
	for _, s := range held {
		releaseUpgradeSlot(s)
	}
}

func TestUpgradeAdmissionConfigValidation(t *testing.T) {
	// 默认 0（不限制）：ApplyDefaults 不改写该字段。
	cfg := &WSConfig{Addr: "127.0.0.1:0"}
	cfg.ApplyDefaults()
	if cfg.MaxConcurrentUpgrades != 0 {
		t.Fatalf("default max_concurrent_upgrades = %d, want 0", cfg.MaxConcurrentUpgrades)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config validate: %v", err)
	}

	// 合法边界：0 与 1..4096。
	for _, v := range []int{0, 1, 4096} {
		c := &WSConfig{Addr: "x", MaxConcurrentUpgrades: v}
		if err := c.Validate(); err != nil {
			t.Fatalf("max_concurrent_upgrades=%d should validate: %v", v, err)
		}
	}

	// 非法值：负数与超限返回稳定配置错误（复用并发准入错误码）。
	var firstCode int32
	for _, v := range []int{-1, -100, 4097, 1 << 20} {
		err := (&WSConfig{Addr: "x", MaxConcurrentUpgrades: v}).Validate()
		if err == nil || !errors.Is(err, ErrConfigInvalid) {
			t.Fatalf("max_concurrent_upgrades=%d err = %v, want ErrConfigInvalid", v, err)
		}
		var werr *Error
		if !errors.As(err, &werr) || werr.Category != ErrorCategoryConfig || werr.Code != ConfigErrorCodeOnConnectLimit {
			t.Fatalf("max_concurrent_upgrades=%d err = %+v, want config code %d", v, werr, ConfigErrorCodeOnConnectLimit)
		}
		if firstCode == 0 {
			firstCode = werr.Code
		} else if werr.Code != firstCode {
			t.Fatalf("config error code not stable: %d vs %d", werr.Code, firstCode)
		}
	}

	// ApplyDefaults 保留正数/负数值，Clone 独立复制。
	source := &WSConfig{Addr: "x", MaxConcurrentUpgrades: 17}
	source.ApplyDefaults()
	if source.MaxConcurrentUpgrades != 17 {
		t.Fatalf("ApplyDefaults changed max_concurrent_upgrades to %d", source.MaxConcurrentUpgrades)
	}
	clone := source.Clone()
	if clone.MaxConcurrentUpgrades != 17 {
		t.Fatalf("Clone dropped max_concurrent_upgrades: %d", clone.MaxConcurrentUpgrades)
	}
	clone.MaxConcurrentUpgrades = 99
	if source.MaxConcurrentUpgrades != 17 {
		t.Fatalf("Clone mutation leaked into source: %d", source.MaxConcurrentUpgrades)
	}

	// 严格 JSON 加载：字段可识别且缺省为 0。
	dir := t.TempDir()
	withField := filepath.Join(dir, "with.json")
	if err := os.WriteFile(withField, []byte(`{"addr":"127.0.0.1:0","max_concurrent_upgrades":7}`), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfig(withField)
	if err != nil {
		t.Fatalf("LoadConfig(with field): %v", err)
	}
	if loaded.MaxConcurrentUpgrades != 7 {
		t.Fatalf("loaded max_concurrent_upgrades = %d, want 7", loaded.MaxConcurrentUpgrades)
	}
	withoutField := filepath.Join(dir, "without.json")
	if err := os.WriteFile(withoutField, []byte(`{"addr":"127.0.0.1:0"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	loadedDefault, err := LoadConfig(withoutField)
	if err != nil {
		t.Fatalf("LoadConfig(without field): %v", err)
	}
	if loadedDefault.MaxConcurrentUpgrades != 0 {
		t.Fatalf("default loaded max_concurrent_upgrades = %d, want 0", loadedDefault.MaxConcurrentUpgrades)
	}
}

func TestUpgradeAdmissionUnlimitedByDefault(t *testing.T) {
	const n = 3
	entered := make(chan struct{}, n)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	var active atomic.Int32

	srv := uaNewServer(t, 0, func(s *Server) {
		s.OnHandshake = func(*http.Request, Header) {
			active.Add(1)
			entered <- struct{}{}
			<-release
			active.Add(-1)
		}
	})
	ts := httptest.NewServer(http.HandlerFunc(srv.UpgradeHTTP))
	defer ts.Close()

	type dialResult struct {
		conn *websocket.Conn
		resp *http.Response
		err  error
	}
	results := make(chan dialResult, n)
	for i := 0; i < n; i++ {
		go func() {
			conn, resp, err := websocket.DefaultDialer.Dial(uaWSURL(ts), nil)
			results <- dialResult{conn: conn, resp: resp, err: err}
		}()
	}
	for i := 0; i < n; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d/%d upgrades entered handshake with default limit 0", i, n)
		}
	}
	unblock()
	for i := 0; i < n; i++ {
		r := <-results
		if r.err != nil {
			if r.resp != nil && r.resp.Body != nil {
				_ = r.resp.Body.Close()
			}
			t.Fatalf("default unlimited upgrade %d failed: %v", i, r.err)
		}
		if r.conn != nil {
			_ = r.conn.Close()
		}
		if r.resp != nil && r.resp.Body != nil {
			_ = r.resp.Body.Close()
		}
	}
	uaWaitInFlight(t, srv)
}

func TestUpgradeAdmissionLimitRejectsOverflowAndReleases(t *testing.T) {
	const limit = 2
	entered := make(chan struct{}, limit)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	var onHandshakeCalls atomic.Int32

	srv := uaNewServer(t, limit, func(s *Server) {
		s.OnHandshake = func(*http.Request, Header) {
			onHandshakeCalls.Add(1)
			entered <- struct{}{}
			<-release
		}
	})
	ts := httptest.NewServer(http.HandlerFunc(srv.UpgradeHTTP))
	defer ts.Close()

	type dialResult struct {
		conn *websocket.Conn
		resp *http.Response
		err  error
	}
	results := make(chan dialResult, limit)
	for i := 0; i < limit; i++ {
		go func() {
			conn, resp, err := websocket.DefaultDialer.Dial(uaWSURL(ts), nil)
			results <- dialResult{conn: conn, resp: resp, err: err}
		}()
	}
	for i := 0; i < limit; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d/%d admitted upgrades entered handshake", i, limit)
		}
	}

	// 第 N+1 个并发升级被快速 503 拒绝。
	conn, resp, err := websocket.DefaultDialer.Dial(uaWSURL(ts), nil)
	if err == nil {
		if conn != nil {
			_ = conn.Close()
		}
		t.Fatal("overflow upgrade should be rejected with 503")
	}
	if resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("overflow response = %#v, want 503", resp)
	}
	if got := resp.Header.Get("Retry-After"); got != "1" {
		t.Fatalf("overflow Retry-After = %q, want 1", got)
	}
	if resp.Body != nil {
		_ = resp.Body.Close()
	}
	if onHandshakeCalls.Load() != limit {
		t.Fatalf("rejected upgrade invoked OnHandshake: calls=%d want=%d", onHandshakeCalls.Load(), limit)
	}

	// 槽位占满时非法握手仍保持 F1 预校验原有 4xx，不占用/不误报 503。
	bad := fixF1ValidHandshake(httptest.NewRequest(http.MethodGet, "http://example.com/ws", nil))
	bad.Header.Set("Origin", "https://evil.example")
	rec := httptest.NewRecorder()
	srv.UpgradeHTTP(rec, bad)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("invalid handshake status = %d, want 403", rec.Code)
	}
	if onHandshakeCalls.Load() != limit {
		t.Fatalf("invalid handshake invoked OnHandshake: calls=%d want=%d", onHandshakeCalls.Load(), limit)
	}

	unblock()
	for i := 0; i < limit; i++ {
		r := <-results
		if r.err != nil {
			if r.resp != nil && r.resp.Body != nil {
				_ = r.resp.Body.Close()
			}
			t.Fatalf("admitted upgrade %d failed: %v", i, r.err)
		}
		if r.conn != nil {
			_ = r.conn.Close()
		}
		if r.resp != nil && r.resp.Body != nil {
			_ = r.resp.Body.Close()
		}
	}
	uaWaitInFlight(t, srv)
	uaRequireFullCapacity(t, srv, limit)

	// 拒绝与成功路径释放后，后续新升级可再次通过。
	conn2, resp2, err2 := websocket.DefaultDialer.Dial(uaWSURL(ts), nil)
	if err2 != nil {
		if resp2 != nil && resp2.Body != nil {
			_ = resp2.Body.Close()
		}
		t.Fatalf("follow-up upgrade after release failed: %v", err2)
	}
	if conn2 != nil {
		_ = conn2.Close()
	}
	if resp2 != nil && resp2.Body != nil {
		_ = resp2.Body.Close()
	}
	uaWaitInFlight(t, srv)
	uaRequireFullCapacity(t, srv, limit)
}

func TestUpgradeAdmissionFailureAndPanicReleaseSlots(t *testing.T) {
	t.Run("upgrade_failure", func(t *testing.T) {
		var hsCalls atomic.Int32
		srv := uaNewServer(t, 1, func(s *Server) {
			s.OnHandshake = func(*http.Request, Header) { hsCalls.Add(1) }
		})
		req := fixF1ValidHandshake(httptest.NewRequest(http.MethodGet, "http://example.com/ws", nil))
		rec := httptest.NewRecorder()
		// httptest.ResponseRecorder 不实现 http.Hijacker，Upgrader.Upgrade 失败返回。
		srv.UpgradeHTTP(rec, req)
		if hsCalls.Load() != 1 {
			t.Fatalf("OnHandshake calls = %d, want 1", hsCalls.Load())
		}
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("upgrade failure status = %d, want 500", rec.Code)
		}
		uaWaitInFlight(t, srv)
		uaRequireFullCapacity(t, srv, 1)
	})

	t.Run("on_handshake_panic", func(t *testing.T) {
		srv := uaNewServer(t, 1, func(s *Server) {
			s.OnHandshake = func(*http.Request, Header) { panic("handshake panic") }
		})
		req := fixF1ValidHandshake(httptest.NewRequest(http.MethodGet, "http://example.com/ws", nil))
		rec := httptest.NewRecorder()
		srv.UpgradeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("panic handshake status = %d, want 503", rec.Code)
		}
		uaWaitInFlight(t, srv)
		uaRequireFullCapacity(t, srv, 1)
	})

	t.Run("upgrade_entry_panic", func(t *testing.T) {
		srv := uaNewServer(t, 1, nil)
		req := fixF1ValidHandshake(httptest.NewRequest(http.MethodGet, "http://example.com/ws", nil))
		rec := httptest.NewRecorder()
		srv.upgradeHTTP(rec, req, func(*http.Request) { panic("upgrade entry panic") })
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("upgrade entry panic status = %d, want 500", rec.Code)
		}
		uaWaitInFlight(t, srv)
		uaRequireFullCapacity(t, srv, 1)
	})

	t.Run("on_connect_failure", func(t *testing.T) {
		onConnectCalled := make(chan struct{}, 1)
		srv := uaNewServer(t, 1, func(s *Server) {
			s.OnConnect = func(*http.Request, *Client) error {
				select {
				case onConnectCalled <- struct{}{}:
				default:
				}
				return errors.New("connect rejected")
			}
		})
		ts := httptest.NewServer(http.HandlerFunc(srv.UpgradeHTTP))
		defer ts.Close()

		conn, resp, err := websocket.DefaultDialer.Dial(uaWSURL(ts), nil)
		if err != nil {
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
			t.Fatalf("upgrade with failing OnConnect: %v", err)
		}
		if conn != nil {
			_ = conn.Close()
		}
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		select {
		case <-onConnectCalled:
		case <-time.After(2 * time.Second):
			t.Fatal("OnConnect was not invoked")
		}
		uaWaitInFlight(t, srv)
		uaRequireFullCapacity(t, srv, 1)
	})
}

func TestUpgradeAdmissionStopDoesNotBlockOrLeak(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()

	srv := uaNewServer(t, 1, func(s *Server) {
		s.OnHandshake = func(*http.Request, Header) {
			entered <- struct{}{}
			<-release
		}
	})
	ts := httptest.NewServer(http.HandlerFunc(srv.UpgradeHTTP))
	defer ts.Close()

	type dialResult struct {
		conn *websocket.Conn
		resp *http.Response
		err  error
	}
	dialDone := make(chan dialResult, 1)
	go func() {
		conn, resp, err := websocket.DefaultDialer.Dial(uaWSURL(ts), nil)
		dialDone <- dialResult{conn: conn, resp: resp, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("upgrade did not enter blocked OnHandshake")
	}

	// Stop 不得尝试等待/获取升级槽位；受阻塞回调限制按既有 ctx 语义返回。
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	stopStart := time.Now()
	stopErr := srv.Stop(stopCtx)
	stopCancel()
	if elapsed := time.Since(stopStart); elapsed > 2*time.Second {
		t.Fatalf("Stop blocked for %v while upgrade slot occupied", elapsed)
	}
	if stopErr != nil && !errors.Is(stopErr, context.DeadlineExceeded) && !errors.Is(stopErr, context.Canceled) {
		t.Fatalf("Stop err = %v, want nil or context deadline", stopErr)
	}

	// 放行阻塞回调后，在途升级收敛并恰好释放槽位。
	unblock()
	select {
	case r := <-dialDone:
		if r.conn != nil {
			_ = r.conn.Close()
		}
		if r.resp != nil && r.resp.Body != nil {
			_ = r.resp.Body.Close()
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked upgrade did not finish after unblock")
	}
	uaWaitInFlight(t, srv)
	uaRequireFullCapacity(t, srv, 1)

	finalCtx, finalCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer finalCancel()
	if err := srv.Stop(finalCtx); err != nil {
		t.Fatalf("retry Stop after in-flight drain: %v", err)
	}
}

func TestUpgradeAdmissionConcurrentStress(t *testing.T) {
	const limit = 4
	const workers = 32
	const rounds = 20
	srv := uaNewServer(t, limit, nil)

	var active, maxActive atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				for {
					sem, ok := srv.acquireUpgradeSlot()
					if !ok {
						continue
					}
					cur := active.Add(1)
					for {
						maxObserved := maxActive.Load()
						if cur <= maxObserved || maxActive.CompareAndSwap(maxObserved, cur) {
							break
						}
					}
					time.Sleep(50 * time.Microsecond)
					active.Add(-1)
					releaseUpgradeSlot(sem)
					break
				}
			}
		}()
	}
	wg.Wait()
	if got := maxActive.Load(); got > limit {
		t.Fatalf("max concurrent admissions = %d, want <= %d", got, limit)
	}
	if got := active.Load(); got != 0 {
		t.Fatalf("active admissions after stress = %d, want 0", got)
	}
	uaRequireFullCapacity(t, srv, limit)
}
