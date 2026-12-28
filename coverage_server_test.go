package ws

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/pkg/idgen"
	"github.com/jiaqinglv/wsx/internal/pkg/pool"
)

func covDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func covValidConfig() *WSConfig {
	return &WSConfig{
		ServerID:             1,
		Addr:                 "127.0.0.1:0",
		GoRoutineSize:        4,
		GoRoutineBlockSize:   0,
		IdleTimeout:          1,
		HeartbeatSleepTime:   10,
		HeartbeatTimeSeconds: 1,
		EnableHeartbeat:      false,
	}
}

func covManualServer() *Server {
	sf, _ := idgen.NewSnowflake(idgen.SnowflakeOptions{Node: 1})
	return &Server{
		config:      covValidConfig(),
		id:          sf,
		clients:     NewMap[int64, *Client](),
		data:        NewMap[string, any](),
		spaces:      NewMap[string, *Space](),
		serverMutex: new(sync.RWMutex),
		OnClosed:    func(*Client) error { return nil },
		OnAuth:      func(c *Client, _ *[]byte) error { c.SetAuth(true); return nil },
		logger:      covDiscardLogger(),
		stopCh:      make(chan struct{}),
		stopDone:    make(chan struct{}),
		wg:          new(sync.WaitGroup),
	}
}

func covHTTPExchange(method, target string) (*http.Request, *httptest.ResponseRecorder) {
	return httptest.NewRequest(method, target, nil), httptest.NewRecorder()
}

func TestCovServerHelpersAndSimpleMethods(t *testing.T) {
	var nilSrv *Server
	if nilSrv.loggerOrDefault() == nil {
		t.Fatal("nil server logger fallback failed")
	}
	if (&Server{}).loggerOrDefault() == nil {
		t.Fatal("server without logger fallback failed")
	}
	customLogger := covDiscardLogger()
	if (&Server{logger: customLogger}).loggerOrDefault() != customLogger {
		t.Fatal("custom logger not returned")
	}

	// checkSameOrigin
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	if !checkSameOrigin(req) {
		t.Fatal("empty origin should pass")
	}
	req.Header.Set("Origin", "://bad")
	if checkSameOrigin(req) {
		t.Fatal("invalid origin should fail")
	}
	req.Header.Set("Origin", "http://other.com")
	if checkSameOrigin(req) {
		t.Fatal("mismatched origin should fail")
	}
	req.Header.Set("Origin", "HTTP://Example.COM")
	if !checkSameOrigin(req) {
		t.Fatal("case-insensitive matching origin should pass")
	}

	// SetData / GetData
	nilSrv.SetData("k", "v")
	if nilSrv.GetData("k") != nil {
		t.Fatal("nil server GetData should be nil")
	}
	empty := &Server{}
	empty.SetData("k", "v")
	if empty.GetData("k") != nil {
		t.Fatal("nil data GetData should be nil")
	}
	ds := &Server{data: NewMap[string, any]()}
	ds.SetData(nil, 1)
	ds.SetData(123, 1)
	ds.SetData("k", "v")
	if ds.GetData("k") != "v" || ds.GetData(nil) != nil || ds.GetData(123) != nil || ds.GetData("missing") != nil {
		t.Fatal("SetData/GetData behavior mismatch")
	}

	// reportError
	nilSrv.reportError(errors.New("x"))
	ds.reportError(nil)
	called := false
	ds.OnError = func(err error) { called = true }
	ds.reportError(errors.New("x"))
	if !called {
		t.Fatal("OnError not called")
	}
	ds.OnError = nil
	ds.reportError(errors.New("x"))

	// Addr
	if nilSrv.Addr() != "" || (&Server{}).Addr() != "" {
		t.Fatal("nil addr cases should return empty")
	}
	as := &Server{serverMutex: new(sync.RWMutex), addr: "127.0.0.1:1"}
	if as.Addr() != "127.0.0.1:1" {
		t.Fatal("Addr mismatch")
	}

	// Kind
	if (&Server{}).Kind() != KindWebsocket {
		t.Fatal("Kind mismatch")
	}

	// isStoppingOrStopped
	if nilSrv.isStoppingOrStopped() {
		t.Fatal("nil server should not be stopping")
	}
	if (&Server{}).isStoppingOrStopped() {
		t.Fatal("created server should not be stopping")
	}
	if !(&Server{state: serverStateStopping}).isStoppingOrStopped() {
		t.Fatal("stopping server should report stopping")
	}
	if !(&Server{state: serverStateStopped}).isStoppingOrStopped() {
		t.Fatal("stopped server should report stopping")
	}

	// authTimeoutDuration branches
	if got := nilSrv.authTimeoutDuration(); got != 10*time.Second {
		t.Fatalf("nil auth timeout = %v", got)
	}
	if got := (&Server{config: &WSConfig{}}).authTimeoutDuration(); got != 10*time.Second {
		t.Fatalf("empty auth timeout = %v", got)
	}
	if got := (&Server{config: &WSConfig{AuthTimeoutSeconds: 2}}).authTimeoutDuration(); got != 2*time.Second {
		t.Fatalf("configured auth timeout = %v", got)
	}
	if got := (&Server{config: &WSConfig{HeartbeatTimeSeconds: 3}}).authTimeoutDuration(); got != 10*time.Second {
		t.Fatalf("auth timeout should not fallback to heartbeat: %v", got)
	}

	// injectable id/uuid helpers
	hookSrv := &Server{}
	hookSrv.nextClientIDFn = func() (int64, error) { return 7, nil }
	if id, err := hookSrv.nextClientID(); err != nil || id != 7 {
		t.Fatalf("nextClientID hook = %d, %v", id, err)
	}
	hookSrv.newClientUUIDFn = func() (string, error) { return "uuid", nil }
	if u, err := hookSrv.newClientUUID(); err != nil || u != "uuid" {
		t.Fatalf("newClientUUID hook = %q, %v", u, err)
	}
	hookSrv.listenFn = func(network, address string) (net.Listener, error) {
		return &covFailListener{addr: &net.TCPAddr{}}, nil
	}
	if ln, err := hookSrv.listen("tcp", "x"); err != nil || ln == nil {
		t.Fatalf("listen hook = %v, %v", ln, err)
	}
	hookSrv.heartbeatCheckFn = func(*Server) error { return errors.New("hb") }
	if err := hookSrv.checkHeartbeat(); err == nil || err.Error() != "hb" {
		t.Fatalf("checkHeartbeat hook = %v", err)
	}

	// Endpoint
	if _, err := nilSrv.Endpoint(); err == nil {
		t.Fatal("nil server Endpoint should error")
	}
	if _, err := (&Server{}).Endpoint(); err == nil {
		t.Fatal("nil config Endpoint should error")
	}
	es := &Server{config: &WSConfig{Addr: "127.0.0.1:2"}}
	u, err := es.Endpoint()
	if err != nil || u.String() != "ws://127.0.0.1:2" {
		t.Fatalf("Endpoint fallback mismatch: %v %v", u, err)
	}
	es2 := &Server{config: &WSConfig{Addr: "127.0.0.1:2"}, serverMutex: new(sync.RWMutex), addr: "127.0.0.1:3"}
	u, err = es2.Endpoint()
	if err != nil || u.String() != "ws://127.0.0.1:3" {
		t.Fatalf("Endpoint addr mismatch: %v %v", u, err)
	}

	// GetClientWithId
	if nilSrv.GetClientWithId(1) != nil || (&Server{}).GetClientWithId(1) != nil {
		t.Fatal("nil client maps should return nil")
	}
	cs := covServer()
	c1 := covNewClient(1, nil, nil)
	cs.clients.Insert(1, c1)
	if cs.GetClientWithId(1) != c1 || cs.GetClientWithId(2) != nil {
		t.Fatal("GetClientWithId mismatch")
	}

	// GetClientStatus all branches
	if nilSrv.GetClientStatus(1) != "NO_CONN" || (&Server{}).GetClientStatus(1) != "NO_CONN" {
		t.Fatal("nil server status should be NO_CONN")
	}
	if cs.GetClientStatus(2) != "NO_CONN" {
		t.Fatal("missing client status should be NO_CONN")
	}
	cs.clients.Insert(2, nil)
	if cs.GetClientStatus(2) != "NO_CONN" {
		t.Fatal("nil client status should be NO_CONN")
	}
	statusCases := []struct {
		id     int64
		status ClientStatus
		want   string
	}{
		{3, NO_CONN, "NO_CONN"},
		{4, CONNECTED, "CONNECTED"},
		{5, CLOSEING, "CLOSEING"},
		{6, CLOSED, "CLOSED"},
		{7, ClientStatus(99), "UNKNOWN"},
	}
	for _, sc := range statusCases {
		c := covNewClient(sc.id, nil, nil)
		testSetClientStatus(c, sc.status)
		cs.clients.Insert(sc.id, c)
		if got := cs.GetClientStatus(sc.id); got != sc.want {
			t.Fatalf("status %v got %s want %s", sc.status, got, sc.want)
		}
	}
}

func TestCovServerSpaceMethods(t *testing.T) {
	var nilSrv *Server
	if nilSrv.GetSpace("s") != nil || (&Server{}).GetSpace("s") != nil {
		t.Fatal("nil GetSpace should be nil")
	}
	ws := covServer()
	if ws.GetSpace("missing") != nil {
		t.Fatal("missing space should be nil")
	}
	sp, _ := NewSpace("room", nil)
	if err := ws.JoinSpace(sp); err != nil {
		t.Fatalf("JoinSpace: %v", err)
	}
	if ws.GetSpace("room") != sp {
		t.Fatal("GetSpace mismatch")
	}
	if names := ws.GetAllSpaceName("ignored"); len(names) != 1 || names[0] != "room" {
		t.Fatalf("GetAllSpaceName=%v", names)
	}
	if names := nilSrv.GetAllSpaceName("x"); len(names) != 0 {
		t.Fatal("nil GetAllSpaceName should be empty")
	}
	if names := (&Server{}).GetAllSpaceName("x"); len(names) != 0 {
		t.Fatal("nil spaces GetAllSpaceName should be empty")
	}
	if ids := nilSrv.GetSpaceClientsId("room"); len(ids) != 0 {
		t.Fatal("nil GetSpaceClientsId should be empty")
	}
	if ids := (&Server{}).GetSpaceClientsId("room"); len(ids) != 0 {
		t.Fatal("nil spaces GetSpaceClientsId should be empty")
	}
	if ids := ws.GetSpaceClientsId("missing"); len(ids) != 0 {
		t.Fatal("missing space clients should be empty")
	}
	testAddServerSpace(ws, "nilspace", nil)
	if ids := ws.GetSpaceClientsId("nilspace"); len(ids) != 0 {
		t.Fatal("nil space clients should be empty")
	}
	c := covNewClient(10, nil, nil)
	if err := c.JoinSpace(sp); err != nil {
		t.Fatal(err)
	}
	if ids := ws.GetSpaceClientsId("room"); len(ids) != 1 || ids[0] != 10 {
		t.Fatalf("space clients=%v", ids)
	}

	// JoinSpace errors
	if err := nilSrv.JoinSpace(sp); err == nil {
		t.Fatal("nil server JoinSpace should error")
	}
	if err := ws.JoinSpace(nil); err == nil {
		t.Fatal("nil space should error")
	}
	if err := ws.JoinSpace(&Space{}); err == nil {
		t.Fatal("empty space name should error")
	}
	if err := ws.JoinSpace(sp); err == nil {
		t.Fatal("duplicate space should error")
	}
	if err := (&Server{}).JoinSpace(sp); err == nil {
		t.Fatal("nil spaces JoinSpace should error")
	}

	// DeleteSpace error branches
	if err := nilSrv.DeleteSpace("x"); err == nil {
		t.Fatal("nil DeleteSpace should error")
	}
	if err := (&Server{}).DeleteSpace("x"); err == nil {
		t.Fatal("nil spaces DeleteSpace should error")
	}
	if err := ws.DeleteSpace("missing"); err == nil {
		t.Fatal("missing DeleteSpace should error")
	}
	// client nil in DeleteSpace via mismatched key/id.
	spNil := &Space{name: "nilclient", spaceMutex: new(sync.RWMutex)}
	mismatch := covNewClient(1, nil, nil)
	testSeedSpaceMember(spNil, 999, mismatch)
	testAddServerSpace(ws, "nilclient", spNil)
	if err := ws.DeleteSpace("nilclient"); err != nil {
		t.Fatal(err)
	}
	// LockExitSpace error fallback branch.
	spErr := &Space{name: "errspace", spaceMutex: new(sync.RWMutex)}
	errClient := covNewClient(20, nil, nil)
	testSeedSpaceMember(spErr, errClient.ID, errClient)
	testAddServerSpace(ws, "errspace", spErr)
	if err := ws.DeleteSpace("errspace"); err != nil {
		t.Fatal(err)
	}
	// child father pointer clearing + nil child + nonmatching child.
	parent, _ := NewSpace("parent", nil)
	child, _ := NewSpace("child", nil)
	child.SetFatherSpace(parent)
	other, _ := NewSpace("other", nil)
	testAddServerSpace(ws, "parent", parent)
	testAddServerSpace(ws, "child", child)
	testAddServerSpace(ws, "other", other)
	testAddServerSpace(ws, "nilchild", nil)
	if err := ws.DeleteSpace("parent"); err != nil {
		t.Fatal(err)
	}
	if child.GetFatherSpace() != nil {
		t.Fatal("child father should be cleared")
	}
	// Server with nil ServerMutex for DeleteSpace nil branch.
	noMutexSrv := &Server{spaces: NewMap[string, *Space]()}
	nmSpace, _ := NewSpace("nm", nil)
	testAddServerSpace(noMutexSrv, "nm", nmSpace)
	if err := noMutexSrv.DeleteSpace("nm"); err != nil {
		t.Fatal(err)
	}

	// ExitSpace branches
	if err := nilSrv.ExitSpace("x", 1); err == nil {
		t.Fatal("nil ExitSpace should error")
	}
	if err := ws.ExitSpace("missing", 1); err == nil {
		t.Fatal("missing ExitSpace should error")
	}
	exSpace, _ := NewSpace("ex", nil)
	testAddServerSpace(ws, "ex", exSpace)
	exClient := covNewClient(30, nil, nil)
	if err := exClient.JoinSpace(exSpace); err != nil {
		t.Fatal(err)
	}
	if err := ws.ExitSpace("ex", exClient.ID); err != nil {
		t.Fatal(err)
	}
	// Client.ExitSpace fails -> fallback delete.
	exSpace2, _ := NewSpace("ex2", nil)
	testAddServerSpace(ws, "ex2", exSpace2)
	exClient2 := covNewClient(31, nil, nil)
	testSeedSpaceMember(exSpace2, exClient2.ID, exClient2)
	if err := ws.ExitSpace("ex2", exClient2.ID); err != nil {
		t.Fatal(err)
	}
	// Missing client -> fallback delete.
	if err := ws.ExitSpace("ex2", 999); err != nil {
		t.Fatal(err)
	}

	// SendAllSpace branches
	if errs := nilSrv.SendAllSpace("x", covBinaryType, nil); len(errs) != 1 {
		t.Fatal("nil SendAllSpace should error")
	}
	if errs := (&Server{}).SendAllSpace("x", covBinaryType, nil); len(errs) != 1 {
		t.Fatal("nil spaces SendAllSpace should error")
	}
	if errs := ws.SendAllSpace("missing", covBinaryType, nil); len(errs) != 1 {
		t.Fatal("missing SendAllSpace should error")
	}
	testAddServerSpace(ws, "nils", nil)
	if errs := ws.SendAllSpace("nils", covBinaryType, nil); len(errs) != 1 {
		t.Fatal("nil space SendAllSpace should error")
	}
	emptySpace, _ := NewSpace("emptys", nil)
	testAddServerSpace(ws, "emptys", emptySpace)
	if errs := ws.SendAllSpace("emptys", covBinaryType, map[string]string{"a": "b"}); len(errs) != 0 {
		t.Fatalf("empty SendAllSpace errs=%v", errs)
	}
	errSpace, _ := NewSpace("errs", nil)
	sendCli := covNewClient(32, nil, nil)
	testSeedSpaceMember(errSpace, sendCli.ID, sendCli)
	testAddServerSpace(ws, "errs", errSpace)
	if errs := ws.SendAllSpace("errs", covBinaryType, map[string]string{"a": "b"}); len(errs) != 1 {
		t.Fatalf("error SendAllSpace errs=%v", errs)
	}

	// SendClient branches
	if err := nilSrv.SendClient("x", 1, covBinaryType, nil); err == nil {
		t.Fatal("nil SendClient should error")
	}
	if err := (&Server{}).SendClient("x", 1, covBinaryType, nil); err == nil {
		t.Fatal("nil spaces SendClient should error")
	}
	if err := ws.SendClient("missing", 1, covBinaryType, nil); err == nil {
		t.Fatal("missing SendClient should error")
	}
	if err := ws.SendClient("nils", 1, covBinaryType, nil); err == nil {
		t.Fatal("nil space SendClient should error")
	}
	if err := ws.SendClient("emptys", 999, covBinaryType, nil); err == nil {
		t.Fatal("missing client SendClient should error")
	}
	okSpace, _ := NewSpace("okspace", nil)
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	okClient := covNewClient(33, cc, ws)
	testSeedSpaceMember(okSpace, okClient.ID, okClient)
	testAddServerSpace(ws, "okspace", okSpace)
	if err := ws.SendClient("okspace", okClient.ID, covBinaryType, map[string]string{"a": "b"}); err != nil {
		t.Fatalf("SendClient success: %v", err)
	}
	_ = okClient.Close()

	// Stopping/stopped server rejects space writes and sends.
	for _, st := range []int32{serverStateStopping, serverStateStopped} {
		rejectSrv := covServer()
		atomic.StoreInt32(&rejectSrv.state, st)
		if err := rejectSrv.JoinSpace(sp); !errors.Is(err, ErrServerClosed) {
			t.Fatalf("state %d JoinSpace err=%v", st, err)
		}
		if err := rejectSrv.DeleteSpace("room"); !errors.Is(err, ErrServerClosed) {
			t.Fatalf("state %d DeleteSpace err=%v", st, err)
		}
		if err := rejectSrv.ExitSpace("room", 1); !errors.Is(err, ErrServerClosed) {
			t.Fatalf("state %d ExitSpace err=%v", st, err)
		}
		if errs := rejectSrv.SendAllSpace("room", covBinaryType, nil); len(errs) != 1 || !errors.Is(errs[0], ErrServerClosed) {
			t.Fatalf("state %d SendAllSpace errs=%v", st, errs)
		}
		if err := rejectSrv.SendClient("room", 1, covBinaryType, nil); !errors.Is(err, ErrServerClosed) {
			t.Fatalf("state %d SendClient err=%v", st, err)
		}
	}
}

func TestCovNewServerVariants(t *testing.T) {
	logger := covDiscardLogger()
	if _, err := NewServer(context.Background(), nil, logger, nil, nil); err == nil {
		t.Fatal("nil config should error")
	}
	badCfg := &WSConfig{}
	if _, err := NewServer(context.Background(), badCfg, logger, nil, nil); err == nil {
		t.Fatal("invalid config should error")
	}
	sfBad := covValidConfig()
	sfBad.ServerID = 2000
	if _, err := NewServer(context.Background(), sfBad, logger, nil, nil); err == nil {
		t.Fatal("invalid server id should error")
	}
	poolBad := covValidConfig()
	poolBad.GoRoutineSize = -2
	if _, err := NewServer(context.Background(), poolBad, logger, nil, nil); err == nil {
		t.Fatal("invalid pool size should error")
	}
	// finishInit resource initialization errors.
	snowErrSrv := &Server{logger: logger}
	snowErrSrv.newSnowflakeFn = func(int64) (*idgen.Snowflake, error) {
		return nil, errors.New("snowflake error")
	}
	if s, err := snowErrSrv.finishInit(nil, 1, pool.Options{}); err == nil || s != nil {
		t.Fatalf("finishInit snowflake error = %v, %v", s, err)
	}
	poolCalls := 0
	poolErrSrv := &Server{logger: logger, config: covValidConfig()}
	poolErrSrv.newPoolFn = func(pool.Options) (*pool.Pool, error) {
		poolCalls++
		return nil, errors.New("pool error")
	}
	if s, err := poolErrSrv.finishInit(nil, 1, pool.Options{}); err != nil || s != poolErrSrv {
		t.Fatalf("finishInit should not create pool: %v, %v", s, err)
	}
	if poolCalls != 0 {
		t.Fatalf("finishInit eagerly called newPool %d times", poolCalls)
	}
	if task := poolErrSrv.GetTask(); task != nil {
		t.Fatalf("GetTask with failing newPool = %v, want nil", task)
	}
	if poolCalls != 1 {
		t.Fatalf("lazy GetTask newPool calls = %d, want 1", poolCalls)
	}

	cfg := covValidConfig()
	cfg.AllowAllOrigins = true
	cfg.GoRoutineBlockSize = 4
	cfg.DefaultAcceptAuth = true
	startCalled := false
	connectFn := func(*http.Request, *Client) error { return nil }
	srv, err := NewServer(nil, cfg, nil, func(s *Server) { startCalled = true }, connectFn)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer func() {
		if task := srv.GetTask(); task != nil {
			_ = task.ReleaseContext(context.Background())
		}
	}()
	if !startCalled {
		t.Fatal("start option not called")
	}
	if srv.OnConnect == nil {
		t.Fatal("OnConnect not set")
	}
	if srv.HttpServer == nil || srv.HttpServer.ReadHeaderTimeout != 5*time.Second ||
		srv.HttpServer.MaxHeaderBytes != 1<<20 || srv.HttpServer.IdleTimeout != time.Second {
		t.Fatalf("http server timeouts mismatch: %+v", srv.HttpServer)
	}
	if err := srv.OnAuth(nil, nil); err == nil {
		t.Fatal("default OnAuth nil client should error")
	}
	c := covNewClient(1, nil, srv)
	if err := srv.OnAuth(c, nil); err != nil || !c.IsAuthenticated() {
		t.Fatalf("default OnAuth failed: %v", err)
	}
	if err := srv.OnClosed(c); err != nil {
		t.Fatal(err)
	}
	srv.OnError(errors.New("err log"))
	req := httptest.NewRequest(http.MethodGet, "http://x/", nil)
	req.Header.Set("Origin", "http://evil")
	if !srv.CheckOrigin(req) {
		t.Fatal("AllowAllOrigins should accept all")
	}

	cfg2 := covValidConfig()
	cfg2.IdleTimeout = 0
	srv2, err := NewServer(context.Background(), cfg2, logger, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv2.GetTask().ReleaseContext(context.Background())
	if srv2.HttpServer.IdleTimeout != 60*time.Second {
		t.Fatalf("default idle timeout = %v, want 60s", srv2.HttpServer.IdleTimeout)
	}
	if srv2.CheckOrigin(req) {
		t.Fatal("default same origin should reject evil origin")
	}
	if srv2.CheckOrigin(httptest.NewRequest(http.MethodGet, "http://x/", nil)) != true {
		t.Fatal("default same origin should allow no origin")
	}
	// 默认拒绝认证
	c2 := covNewClient(2, nil, srv2)
	if err := srv2.OnAuth(c2, nil); err == nil || c2.IsAuthenticated() {
		t.Fatalf("default OnAuth should reject: err=%v auth=%v", err, c2.IsAuthenticated())
	}
}

type covFailListener struct {
	addr net.Addr
}

func (l *covFailListener) Accept() (net.Conn, error) { return nil, errors.New("accept failed") }
func (l *covFailListener) Close() error              { return nil }
func (l *covFailListener) Addr() net.Addr            { return l.addr }

func TestCovServerStartVariants(t *testing.T) {
	var nilSrv *Server
	if err := nilSrv.Start(context.Background()); err == nil {
		t.Fatal("nil Start should error")
	}
	// ctx nil branches (BaseContex nil and non-nil).
	if err := (&Server{}).Start(nil); err == nil {
		t.Fatal("nil config Start should error")
	}
	if err := (&Server{BaseContex: context.Background()}).Start(nil); err == nil {
		t.Fatal("base context nil config Start should error")
	}
	if err := (&Server{state: serverStateRunning}).Start(context.Background()); !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("running Start err=%v", err)
	}
	if err := (&Server{state: serverStateStopping}).Start(context.Background()); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("stopping Start err=%v", err)
	}
	if err := (&Server{state: serverStateStopped}).Start(context.Background()); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("stopped Start err=%v", err)
	}
	if err := (&Server{config: &WSConfig{}}).Start(context.Background()); err == nil {
		t.Fatal("invalid config Start should error")
	}
	if err := (&Server{config: covValidConfig(), serverMutex: new(sync.RWMutex)}).Start(context.Background()); err == nil {
		t.Fatal("nil HttpServer Start should error")
	}
	badAddrCfg := covValidConfig()
	badAddrCfg.Addr = "bad addr"
	if err := (&Server{config: badAddrCfg, serverMutex: new(sync.RWMutex), HttpServer: &http.Server{}}).Start(context.Background()); err == nil {
		t.Fatal("listen error Start should error")
	}

	// Serve error branch via instance listen hook.
	failLn := &covFailListener{addr: &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 1}}
	serveErrCh := make(chan error, 1)
	serveSrv := &Server{
		config:      covValidConfig(),
		serverMutex: new(sync.RWMutex),
		HttpServer:  &http.Server{},
		stopCh:      make(chan struct{}),
		stopDone:    make(chan struct{}),
		logger:      covDiscardLogger(),
		OnError:     func(err error) { serveErrCh <- err },
		listenFn:    func(network, address string) (net.Listener, error) { return failLn, nil },
	}
	if err := serveSrv.Start(context.Background()); err != nil {
		t.Fatalf("Start with fake listener: %v", err)
	}
	select {
	case <-serveErrCh:
	case <-time.After(2 * time.Second):
		t.Fatal("Serve error not reported")
	}
	_ = serveSrv.Stop(context.Background())

	// Success with wg nil and heartbeat disabled.
	manual := &Server{
		config:      covValidConfig(),
		serverMutex: new(sync.RWMutex),
		HttpServer:  &http.Server{},
		stopCh:      make(chan struct{}),
		stopDone:    make(chan struct{}),
		logger:      covDiscardLogger(),
		OnError:     func(error) {},
	}
	if err := manual.Start(context.Background()); err != nil {
		t.Fatalf("manual Start: %v", err)
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := manual.Stop(stopCtx); err != nil {
		t.Fatalf("manual Stop: %v", err)
	}

	// Success with heartbeat enabled (ctx canceled to exit quickly).
	hbCfg := covValidConfig()
	hbCfg.EnableHeartbeat = true
	hbCfg.HeartbeatSleepTime = 1
	hbSrv, err := NewServer(context.Background(), hbCfg, covDiscardLogger(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	hbCtx, hbCancel := context.WithCancel(context.Background())
	hbCancel()
	if err := hbSrv.Start(hbCtx); err != nil {
		t.Fatalf("hb Start: %v", err)
	}
	if err := hbSrv.Stop(stopCtx); err != nil {
		t.Fatalf("hb Stop: %v", err)
	}
}

func TestCovServerHeartbeatLoop(t *testing.T) {
	var nilSrv *Server
	if err := nilSrv.Heartbeat(); err == nil {
		t.Fatal("nil Heartbeat should error")
	}

	// Heartbeat method with closed stopCh exits quickly.
	stopClosed := &Server{stopCh: make(chan struct{})}
	close(stopClosed.stopCh)
	if err := stopClosed.Heartbeat(); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}

	// heartbeat with canceled ctx covers top ctx return and positive sleep config.
	ctxCanceled, cancel := context.WithCancel(context.Background())
	cancel()
	hbCanceled := &Server{config: &WSConfig{HeartbeatSleepTime: 5}, logger: covDiscardLogger(), OnError: func(error) {}}
	hbCanceled.heartbeat(ctxCanceled)

	// heartbeat with zero sleep config (branch false) and canceled ctx.
	hbZero := &Server{config: &WSConfig{HeartbeatSleepTime: 0}, logger: covDiscardLogger(), OnError: func(error) {}}
	hbZero.heartbeat(ctxCanceled)

	// heartbeat with nil ctx and BaseContex non-nil.
	baseCtx, baseCancel := context.WithCancel(context.Background())
	baseCancel()
	hbBase := &Server{BaseContex: baseCtx, stopCh: make(chan struct{})}
	hbBase.heartbeat(nil)

	// Ticker + CheckHeartbeat error + stopCh second select.
	srv := &Server{
		config:  &WSConfig{HeartbeatSleepTime: 1},
		stopCh:  make(chan struct{}),
		OnError: func(error) {},
		logger:  covDiscardLogger(),
	}
	done := make(chan struct{})
	go func() {
		srv.heartbeat(context.Background())
		close(done)
	}()
	time.Sleep(15 * time.Millisecond)
	close(srv.stopCh)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("heartbeat stopCh exit timeout")
	}

	// Context cancellation during second select via blocking hook.
	block := make(chan struct{})
	ctx2, cancel2 := context.WithCancel(context.Background())
	srv2 := &Server{stopCh: make(chan struct{}), logger: covDiscardLogger(), OnError: func(error) {}}
	srv2.heartbeatCheckFn = func(ws *Server) error {
		<-block
		return nil
	}
	done2 := make(chan struct{})
	go func() {
		srv2.heartbeat(ctx2)
		close(done2)
	}()
	time.Sleep(5 * time.Millisecond)
	cancel2()
	close(block)
	select {
	case <-done2:
	case <-time.After(time.Second):
		t.Fatal("heartbeat ctx exit timeout")
	}

	// Panic recovery branches in heartbeat.
	for _, panicVal := range []any{errors.New("hb error"), "hb string"} {
		var panicked atomic.Bool
		panicked.Store(false)
		errCh := make(chan error, 1)
		var once sync.Once
		psrv := &Server{
			stopCh:  make(chan struct{}),
			OnError: func(err error) { errCh <- err },
			logger:  covDiscardLogger(),
		}
		psrv.heartbeatCheckFn = func(ws *Server) error {
			if !panicked.Swap(true) {
				once.Do(func() { close(psrv.stopCh) })
				panic(panicVal)
			}
			return nil
		}
		doneP := make(chan struct{})
		go func() {
			psrv.heartbeat(context.Background())
			close(doneP)
		}()
		select {
		case <-doneP:
		case <-time.After(time.Second):
			t.Fatal("panic heartbeat exit timeout")
		}
		select {
		case <-errCh:
		default:
		}
	}
}

func TestCovServerCheckHeartbeat(t *testing.T) {
	var nilSrv *Server
	if err := nilSrv.CheckHeartbeat(); err == nil {
		t.Fatal("nil CheckHeartbeat should error")
	}
	if err := (&Server{}).CheckHeartbeat(); err == nil {
		t.Fatal("nil clients CheckHeartbeat should error")
	}
	if err := (&Server{clients: NewMap[int64, *Client]()}).CheckHeartbeat(); err == nil {
		t.Fatal("nil config CheckHeartbeat should error")
	}
	// timeout <= 0 default branch with no clients.
	zeroTimeout := &Server{config: &WSConfig{HeartbeatTimeSeconds: 0}, clients: NewMap[int64, *Client](), serverMutex: new(sync.RWMutex)}
	if err := zeroTimeout.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}

	// Cover all Range branches.
	srv := &Server{
		config:      &WSConfig{HeartbeatTimeSeconds: 1},
		clients:     NewMap[int64, *Client](),
		serverMutex: new(sync.RWMutex),
		OnClosed:    func(*Client) error { return nil },
		OnError:     func(error) {},
		logger:      covDiscardLogger(),
	}
	srv.clients.Insert(100, nil)
	mk := func(id int64) *Client {
		return covNewClient(id, nil, srv)
	}
	closed := mk(101)
	testSetClientStatus(closed, CLOSED)
	srv.clients.Insert(closed.ID, closed)
	closeing := mk(102)
	testSetClientStatus(closeing, CLOSEING)
	srv.clients.Insert(closeing.ID, closeing)
	unauthOld := mk(103)
	testSetClientAuth(unauthOld, false)
	testSetClientConnectTime(unauthOld, time.Now().Add(-5*time.Second))
	srv.clients.Insert(unauthOld.ID, unauthOld)
	unauthRecent := mk(104)
	testSetClientAuth(unauthRecent, false)
	testSetClientConnectTime(unauthRecent, time.Now())
	srv.clients.Insert(unauthRecent.ID, unauthRecent)
	hbOld := mk(105)
	testSetClientAuth(hbOld, true)
	testSetClientStatus(hbOld, CONNECTED)
	hbOld.connState.SetHeartbeatTime(time.Now().Add(-5 * time.Second))
	srv.clients.Insert(hbOld.ID, hbOld)
	hbRecent := mk(106)
	testSetClientAuth(hbRecent, true)
	testSetClientStatus(hbRecent, CONNECTED)
	hbRecent.connState.SetHeartbeatTime(time.Now())
	srv.clients.Insert(hbRecent.ID, hbRecent)
	noConn := mk(107)
	testSetClientAuth(noConn, true)
	testSetClientStatus(noConn, NO_CONN)
	srv.clients.Insert(noConn.ID, noConn)

	// Close error client processed; conn closed underlying to force Close error.
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	errClient := covNewClient(108, cc, srv)
	testSetClientAuth(errClient, true)
	testSetClientStatus(errClient, CONNECTED)
	errClient.connState.SetHeartbeatTime(time.Now().Add(-5 * time.Second))
	_ = cc.Close()
	srv.clients.Insert(errClient.ID, errClient)
	if err := srv.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}

	// !isHave branch: first closed client removes all remaining clients.
	srv2 := &Server{
		config:      &WSConfig{HeartbeatTimeSeconds: 1},
		clients:     NewMap[int64, *Client](),
		serverMutex: new(sync.RWMutex),
		OnError:     func(error) {},
		logger:      covDiscardLogger(),
	}
	var deleteAll func()
	deleteAll = func() {
		srv2.clients.Range(func(k int64, _ *Client) bool {
			srv2.clients.Del(k)
			return true
		})
	}
	srv2.OnClosed = func(*Client) error { deleteAll(); return nil }
	for _, id := range []int64{201, 202} {
		c := covNewClient(id, nil, srv2)
		testSetClientAuth(c, true)
		testSetClientStatus(c, CONNECTED)
		c.connState.SetHeartbeatTime(time.Now().Add(-5 * time.Second))
		srv2.clients.Insert(id, c)
	}
	if err := srv2.CheckHeartbeat(); err != nil {
		t.Fatal(err)
	}
}

func TestCovWaitGroupWithContext(t *testing.T) {
	if err := waitGroupWithContext(nil, nil); err != nil {
		t.Fatal(err)
	}
	wg0 := &sync.WaitGroup{}
	if err := waitGroupWithContext(nil, wg0); err != nil {
		t.Fatal(err)
	}
	wg1 := &sync.WaitGroup{}
	if err := waitGroupWithContext(context.Background(), wg1); err != nil {
		t.Fatal(err)
	}
	wg2 := &sync.WaitGroup{}
	wg2.Add(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := waitGroupWithContext(ctx, wg2); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v want canceled", err)
	}
	wg2.Done()

	// Context with Done channel completes normally.
	wg3 := &sync.WaitGroup{}
	wg3.Add(1)
	ctx3, cancel3 := context.WithCancel(context.Background())
	defer cancel3()
	resCh := make(chan error, 1)
	go func() {
		resCh <- waitGroupWithContext(ctx3, wg3)
	}()
	wg3.Done()
	if err := <-resCh; err != nil {
		t.Fatalf("wait completed err = %v", err)
	}

	// Context with Done channel times out while wg is still blocked.
	wg4 := &sync.WaitGroup{}
	wg4.Add(1)
	ctx4, cancel4 := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel4()
	if err := waitGroupWithContext(ctx4, wg4); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait timeout err = %v", err)
	}
	wg4.Done()
}

func TestCovServerStopVariants(t *testing.T) {
	var nilSrv *Server
	if err := nilSrv.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopErr := errors.New("stop err")
	ctxBg := context.Background()
	// ctx fallback paths and stopped return error.
	stopped1 := &Server{state: serverStateStopped, stopErr: stopErr}
	if err := stopped1.Stop(nil); !errors.Is(err, stopErr) {
		t.Fatalf("stopped Stop rev=%v", err)
	}
	stopped2 := &Server{state: serverStateStopped, stopErr: stopErr, BaseContex: ctxBg}
	if err := stopped2.Stop(nil); !errors.Is(err, stopErr) {
		t.Fatalf("stopped Stop ctx=%v", err)
	}
	// stopping without active attempt is retryable and completes cleanup.
	retryStopping := &Server{state: serverStateStopping}
	if err := retryStopping.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if atomic.LoadInt32(&retryStopping.state) != serverStateStopped {
		t.Fatal("retry stopping should reach stopped")
	}
	// concurrent waiter on active stopDone.
	doneCh := make(chan struct{})
	close(doneCh)
	stoppingDone := &Server{state: serverStateStopping, stopRunning: true, stopDone: doneCh, stopErr: stopErr}
	if err := stoppingDone.Stop(context.Background()); !errors.Is(err, stopErr) {
		t.Fatalf("stopping done err=%v", err)
	}
	stoppingNilDone := &Server{state: serverStateStopping, stopRunning: true}
	if err := stoppingNilDone.Stop(context.Background()); err != nil {
		t.Fatalf("stopping nil done err=%v", err)
	}
	stoppingTimeout := &Server{state: serverStateStopping, stopRunning: true, stopDone: make(chan struct{})}
	ctxCancel, cancel := context.WithCancel(context.Background())
	cancel()
	if err := stoppingTimeout.Stop(ctxCancel); !errors.Is(err, context.Canceled) {
		t.Fatalf("stopping timeout err=%v", err)
	}

	// Minimal normal stop: nil mutex/clients/http/wg/task/spaces/stopDone/stopCh.
	minimal := &Server{}
	if err := minimal.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	// clearSpaces with nil ServerMutex branch.
	noMutexSpaces := &Server{spaces: NewMap[string, *Space]()}
	nmSpace, _ := NewSpace("nm-stop", nil)
	testAddServerSpace(noMutexSpaces, "nm-stop", nmSpace)
	if err := noMutexSpaces.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if noMutexSpaces.GetSpaces().Len() != 0 {
		t.Fatal("nil mutex spaces not cleared")
	}

	// snapshotClients with nil ServerMutex branch.
	noMutexClients := &Server{clients: NewMap[int64, *Client]()}
	nmClient := covNewClient(400, nil, nil)
	noMutexClients.clients.Insert(nmClient.ID, nmClient)
	if err := noMutexClients.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Normal stop with stopCh, server mutex, client close error, task, spaces.
	cc, _, cleanup := covWSPair(t)
	defer cleanup()
	errClient1 := covNewClient(301, cc, nil)
	_ = cc.Close()
	ws := &Server{
		config:      covValidConfig(),
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
		serverMutex: new(sync.RWMutex),
		stopCh:      make(chan struct{}),
		stopDone:    make(chan struct{}),
		logger:      covDiscardLogger(),
		OnError:     func(error) {},
	}
	ws.clients.Insert(1, nil)
	ws.clients.Insert(errClient1.ID, errClient1)
	ws.OnClosed = func(c *Client) error { return nil }
	taskPool, err := pool.New(pool.Options{Size: 1, Logger: covDiscardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	mustSetTask(t, ws, taskPool)
	spA, _ := NewSpace("a", nil)
	spB, _ := NewSpace("b", nil)
	testAddServerSpace(ws, "a", spA)
	testAddServerSpace(ws, "b", spB)
	if err := ws.Stop(context.Background()); err == nil {
		t.Fatal("Stop should aggregate single client close/OnClosed error")
	}
	if ws.GetSpaces().Len() != 0 {
		t.Fatal("spaces not cleared")
	}

	// Many clients cover bounded worker cap branch.
	manySrv := &Server{
		clients:     NewMap[int64, *Client](),
		serverMutex: new(sync.RWMutex),
		stopCh:      make(chan struct{}),
		logger:      covDiscardLogger(),
	}
	for i := int64(500); i < 520; i++ {
		c := covNewClient(i, nil, manySrv)
		manySrv.clients.Insert(i, c)
	}
	if err := manySrv.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Close clients timeout: state stays stopping and retry succeeds.
	// 17 clients exceed the worker cap so the feeder also hits ctx cancellation.
	closeBlock := make(chan struct{})
	var closeCount atomic.Int32
	closeTimeoutSrv := &Server{
		clients:     NewMap[int64, *Client](),
		serverMutex: new(sync.RWMutex),
		stopCh:      make(chan struct{}),
		logger:      covDiscardLogger(),
		OnClosed: func(*Client) error {
			<-closeBlock
			closeCount.Add(1)
			return nil
		},
	}
	for i := int64(600); i < 617; i++ {
		blockedClient := covNewClient(i, nil, closeTimeoutSrv)
		closeTimeoutSrv.clients.Insert(blockedClient.ID, blockedClient)
	}
	closeTimeoutCtx, closeTimeoutCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer closeTimeoutCancel()
	if err := closeTimeoutSrv.Stop(closeTimeoutCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("close timeout Stop err=%v", err)
	}
	if atomic.LoadInt32(&closeTimeoutSrv.state) != serverStateStopping {
		t.Fatal("state should remain stopping after close timeout")
	}
	close(closeBlock)
	deadline := time.Now().Add(time.Second)
	for closeCount.Load() < 16 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if closeCount.Load() < 16 {
		t.Fatalf("blocked OnClosed not released: %d", closeCount.Load())
	}
	if err := closeTimeoutSrv.Stop(context.Background()); err != nil {
		t.Fatalf("retry close timeout Stop: %v", err)
	}

	// wg wait timeout: state stays stopping, spaces retained, retry cleans up.
	wg := &sync.WaitGroup{}
	wg.Add(1)
	retryPool, err := pool.New(pool.Options{Size: 1, Logger: covDiscardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	wgTimeoutSrv := &Server{
		spaces:      NewMap[string, *Space](),
		serverMutex: new(sync.RWMutex),
		stopCh:      make(chan struct{}),
		wg:          wg,
		task:        retryPool,
		logger:      covDiscardLogger(),
	}
	spWG, _ := NewSpace("wg-space", nil)
	testAddServerSpace(wgTimeoutSrv, "wg-space", spWG)
	wgCtx, wgCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer wgCancel()
	if err := wgTimeoutSrv.Stop(wgCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wg timeout Stop err=%v", err)
	}
	if atomic.LoadInt32(&wgTimeoutSrv.state) != serverStateStopping {
		t.Fatal("state should remain stopping after wg timeout")
	}
	if wgTimeoutSrv.GetSpaces().Len() != 1 {
		t.Fatal("spaces should not be cleared before wg done")
	}
	wg.Done()
	if err := wgTimeoutSrv.Stop(context.Background()); err != nil {
		t.Fatalf("retry wg timeout Stop: %v", err)
	}
	if wgTimeoutSrv.GetSpaces().Len() != 0 || atomic.LoadInt32(&wgTimeoutSrv.state) != serverStateStopped {
		t.Fatal("retry wg stop did not complete cleanup")
	}

	// HttpServer Shutdown timeout keeps retryable state and can complete later.
	handlerStarted := make(chan struct{})
	handlerRelease := make(chan struct{})
	hs := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(handlerStarted)
		<-handlerRelease
	})}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go hs.Serve(ln)
	reqDone := make(chan struct{})
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String())
		if err == nil {
			resp.Body.Close()
		}
		close(reqDone)
	}()
	<-handlerStarted
	shutdownWG := &sync.WaitGroup{}
	shutdownWG.Add(1)
	shutdownSrv := &Server{
		state:       serverStateCreated,
		HttpServer:  hs,
		spaces:      NewMap[string, *Space](),
		stopCh:      make(chan struct{}),
		stopDone:    make(chan struct{}),
		wg:          shutdownWG,
		serverMutex: new(sync.RWMutex),
		logger:      covDiscardLogger(),
		OnError:     func(error) {},
	}
	spShutdown, _ := NewSpace("shutdown-space", nil)
	testAddServerSpace(shutdownSrv, "shutdown-space", spShutdown)
	timeoutCtx, timeoutCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer timeoutCancel()
	if err := shutdownSrv.Stop(timeoutCtx); err == nil {
		t.Fatal("Stop should report shutdown/wg errors")
	}
	if atomic.LoadInt32(&shutdownSrv.state) != serverStateStopping {
		t.Fatal("state should remain stopping after shutdown timeout")
	}
	if shutdownSrv.GetSpaces().Len() != 1 {
		t.Fatal("spaces should not be cleared after shutdown timeout")
	}
	shutdownWG.Done()
	close(handlerRelease)
	<-reqDone
	_ = hs.Close()
	retryCtx, retryCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer retryCancel()
	if err := shutdownSrv.Stop(retryCtx); err != nil {
		t.Fatalf("retry shutdown Stop: %v", err)
	}
	if shutdownSrv.GetSpaces().Len() != 0 {
		t.Fatal("spaces not cleared after retry shutdown Stop")
	}
}

func TestCovServerUpgradeBranches(t *testing.T) {
	logger := covDiscardLogger()

	// state stopping / stopped -> 503.
	stopping := &Server{state: serverStateStopping, logger: logger}
	req, rec := covHTTPExchange(http.MethodGet, "/")
	stopping.UpgradeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("stopping upgrade code=%d", rec.Code)
	}
	stopped := &Server{state: serverStateStopped, logger: logger}
	req, rec = covHTTPExchange(http.MethodGet, "/")
	stopped.UpgradeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("stopped upgrade code=%d", rec.Code)
	}

	// Missing Upgrade header -> 400.
	noUpgrade := &Server{state: serverStateCreated, logger: logger}
	req, rec = covHTTPExchange(http.MethodGet, "/")
	noUpgrade.UpgradeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("missing upgrade code=%d", rec.Code)
	}

	// Pre-upgrade connection limit -> 503.
	limitSrv := &Server{
		state:   serverStateCreated,
		logger:  logger,
		config:  &WSConfig{MaxConnections: 1},
		clients: NewMap[int64, *Client](),
	}
	limitSrv.clients.Insert(1, covNewClient(1, nil, nil))
	req, rec = covHTTPExchange(http.MethodGet, "/")
	limitSrv.UpgradeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("connection limit upgrade code=%d", rec.Code)
	}

	// Upgrade failure branch with custom Upgrader/CheckOrigin.
	badUp := &Server{
		state:  serverStateCreated,
		logger: logger,
		Upgrader: &websocket.Upgrader{
			CheckOrigin: func(*http.Request) bool { return true },
		},
	}
	req, _ = covHTTPExchange(http.MethodGet, "/")
	req.Header.Set("Upgrade", "websocket")
	badUp.UpgradeHTTP(rec, req)

	// Panic before upgrade (Request nil): recover with client nil and wsConn nil.
	panicPre := &Server{state: serverStateCreated, logger: logger}
	rec = httptest.NewRecorder()
	panicPre.UpgradeHTTP(rec, nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("panic pre upgrade code=%d", rec.Code)
	}
}

func TestCovServerUpgradeSuccessVariants(t *testing.T) {
	logger := covDiscardLogger()

	// Panic after upgrade with wsConn non-nil and client nil: s.id nil.
	panicWS := covManualServer()
	panicWS.id = nil
	panicWS.Upgrader = &websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	panicWS.CheckOrigin = func(*http.Request) bool { return true }
	tsPanic := httptest.NewServer(panicWS)
	func() {
		defer tsPanic.Close()
		conn, _, err := websocket.DefaultDialer.Dial("ws"+tsPanic.URL[len("http"):]+"/", nil)
		if err != nil {
			t.Fatalf("panic-after-upgrade dial: %v", err)
		}
		if conn == nil {
			t.Fatal("panic-after-upgrade dial returned nil conn")
		}
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		if _, _, err := conn.ReadMessage(); err == nil {
			t.Fatal("panic-after-upgrade connection should be closed")
		}
		_ = conn.Close()
	}()
	if task := panicWS.GetTask(); task != nil {
		_ = task.ReleaseContext(context.Background())
	}

	// NewServer with OnConnect capture + TrustProxy cases.
	cfg := covValidConfig()
	cfg.TrustProxy = true
	type connInfo struct {
		addr string
	}
	infoCh := make(chan connInfo, 4)
	cfg2 := covValidConfig()
	cfg2.TrustProxy = false
	_ = cfg2
	srv, err := NewServer(context.Background(), cfg, logger, nil, func(r *http.Request, c *Client) error {
		infoCh <- connInfo{addr: c.RemoteAddr}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.GetTask().ReleaseContext(context.Background())
	ts := httptest.NewServer(srv)
	defer ts.Close()
	wsURL := "ws" + ts.URL[len("http"):] + "/"
	dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	dial := func(headers http.Header) *websocket.Conn {
		conn, _, err := dialer.Dial(wsURL, headers)
		if err != nil {
			t.Fatalf("dial with headers %v failed: %v", headers, err)
		}
		return conn
	}
	conn1 := dial(http.Header{"X-Forwarded-For": {"1.2.3.4, 5.6.7.8"}})
	select {
	case info := <-infoCh:
		if info.addr != "5.6.7.8" {
			t.Fatalf("xff comma addr=%q", info.addr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("connect info timeout")
	}
	_ = conn1.Close()

	conn2 := dial(http.Header{"X-Forwarded-For": {"2.3.4.5"}})
	select {
	case info := <-infoCh:
		if info.addr != "2.3.4.5" {
			t.Fatalf("xff single addr=%q", info.addr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("connect info timeout")
	}
	_ = conn2.Close()

	conn3 := dial(http.Header{"X-Forwarded-For": {","}})
	select {
	case info := <-infoCh:
		if info.addr == "1.2.3.4" || info.addr == "" {
			t.Fatalf("xff empty-forwarded should keep remote addr, got %q", info.addr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("connect info timeout")
	}
	_ = conn3.Close()

	// OnConnect error branch.
	onErrCh := make(chan *Client, 1)
	onErrSrv := covManualServer()
	onErrSrv.OnConnect = func(_ *http.Request, c *Client) error {
		onErrCh <- c
		return errors.New("on connect error")
	}
	onErrSrv.Upgrader = &websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	onErrSrv.CheckOrigin = func(*http.Request) bool { return true }
	ts1 := httptest.NewServer(onErrSrv)
	connE, _, err := dialer.Dial("ws"+ts1.URL[len("http"):]+"/", nil)
	if err != nil {
		ts1.Close()
		t.Fatalf("on connect error dial: %v", err)
	}
	if connE == nil {
		ts1.Close()
		t.Fatal("on connect error dial returned nil conn")
	}
	_ = connE.Close()
	select {
	case c := <-onErrCh:
		deadline := time.Now().Add(time.Second)
		for c.getStatus() != CLOSED && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
	case <-time.After(2 * time.Second):
		ts1.Close()
		t.Fatal("OnConnect error callback timeout")
	}
	ts1.Close()

	// OnConnect closes client and returns nil -> closed branch inside lock.
	closedOnConnectSrv := covManualServer()
	closedCh := make(chan *Client, 1)
	closedOnConnectSrv.OnConnect = func(_ *http.Request, c *Client) error {
		_ = c.closeInternal(false)
		closedCh <- c
		return nil
	}
	closedOnConnectSrv.Upgrader = &websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	closedOnConnectSrv.CheckOrigin = func(*http.Request) bool { return true }
	ts2 := httptest.NewServer(closedOnConnectSrv)
	connC, _, err := dialer.Dial("ws"+ts2.URL[len("http"):]+"/", nil)
	if err != nil {
		ts2.Close()
		t.Fatalf("on connect closed dial: %v", err)
	}
	if connC == nil {
		ts2.Close()
		t.Fatal("on connect closed dial returned nil conn")
	}
	_ = connC.Close()
	select {
	case closedClient := <-closedCh:
		if closedClient.getStatus() != CLOSED {
			ts2.Close()
			t.Fatal("OnConnect closed client branch failed")
		}
	case <-time.After(2 * time.Second):
		ts2.Close()
		t.Fatal("OnConnect closed client callback timeout")
	}
	ts2.Close()

	// OnConnect clears clients -> clients nil/state branch.
	nilClientsSrv := covManualServer()
	nilClientsDone := make(chan struct{})
	nilClientsSrv.OnConnect = func(_ *http.Request, c *Client) error {
		nilClientsSrv.clients = nil
		close(nilClientsDone)
		return nil
	}
	nilClientsSrv.Upgrader = &websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	nilClientsSrv.CheckOrigin = func(*http.Request) bool { return true }
	ts3 := httptest.NewServer(nilClientsSrv)
	connN, _, err := dialer.Dial("ws"+ts3.URL[len("http"):]+"/", nil)
	if err != nil {
		ts3.Close()
		t.Fatalf("nil clients dial: %v", err)
	}
	if connN == nil {
		ts3.Close()
		t.Fatal("nil clients dial returned nil conn")
	}
	_ = connN.Close()
	select {
	case <-nilClientsDone:
	case <-time.After(2 * time.Second):
		ts3.Close()
		t.Fatal("nil clients OnConnect did not complete")
	}
	ts3.Close()

	// Config nil success path (no MaxMessageSize/TrustProxy branches), auth with nil config.
	cfgNilSrv := covManualServer()
	cfgNilSrv.config = nil
	cfgNilSrv.OnConnect = func(_ *http.Request, c *Client) error {
		c.SetAuth(true)
		return nil
	}
	cfgNilSrv.Upgrader = &websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	cfgNilSrv.CheckOrigin = func(*http.Request) bool { return true }
	ts4 := httptest.NewServer(cfgNilSrv)
	connNilCfg, _, err := dialer.Dial("ws"+ts4.URL[len("http"):]+"/", nil)
	if err != nil {
		ts4.Close()
		t.Fatalf("config nil dial: %v", err)
	}
	_ = connNilCfg.Close()
	time.Sleep(20 * time.Millisecond)
	cfgNilSrv.wg.Wait()
	ts4.Close()

	// OnConnect panic with client non-nil.
	panicClientSrv := covManualServer()
	panicCh := make(chan *Client, 1)
	panicClientSrv.OnConnect = func(_ *http.Request, c *Client) error {
		panicCh <- c
		panic(errors.New("onconnect panic"))
	}
	panicClientSrv.Upgrader = &websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	panicClientSrv.CheckOrigin = func(*http.Request) bool { return true }
	ts5 := httptest.NewServer(panicClientSrv)
	connP, _, err := dialer.Dial("ws"+ts5.URL[len("http"):]+"/", nil)
	if err != nil {
		ts5.Close()
		t.Fatalf("on connect panic dial: %v", err)
	}
	if connP == nil {
		ts5.Close()
		t.Fatal("on connect panic dial returned nil conn")
	}
	_ = connP.Close()
	select {
	case c := <-panicCh:
		deadline := time.Now().Add(time.Second)
		for c.getStatus() != CLOSED && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
	case <-time.After(2 * time.Second):
		ts5.Close()
		t.Fatal("OnConnect panic callback timeout")
	}
	ts5.Close()

	// ID generation error closes upgraded connection and does not register.
	idErrStarted := make(chan struct{})
	idErrSrv := covManualServer()
	idErrSrv.nextClientIDFn = func() (int64, error) {
		close(idErrStarted)
		return 0, errors.New("id error")
	}
	idErrSrv.Upgrader = &websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	idErrSrv.CheckOrigin = func(*http.Request) bool { return true }
	ts6 := httptest.NewServer(idErrSrv)
	connIDErr, _, err := dialer.Dial("ws"+ts6.URL[len("http"):]+"/", nil)
	if err != nil {
		ts6.Close()
		t.Fatalf("id error dial: %v", err)
	}
	if connIDErr == nil {
		ts6.Close()
		t.Fatal("id error dial returned nil conn")
	}
	select {
	case <-idErrStarted:
	case <-time.After(2 * time.Second):
		ts6.Close()
		t.Fatal("id error hook not called")
	}
	_ = connIDErr.SetReadDeadline(time.Now().Add(time.Second))
	if _, _, err := connIDErr.ReadMessage(); err == nil {
		ts6.Close()
		t.Fatal("id error connection should be closed")
	}
	_ = connIDErr.Close()
	if idErrSrv.clients.Len() != 0 {
		ts6.Close()
		t.Fatal("id error client should not register")
	}
	ts6.Close()

	// UUID generation error closes upgraded connection and does not register.
	uuidErrStarted := make(chan struct{})
	uuidErrSrv := covManualServer()
	uuidErrSrv.newClientUUIDFn = func() (string, error) {
		close(uuidErrStarted)
		return "", errors.New("uuid error")
	}
	uuidErrSrv.Upgrader = &websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	uuidErrSrv.CheckOrigin = func(*http.Request) bool { return true }
	ts7 := httptest.NewServer(uuidErrSrv)
	connUUIDErr, _, err := dialer.Dial("ws"+ts7.URL[len("http"):]+"/", nil)
	if err != nil {
		ts7.Close()
		t.Fatalf("uuid error dial: %v", err)
	}
	if connUUIDErr == nil {
		ts7.Close()
		t.Fatal("uuid error dial returned nil conn")
	}
	select {
	case <-uuidErrStarted:
	case <-time.After(2 * time.Second):
		ts7.Close()
		t.Fatal("uuid error hook not called")
	}
	_ = connUUIDErr.SetReadDeadline(time.Now().Add(time.Second))
	if _, _, err := connUUIDErr.ReadMessage(); err == nil {
		ts7.Close()
		t.Fatal("uuid error connection should be closed")
	}
	_ = connUUIDErr.Close()
	if uuidErrSrv.clients.Len() != 0 {
		ts7.Close()
		t.Fatal("uuid error client should not register")
	}
	ts7.Close()

	// Connection limit re-check under ServerMutex closes connection after OnConnect.
	lockLimitSrv := covManualServer()
	lockLimitSrv.config.MaxConnections = 1
	lockLimitClientCh := make(chan *Client, 1)
	lockLimitSrv.OnConnect = func(_ *http.Request, c *Client) error {
		lockLimitClientCh <- c
		lockLimitSrv.serverMutex.Lock()
		lockLimitSrv.clients.Insert(9999, covNewClient(9999, nil, nil))
		lockLimitSrv.serverMutex.Unlock()
		return nil
	}
	lockLimitSrv.Upgrader = &websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	lockLimitSrv.CheckOrigin = func(*http.Request) bool { return true }
	ts8 := httptest.NewServer(lockLimitSrv)
	connLockLimit, _, err := dialer.Dial("ws"+ts8.URL[len("http"):]+"/", nil)
	if err != nil {
		ts8.Close()
		t.Fatalf("lock limit dial: %v", err)
	}
	if connLockLimit == nil {
		ts8.Close()
		t.Fatal("lock limit dial returned nil conn")
	}
	_ = connLockLimit.Close()
	select {
	case c := <-lockLimitClientCh:
		deadline := time.Now().Add(time.Second)
		for c.getStatus() != CLOSED && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if c.getStatus() != CLOSED {
			ts8.Close()
			t.Fatal("lock limit client should be closed")
		}
	case <-time.After(2 * time.Second):
		ts8.Close()
		t.Fatal("lock limit callback timeout")
	}
	ts8.Close()

	// Authenticated after OnConnect with IdleTimeout > 0 and zero.
	for _, idle := range []int{1, 0} {
		authSrv := covManualServer()
		authSrv.config.IdleTimeout = idle
		authCh := make(chan *Client, 1)
		authSrv.OnConnect = func(_ *http.Request, c *Client) error {
			c.SetAuth(true)
			authCh <- c
			return nil
		}
		authSrv.Upgrader = &websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		authSrv.CheckOrigin = func(*http.Request) bool { return true }
		tsAuth := httptest.NewServer(authSrv)
		connAuth, _, err := dialer.Dial("ws"+tsAuth.URL[len("http"):]+"/", nil)
		if err != nil {
			tsAuth.Close()
			t.Fatalf("idle %d dial: %v", idle, err)
		}
		select {
		case <-authCh:
		case <-time.After(2 * time.Second):
			tsAuth.Close()
			t.Fatalf("idle %d auth callback timeout", idle)
		}
		_ = connAuth.Close()
		time.Sleep(20 * time.Millisecond)
		stopCtxAuth, cancelAuth := context.WithTimeout(context.Background(), 2*time.Second)
		_ = authSrv.Stop(stopCtxAuth)
		cancelAuth()
		tsAuth.Close()
	}
}
