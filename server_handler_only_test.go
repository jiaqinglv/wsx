package ws

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func TestServerStartHandlerOnlyBranches(t *testing.T) {
	var nilSrv *Server
	if err := nilSrv.StartHandlerOnly(nil); err == nil {
		t.Fatal("nil server StartHandlerOnly should error")
	}

	runSrv := covManualServer()
	runSrv.state = serverStateRunning
	if err := runSrv.StartHandlerOnly(nil); !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("already running StartHandlerOnly err = %v", err)
	}
	stoppingSrv := covManualServer()
	stoppingSrv.state = serverStateStopping
	if err := stoppingSrv.StartHandlerOnly(nil); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("stopping StartHandlerOnly err = %v", err)
	}
	stoppedSrv := covManualServer()
	stoppedSrv.state = serverStateStopped
	if err := stoppedSrv.StartHandlerOnly(nil); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("stopped StartHandlerOnly err = %v", err)
	}

	noCfg := covManualServer()
	noCfg.config = nil
	noCfg.cfg = nil
	if err := noCfg.StartHandlerOnly(nil); err == nil {
		t.Fatal("StartHandlerOnly nil config should error")
	}

	badManualCfg := covManualServer()
	badManualCfg.cfg = nil
	badManualCfg.config = &WSConfig{Addr: ""}
	if err := badManualCfg.StartHandlerOnly(nil); err == nil {
		t.Fatal("StartHandlerOnly invalid manual config should error")
	}

	badSnapshotCfg := covManualServer()
	badSnapshotCfg.cfg = &WSConfig{Addr: ""}
	if err := badSnapshotCfg.StartHandlerOnly(nil); err == nil {
		t.Fatal("StartHandlerOnly invalid config snapshot should error")
	}

	noHTTP := covManualServer()
	noHTTP.cfg = nil
	noHTTP.config = covValidConfig()
	if err := noHTTP.StartHandlerOnly(nil); err == nil {
		t.Fatal("StartHandlerOnly nil HttpServer should error")
	}
}

func TestServerStartHandlerOnlyLifecycle(t *testing.T) {
	var listenCalls atomic.Int32
	manual := covManualServer()
	manual.cfg = nil
	manual.config = covValidConfig()
	manual.HttpServer = &http.Server{}
	manual.listenFn = func(string, string) (net.Listener, error) {
		listenCalls.Add(1)
		return nil, errors.New("listen should not be called")
	}

	if err := manual.StartHandlerOnly(nil); err != nil {
		t.Fatalf("StartHandlerOnly err = %v", err)
	}
	if listenCalls.Load() != 0 {
		t.Fatalf("listenFn called %d times in handler-only mode", listenCalls.Load())
	}
	if got := manual.Addr(); got != "" {
		t.Fatalf("handler-only Addr() = %q, want empty", got)
	}
	if manual.stateValue() != serverStateRunning {
		t.Fatalf("handler-only state = %d, want running", manual.stateValue())
	}
	// 与 Start 互斥：handler-only 启动后 Start/再次 StartHandlerOnly 均返回已启动。
	if err := manual.Start(nil); !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("Start after StartHandlerOnly err = %v", err)
	}
	if err := manual.StartHandlerOnly(nil); !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("second StartHandlerOnly err = %v", err)
	}
	if err := manual.Stop(context.Background()); err != nil {
		t.Fatalf("Stop after StartHandlerOnly err = %v", err)
	}
	if manual.stateValue() != serverStateStopped {
		t.Fatalf("state after Stop = %d, want stopped", manual.stateValue())
	}
	if listenCalls.Load() != 0 {
		t.Fatalf("listenFn called %d times after Stop", listenCalls.Load())
	}
	if err := manual.StartHandlerOnly(nil); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("StartHandlerOnly after Stop err = %v", err)
	}
}

func TestServerStartHandlerOnlyHeartbeat(t *testing.T) {
	var listenCalls atomic.Int32
	checks := make(chan struct{}, 1)
	hb := covManualServer()
	hb.cfg = nil
	hb.config = covValidConfig()
	hb.config.EnableHeartbeat = true
	hb.config.HeartbeatSleepTime = 1
	hb.EnableHeartbeat = true
	hb.HttpServer = &http.Server{}
	hb.listenFn = func(string, string) (net.Listener, error) {
		listenCalls.Add(1)
		return nil, errors.New("listen should not be called")
	}
	hb.heartbeatCheckFn = func(*Server) error {
		select {
		case checks <- struct{}{}:
		default:
		}
		return nil
	}

	if err := hb.StartHandlerOnly(context.Background()); err != nil {
		t.Fatalf("heartbeat StartHandlerOnly err = %v", err)
	}
	select {
	case <-checks:
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat did not run in handler-only mode")
	}
	if listenCalls.Load() != 0 {
		t.Fatalf("listenFn called %d times in handler-only heartbeat mode", listenCalls.Load())
	}
	if err := hb.Stop(context.Background()); err != nil {
		t.Fatalf("heartbeat Stop err = %v", err)
	}
	if hb.stateValue() != serverStateStopped {
		t.Fatalf("heartbeat state after Stop = %d, want stopped", hb.stateValue())
	}
}

func TestServerStartHandlerOnlyAndStartMutex(t *testing.T) {
	srv := covManualServer()
	srv.cfg = nil
	srv.config = covValidConfig()
	srv.EnableHeartbeat = false
	srv.HttpServer = &http.Server{Handler: http.NewServeMux()}
	srv.listenFn = func(string, string) (net.Listener, error) {
		return net.Listen("tcp", "127.0.0.1:0")
	}

	if err := srv.Start(nil); err != nil {
		t.Fatalf("Start err = %v", err)
	}
	if srv.Addr() == "" {
		t.Fatal("Start mode Addr() should not be empty")
	}
	ep, err := srv.Endpoint()
	if err != nil {
		t.Fatalf("Start mode Endpoint err = %v", err)
	}
	if ep.Scheme != "ws" || ep.Host != srv.Addr() {
		t.Fatalf("Start mode Endpoint = %q, Addr=%q", ep.String(), srv.Addr())
	}
	if err := srv.StartHandlerOnly(nil); !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("StartHandlerOnly after Start err = %v", err)
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop err = %v", err)
	}
	if srv.stateValue() != serverStateStopped {
		t.Fatalf("state after Stop = %d, want stopped", srv.stateValue())
	}
}

func TestServerStartHandlerOnlyEndpointAndStaleAddr(t *testing.T) {
	manual := covManualServer()
	manual.cfg = nil
	manual.config = covValidConfig()
	manual.HttpServer = &http.Server{}
	manual.addr = "stale"

	if err := manual.StartHandlerOnly(nil); err != nil {
		t.Fatalf("StartHandlerOnly err = %v", err)
	}
	defer func() {
		if err := manual.Stop(context.Background()); err != nil {
			t.Fatalf("Stop err = %v", err)
		}
	}()
	if got := manual.Addr(); got != "" {
		t.Fatalf("handler-only Addr() = %q, want empty", got)
	}
	ep, err := manual.Endpoint()
	if err == nil || ep != nil {
		t.Fatalf("handler-only Endpoint = %v, err=%v, want state error", ep, err)
	}
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Category != ErrorCategoryServer || apiErr.Code != ErrorCodeState {
		t.Fatalf("handler-only Endpoint err = %#v, want server/state error", err)
	}
	if _, err := manual.EndpointForRequest(nil); err == nil {
		t.Fatal("handler-only EndpointForRequest(nil) should error")
	}
	if u, err := manual.EndpointForRequest(&http.Request{Host: "example.com"}); err != nil || u.String() != "ws://example.com" {
		t.Fatalf("handler-only EndpointForRequest with host = %v, err=%v", u, err)
	}
}

type trackingListener struct {
	net.Listener
	closed atomic.Bool
}

func (l *trackingListener) Close() error {
	l.closed.Store(true)
	return l.Listener.Close()
}

func TestServerStartLifecycleFailureClosesListener(t *testing.T) {
	srv := covManualServer()
	srv.cfg = nil
	srv.config = covValidConfig()
	srv.HttpServer = &http.Server{}
	var tl *trackingListener
	srv.listenFn = func(string, string) (net.Listener, error) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		tl = &trackingListener{Listener: ln}
		atomic.StoreInt32(&srv.state, serverStateRunning)
		return tl, nil
	}
	if err := srv.Start(context.Background()); !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("Start after state race err = %v, want ErrServerAlreadyStarted", err)
	}
	if tl == nil || !tl.closed.Load() {
		t.Fatal("Start failure should close bound listener")
	}
	if got := srv.Addr(); got != "" {
		t.Fatalf("Addr() after Start failure = %q, want empty", got)
	}
}
