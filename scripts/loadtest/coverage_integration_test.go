package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
)

func freeTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func testLoadLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func stopEnvServer(e *env) {
	if e == nil || e.srv == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = e.srv.Stop(ctx)
	cancel()
}

func TestCoverageLocalEnvEndToEnd(t *testing.T) {
	addr := freeTCPAddr(t)
	cfg := &ws.WSConfig{Addr: addr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "v1"}
	ctx := context.Background()
	e, err := setupEnv(ctx, cfg, "ws://"+addr+"/", false, nil, nil, testLoadLogger(), "all")
	if err != nil {
		t.Fatalf("setupEnv: %v", err)
	}
	defer stopEnvServer(e)
	e.sourceIPs = []net.IP{net.ParseIP("127.0.0.1")}
	clients, failed := e.dialMany(1001, 2, 4, nil)
	if failed != 0 || len(clients) != 2 {
		t.Fatalf("dialMany = %d clients, %d failed", len(clients), failed)
	}
	e.connected.Store(int64(len(clients)))
	if timedOut := e.waitAuth(len(clients), 2*time.Second); timedOut {
		t.Fatal("waitAuth timed out")
	}
	clients, failed = e.dialMany(2001, 0, 0, clients)
	if failed != 0 || len(clients) != 2 {
		t.Fatalf("dialMany zero = %d,%d", len(clients), failed)
	}
	clients, failed = e.dialMany(2002, 1, 0, clients)
	if failed != 0 || len(clients) != 3 {
		t.Fatalf("dialMany workers<1 = %d,%d", len(clients), failed)
	}
	e.connected.Store(int64(len(clients)))
	if timedOut := e.waitAuth(len(clients), 2*time.Second); timedOut {
		t.Fatal("waitAuth 3 timed out")
	}

	// sendEcho fast/slow success and slow payload override.
	e.slowEchoPayloadSize = 32
	e.slowMode = "slow"
	e.slowRatio = 0.5
	var seq uint64
	e.sendEcho(clients[0], 1, &seq, false)
	e.sendEcho(clients[0], 2, &seq, true)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && (e.ctr.echoRecv.Load() < 2 || e.ctr.slowEchoSent.Load() < 1) {
		time.Sleep(5 * time.Millisecond)
	}
	if e.ctr.echoRecv.Load() < 2 || e.ctr.slowEchoSent.Load() < 1 {
		t.Fatalf("echo recv=%d slowSent=%d", e.ctr.echoRecv.Load(), e.ctr.slowEchoSent.Load())
	}

	// echoLoop immediate phase and stop during phase.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go e.echoLoop(clients[0], 1, 5*time.Millisecond, 15*time.Millisecond, true, stop, &wg)
	wg.Add(1)
	go e.echoLoop(clients[1], 2, time.Hour, time.Hour, true, stop, &wg)
	wg.Add(1)
	go e.echoLoop(clients[2], 3, 5*time.Millisecond, 0, false, stop, &wg)
	time.Sleep(40 * time.Millisecond)
	close(stop)
	wg.Wait()

	// sync broadcast loop tick and stop.
	e.broadcastOnce()
	waitUntil := time.Now().Add(2 * time.Second)
	for time.Now().Before(waitUntil) && e.ctr.bcastRecv.Load()+e.ctr.slowBcastRecv.Load() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if e.ctr.bcastSubmitted.Load() == 0 {
		t.Fatal("sync broadcast not submitted")
	}
	bcastStop := make(chan struct{})
	var bwg sync.WaitGroup
	bwg.Add(1)
	go e.broadcastLoop(bcastStop, &bwg, 5*time.Millisecond)
	time.Sleep(25 * time.Millisecond)
	close(bcastStop)
	bwg.Wait()

	// collectServerSnapshot and line rendering.
	ticks, ok := readCPUTicks()
	snap := collectServerSnapshot(e, time.Now().Add(-10*time.Millisecond), ticks, ok)
	if len(snap.line()) == 0 {
		t.Fatal("empty snapshot line")
	}

	// sendEcho error branch on closed client.
	_ = closeClients(clients, 2)
	e.sendEcho(clients[0], 9, &seq, false)
	e.sendEcho(clients[0], 9, &seq, true)
	if e.ctr.sendErrors.Load() == 0 || e.ctr.slowSendErrors.Load() == 0 {
		t.Fatalf("send error counters = %d,%d", e.ctr.sendErrors.Load(), e.ctr.slowSendErrors.Load())
	}
}

func TestCoverageAsyncBroadcastAndClientHelpers(t *testing.T) {
	addr := freeTCPAddr(t)
	cfg := &ws.WSConfig{Addr: addr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "v1", SpaceBroadcastAsyncEnabled: true}
	ctx := context.Background()
	e, err := setupEnv(ctx, cfg, "ws://"+addr+"/", false, nil, nil, testLoadLogger(), "all")
	if err != nil {
		t.Fatalf("setupEnv async: %v", err)
	}
	defer stopEnvServer(e)
	e.slowMode = "slow"
	e.slowRatio = 1
	e.slowDelay = time.Millisecond
	e.applyPayloadConfig(&config{echoPayloadSize: 64, broadcastPayloadSize: 64, slowEchoPayloadSize: 16})
	clients, failed := e.dialMany(3001, 1, 1, nil)
	if failed != 0 || len(clients) != 1 {
		t.Fatalf("dialMany slow = %d,%d", len(clients), failed)
	}
	e.connected.Store(1)
	if timedOut := e.waitAuth(1, 2*time.Second); timedOut {
		t.Fatal("async waitAuth timed out")
	}
	e.broadcastOnce()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && e.ctr.bcastSubmitted.Load() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if e.ctr.bcastSubmitted.Load() != 1 {
		t.Fatalf("async broadcast submitted = %d errors=%d", e.ctr.bcastSubmitted.Load(), e.ctr.bcastErrors.Load())
	}
	_ = closeClients(clients, 1)

	// setupClientEnv + closeClients helper branches + waitAuth edge branches.
	ce := setupClientEnv(ctx, cfg, "ws://"+addr+"/", false, nil, nil, testLoadLogger())
	if ce.role != "client" || ce.heartbeat <= 0 {
		t.Fatalf("setupClientEnv = %+v", ce)
	}
	ce.ctr.authAck.Add(1)
	if timedOut := ce.waitAuth(1, time.Second); timedOut {
		t.Fatal("waitAuth already satisfied timed out")
	}
	if timedOut := ce.waitAuth(2, time.Millisecond); !timedOut {
		t.Fatal("waitAuth timeout should report true")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	ce.ctx = canceled
	if timedOut := ce.waitAuth(50, time.Second); !timedOut {
		t.Fatal("waitAuth canceled should report true")
	}
	if closeClients(nil, 1) != 0 {
		t.Fatal("closeClients empty should be 0")
	}
	if closeClients([]*connect.ClientConnect{nil, nil}, 0) < 0 {
		t.Fatal("closeClients invalid duration")
	}
	if closeClients([]*connect.ClientConnect{nil}, 5) < 0 {
		t.Fatal("closeClients workers>len invalid duration")
	}

	// dialMany context-canceled and dial failure branches.
	ce.ctx = canceled
	if out, failed := ce.dialMany(4001, 1, 1, nil); failed != 1 || len(out) != 0 {
		t.Fatalf("dialMany canceled = %d,%d", len(out), failed)
	}
	ce.ctx = ctx
	ce.connURL = "ws://127.0.0.1:1/"
	if _, failed := ce.dialMany(4002, 1, 1, nil); failed != 1 {
		t.Fatalf("dialMany bad url failed = %d", failed)
	}
	if _, err := ce.dialClient(ctx, 5, false); err == nil {
		t.Fatal("dialClient bad url should fail")
	}
	// observeServerBroadcast / serverBroadcastSummary on client env (nil store).
	ce.observeServerBroadcast(time.Now())
	if ce.serverBroadcastSummary().calls != 0 {
		t.Fatal("client env server summary")
	}
}

func TestCoverageRunLoadLocalAll(t *testing.T) {
	addr := freeTCPAddr(t)
	wsCfg := &ws.WSConfig{Addr: addr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 11, ProtocolVersion: "v1"}
	ctx := context.Background()
	e, err := setupEnv(ctx, wsCfg, "ws://"+addr+"/", false, nil, nil, testLoadLogger(), "all")
	if err != nil {
		t.Fatalf("setupEnv: %v", err)
	}
	e.applySlowConsumerConfig(&config{slowConsumerMode: "slow", slowConsumerRatio: 0.5, slowConsumerDelay: time.Millisecond})
	out := filepath.Join(t.TempDir(), "load.txt")
	cfg := &config{
		role: "all", profile: "performance", configPath: "cfg", mode: "load",
		clients: 2, duration: 150 * time.Millisecond, rate: 20,
		broadcastInterval: 20 * time.Millisecond, broadcastSettleTimeout: 100 * time.Millisecond,
		rampWorkers: 2, staggerEcho: true,
		echoPayloadSize: echoPayloadLen, broadcastPayloadSize: echoPayloadLen,
		slowConsumerMode: "slow", slowConsumerRatio: 0.5, slowConsumerDelay: time.Millisecond,
		maxGoroutines: 10000, outPath: out,
	}
	code := runLoad(ctx, cfg, e, addr, "ws")
	if code != 0 {
		t.Fatalf("runLoad all code=%d", code)
	}
	if _, err := os.Stat(out); err != nil {
		t.Fatalf("runLoad out: %v", err)
	}
}

func TestCoverageRunRampLocalAll(t *testing.T) {
	addr := freeTCPAddr(t)
	wsCfg := &ws.WSConfig{Addr: addr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 11, ProtocolVersion: "v1"}
	ctx := context.Background()
	e, err := setupEnv(ctx, wsCfg, "ws://"+addr+"/", false, nil, nil, testLoadLogger(), "all")
	if err != nil {
		t.Fatalf("setupEnv: %v", err)
	}
	out := filepath.Join(t.TempDir(), "ramp.json")
	cfg := &config{
		role: "all", profile: "performance", configPath: "cfg", mode: "ramp",
		stages: []int{2, 1}, stagesRaw: "2,1", hold: 60 * time.Millisecond,
		sendInterval: 20 * time.Millisecond, broadcastInterval: 20 * time.Millisecond,
		broadcastSettleTimeout: 100 * time.Millisecond, rampWorkers: 2, staggerEcho: true,
		echoPayloadSize: echoPayloadLen, broadcastPayloadSize: echoPayloadLen,
		maxGoroutines: 10000, outPath: out,
	}
	code := runRamp(ctx, cfg, e, addr, "ws")
	if code != 0 {
		t.Fatalf("runRamp all code=%d", code)
	}
	if _, err := os.Stat(out); err != nil {
		t.Fatalf("runRamp out: %v", err)
	}
}

func TestCoverageRunServerDurationAndSignal(t *testing.T) {
	for _, tc := range []struct {
		name             string
		statsInterval    time.Duration
		serverDuration   time.Duration
		cancelBeforeCall bool
	}{
		{"duration-with-stats", 10 * time.Millisecond, 35 * time.Millisecond, false},
		{"signal-no-stats", 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := freeTCPAddr(t)
			wsCfg := &ws.WSConfig{Addr: addr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "v1"}
			ctx := context.Background()
			e, err := setupEnv(ctx, wsCfg, "ws://"+addr+"/", false, nil, nil, testLoadLogger(), "server")
			if err != nil {
				t.Fatalf("setupEnv: %v", err)
			}
			out := filepath.Join(t.TempDir(), "server.json")
			cfg := &config{
				role: "server", profile: "performance", configPath: "cfg", mode: "load",
				broadcastInterval: 10 * time.Millisecond, statsInterval: tc.statsInterval,
				serverDuration: tc.serverDuration, outPath: out,
			}
			runCtx := ctx
			if tc.cancelBeforeCall {
				c, cancel := context.WithCancel(ctx)
				cancel()
				runCtx = c
			}
			code := runServer(runCtx, cfg, e, addr, "ws")
			if code != 0 {
				t.Fatalf("runServer code=%d", code)
			}
			if _, err := os.Stat(out); err != nil {
				t.Fatalf("runServer out: %v", err)
			}
		})
	}
}

func TestCoverageRunCommandAndMain(t *testing.T) {
	// run: config load failure, security missing cert, invalid parse.
	if code := run(context.Background(), []string{"-config", "missing-config.json"}); code != 1 {
		t.Fatalf("run missing config code=%d", code)
	}
	if code := run(context.Background(), []string{"-profile", "security", "-config", "../../example/config.security.json"}); code != 2 {
		t.Fatalf("run security missing cert code=%d", code)
	}
	if code := run(context.Background(), []string{"-profile", "bad"}); code != 2 {
		t.Fatalf("run parse error code=%d", code)
	}

	// main non-zero path via exitProcess stub.
	oldExit := exitProcess
	oldArgs := os.Args
	defer func() {
		exitProcess = oldExit
		os.Args = oldArgs
	}()
	var exitCode int
	exitProcess = func(code int) { exitCode = code }
	os.Args = []string{"loadtest", "-profile", "bad"}
	main()
	if exitCode != 2 {
		t.Fatalf("main exit code=%d want 2", exitCode)
	}

	// main zero path with a tiny server run.
	addr := freeTCPAddr(t)
	os.Args = []string{
		"loadtest",
		"-role", "server",
		"-config", "../../example/config.performance.json",
		"-listen", addr,
		"-server-duration", "20ms",
		"-stats-interval", "0",
		"-broadcast-interval", "10ms",
	}
	exitCode = 0
	main()
	if exitCode != 0 {
		t.Fatalf("main healthy exit code=%d", exitCode)
	}

	// run client load path via command against a local role=server env.
	srvAddr := freeTCPAddr(t)
	srvCfg := &ws.WSConfig{Addr: srvAddr, HeartbeatTimeSeconds: 30, AuthTimeoutSeconds: 5, ProtocolVersion: "auto"}
	srvEnv, err := setupEnv(context.Background(), srvCfg, "ws://"+srvAddr+"/", false, nil, nil, testLoadLogger(), "server")
	if err != nil {
		t.Fatalf("setupEnv server: %v", err)
	}
	bcastStop := make(chan struct{})
	var bwg sync.WaitGroup
	bwg.Add(1)
	go srvEnv.broadcastLoop(bcastStop, &bwg, 20*time.Millisecond)
	defer func() {
		close(bcastStop)
		bwg.Wait()
		stopEnvServer(srvEnv)
	}()
	clientOut := filepath.Join(t.TempDir(), "client.json")
	clientCode := run(context.Background(), []string{
		"-role", "client",
		"-server-url", "ws://" + srvAddr + "/",
		"-config", "../../example/config.performance.json",
		"-mode", "load",
		"-clients", "1",
		"-duration", "200ms",
		"-rate", "10",
		"-broadcast-interval", "20ms",
		"-broadcast-settle-timeout", "100ms",
		"-stagger-echo=false",
		"-out", clientOut,
	})
	if clientCode != 0 {
		t.Fatalf("client run code=%d", clientCode)
	}
	if _, err := os.Stat(clientOut); err != nil {
		t.Fatalf("client out: %v", err)
	}

	// run server path via command.
	serverAddr := freeTCPAddr(t)
	serverOut := filepath.Join(t.TempDir(), "server-cmd.json")
	serverCode := run(context.Background(), []string{
		"-role", "server",
		"-config", "../../example/config.performance.json",
		"-listen", serverAddr,
		"-server-duration", "20ms",
		"-stats-interval", "0",
		"-broadcast-interval", "10ms",
		"-out", serverOut,
		"-write-model", "pool",
		"-write-workers", "2",
	})
	if serverCode != 0 {
		t.Fatalf("server run code=%d", serverCode)
	}
}
