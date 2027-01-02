package ws_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
)

func stateOwnershipLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func stateOwnershipServer(t *testing.T, onConnect ws.OnConnectHandle) *ws.Server {
	t.Helper()
	cfg := &ws.WSConfig{
		Addr:              "127.0.0.1:0",
		DefaultAcceptAuth: true,
		IdleTimeout:       -1,
	}
	srv, err := ws.NewServer(context.Background(), cfg, stateOwnershipLogger(), nil, onConnect)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	return srv
}

func waitExternalCondition(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("condition not met: %s", what)
		}
		runtime.Gosched()
	}
}

func TestStateOwnershipStopAndCloseExternal(t *testing.T) {
	connected := make(chan *ws.Client, 4)
	srv := stateOwnershipServer(t, func(*http.Request, *ws.Client) error {
		return nil
	})
	// OnConnect 回调在注册后执行；用缓冲通道捕获连接后的客户端快照。
	srv.OnConnect = func(_ *http.Request, c *ws.Client) error {
		connected <- c
		return nil
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})

	endpoint, err := srv.Endpoint()
	if err != nil {
		t.Fatalf("Endpoint: %v", err)
	}
	dialConn, _, err := websocket.DefaultDialer.Dial(endpoint.String(), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = dialConn.Close() }()

	var client *ws.Client
	select {
	case client = <-connected:
	case <-time.After(3 * time.Second):
		t.Fatal("OnConnect not called")
	}
	if client == nil {
		t.Fatal("OnConnect client is nil")
	}
	waitExternalCondition(t, "client registered", func() bool {
		got, lookupErr := srv.LookupClient(client.GetID())
		return lookupErr == nil && got == client
	})
	if snap := client.Snapshot(); snap.ID != client.GetID() || snap.Status != ws.CONNECTED {
		t.Fatalf("client snapshot = %+v", snap)
	}

	const workers = 8
	start := make(chan struct{})
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			errs <- srv.Stop(ctx)
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for stopErr := range errs {
		if stopErr != nil {
			t.Fatalf("concurrent Stop: %v", stopErr)
		}
	}

	st := srv.Stats()
	if st.StopAttempts != 1 || st.Stopping || st.StopLastErrorStage != "" {
		t.Fatalf("stats after Stop = %+v", st)
	}
	if client.GetStatus() != ws.CLOSED {
		t.Fatalf("client status after Stop = %v, want CLOSED", client.GetStatus())
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("repeated Stop = %v", err)
	}
	if again := srv.Stats(); again.StopAttempts != st.StopAttempts || again.State != st.State {
		t.Fatalf("repeated Stop changed state: %+v -> %+v", st, again)
	}
	if err := srv.Start(context.Background()); !errors.Is(err, ws.ErrServerClosed) {
		t.Fatalf("Start after Stop = %v, want ErrServerClosed", err)
	}
}

func TestStateOwnershipSpaceConsistencyExternal(t *testing.T) {
	srv := stateOwnershipServer(t, nil)
	space, err := ws.NewSpace("state-ownership-room", nil)
	if err != nil {
		t.Fatalf("NewSpace: %v", err)
	}
	if err := srv.JoinSpace(space); err != nil {
		t.Fatalf("JoinSpace: %v", err)
	}
	if !srv.HasSpace(space.GetName()) || srv.SpaceCount() != 1 {
		t.Fatalf("server space registry = %d, has=%v", srv.SpaceCount(), srv.HasSpace(space.GetName()))
	}

	primary := ws.NewWebSocketClient(81001, "primary", "/", ws.PC_WEB, nil, srv)
	if err := primary.JoinSpace(space); err != nil {
		t.Fatalf("primary JoinSpace: %v", err)
	}
	if !space.HasClient(primary.GetID()) || space.MemberCount() != 1 {
		t.Fatalf("primary membership count=%d has=%v", space.MemberCount(), space.HasClient(primary.GetID()))
	}
	members := space.SnapshotMembers()
	if len(members) != 1 || members[0].ClientID != primary.GetID() || members[0].Client != primary || members[0].Token == 0 {
		t.Fatalf("members snapshot = %+v", members)
	}
	if got := primary.GetSpace(space.GetName()); got != space {
		t.Fatalf("client GetSpace = %v, want %v", got, space)
	}
	if snap := primary.SnapshotSpaces(); len(snap) != 1 || snap[0] != space {
		t.Fatalf("client SnapshotSpaces = %v", snap)
	}
	if err := primary.JoinSpace(space); err == nil {
		t.Fatal("duplicate JoinSpace unexpectedly succeeded")
	}
	if space.MemberCount() != 1 {
		t.Fatalf("duplicate JoinSpace mutated count = %d", space.MemberCount())
	}

	const extra = 16
	clients := make([]*ws.Client, extra)
	for i := range clients {
		id := int64(81010 + i)
		clients[i] = ws.NewWebSocketClient(id, "member", "/", ws.PC_WEB, nil, srv)
	}
	start := make(chan struct{})
	errCh := make(chan error, extra)
	var wg sync.WaitGroup
	for _, c := range clients {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errCh <- c.JoinSpace(space)
		}()
	}
	close(start)
	wg.Wait()
	close(errCh)
	for joinErr := range errCh {
		if joinErr != nil {
			t.Fatalf("concurrent JoinSpace: %v", joinErr)
		}
	}
	if got := space.MemberCount(); got != extra+1 {
		t.Fatalf("member count after concurrent join = %d, want %d", got, extra+1)
	}
	if got := len(space.GetClientsArray()); got != extra+1 {
		t.Fatalf("GetClientsArray len = %d, want %d", got, extra+1)
	}

	startExit := make(chan struct{})
	exitErrCh := make(chan error, extra)
	var exitWG sync.WaitGroup
	for _, c := range clients {
		c := c
		exitWG.Add(1)
		go func() {
			defer exitWG.Done()
			<-startExit
			exitErrCh <- c.ExitSpace(space.GetName())
		}()
	}
	close(startExit)
	exitWG.Wait()
	close(exitErrCh)
	for exitErr := range exitErrCh {
		if exitErr != nil {
			t.Fatalf("concurrent ExitSpace: %v", exitErr)
		}
	}
	if got := space.MemberCount(); got != 1 || !space.HasClient(primary.GetID()) {
		t.Fatalf("member count after exits = %d", got)
	}

	if err := srv.DeleteSpace(space.GetName()); err != nil {
		t.Fatalf("DeleteSpace: %v", err)
	}
	if space.MemberCount() != 0 || primary.GetSpace(space.GetName()) != nil {
		t.Fatalf("post-delete count=%d client space=%v", space.MemberCount(), primary.GetSpace(space.GetName()))
	}
	if got := srv.SnapshotSpaces(); len(got) != 0 {
		t.Fatalf("server SnapshotSpaces after delete = %v", got)
	}
	if err := primary.JoinSpace(space); err == nil {
		t.Fatal("JoinSpace on deleted space unexpectedly succeeded")
	}
}

func TestStateOwnershipReconnectExternal(t *testing.T) {
	connected := make(chan *ws.Client, 8)
	srv := stateOwnershipServer(t, func(_ *http.Request, c *ws.Client) error {
		connected <- c
		return nil
	})
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	endpoint, err := srv.Endpoint()
	if err != nil {
		t.Fatalf("Endpoint: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rc, err := connect.NewReconnectClient(ctx, connect.ReconnectConfig{
		Client: connect.ClientConfig{
			ConnectUrl:    endpoint.String(),
			HeartbeatTime: time.Minute,
			Logger:        stateOwnershipLogger(),
		},
		MinBackoff:     time.Millisecond,
		MaxBackoff:     5 * time.Millisecond,
		Multiplier:     1,
		Jitter:         -1,
		StableDuration: time.Hour,
		MaxRetries:     20,
		Logger:         stateOwnershipLogger(),
	})
	if err != nil {
		t.Fatalf("NewReconnectClient: %v", err)
	}
	if err := rc.Start(); err != nil {
		t.Fatalf("ReconnectClient.Start: %v", err)
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer closeCancel()
		_ = rc.CloseContext(closeCtx)
	}()

	var first *ws.Client
	select {
	case first = <-connected:
	case <-time.After(3 * time.Second):
		t.Fatal("initial connection not established")
	}
	if err := first.Close(); err != nil {
		t.Fatalf("server close first connection: %v", err)
	}
	var second *ws.Client
	select {
	case second = <-connected:
	case <-time.After(3 * time.Second):
		t.Fatal("reconnect did not establish a new connection")
	}
	if second == nil || second == first || second.GetID() == first.GetID() {
		t.Fatalf("reconnect identity mismatch first=%v second=%v", first, second)
	}
	waitExternalCondition(t, "reconnected client registered", func() bool {
		got, lookupErr := srv.LookupClient(second.GetID())
		return lookupErr == nil && got == second
	})
}
