package ws

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func testServerConfig() *WSConfig {
	return &WSConfig{
		ServerID:             1,
		Addr:                 "127.0.0.1:0",
		GoRoutineSize:        4,
		GoRoutineBlockSize:   4,
		IdleTimeout:          5,
		HeartbeatSleepTime:   20,
		HeartbeatTimeSeconds: 2,
		EnableHeartbeat:      false,
	}
}

func TestDesignServerLifecycle(t *testing.T) {
	srv, err := NewServer(context.Background(), testServerConfig(), slog.Default(), nil, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if srv.Addr() != "" {
		t.Fatalf("addr before Start = %q, want empty", srv.Addr())
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if srv.Addr() == "" {
		t.Fatal("addr after Start is empty")
	}
	if err := srv.Start(context.Background()); !errors.Is(err, ErrServerAlreadyStarted) {
		t.Fatalf("second Start err = %v, want ErrServerAlreadyStarted", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := srv.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := srv.Stop(ctx); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	if err := srv.Start(context.Background()); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("Start after Stop err = %v, want ErrServerClosed", err)
	}
}

func TestDesignDefaultOriginCheck(t *testing.T) {
	srv, err := NewServer(context.Background(), testServerConfig(), slog.Default(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop(context.Background())

	dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	header := http.Header{"Origin": {"http://evil.example"}}
	conn, resp, err := dialer.Dial("ws://"+srv.Addr()+"/", header)
	if err == nil {
		conn.Close()
		t.Fatal("cross-origin connection should be rejected")
	}
	if resp != nil {
		resp.Body.Close()
	}

	header = http.Header{"Origin": {"http://" + srv.Addr()}}
	conn, _, err = dialer.Dial("ws://"+srv.Addr()+"/", header)
	if err != nil {
		t.Fatalf("same-origin connection failed: %v", err)
	}
	conn.Close()
}

func TestDesignAllowAllOrigins(t *testing.T) {
	cfg := testServerConfig()
	cfg.AllowAllOrigins = true
	srv, err := NewServer(context.Background(), cfg, slog.Default(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop(context.Background())

	dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	header := http.Header{"Origin": {"http://evil.example"}}
	conn, _, err := dialer.Dial("ws://"+srv.Addr()+"/", header)
	if err != nil {
		t.Fatalf("AllowAllOrigins connection failed: %v", err)
	}
	conn.Close()
}

func TestDesignSpaceMembershipAndDelete(t *testing.T) {
	srv := &Server{
		clients:     NewMap[int64, *Client](),
		spaces:      NewMap[string, *Space](),
		data:        NewMap[string, any](),
		serverMutex: new(sync.RWMutex),
		OnClosed:    func(c *Client) error { return nil },
		config:      &WSConfig{},
	}
	c := NewWebSocketClient(1, "c", "/", PC_WEB, nil, srv)
	srv.clients.Insert(c.ID, c)

	space, err := NewSpace("room", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := space.Join(c); err != nil {
		t.Fatal(err)
	}
	if c.GetSpace("room") != space {
		t.Fatal("client space not synced after Space.Join")
	}
	if err := space.DeleteClient(c.ID); err != nil {
		t.Fatal(err)
	}
	if c.GetSpace("room") != nil {
		t.Fatal("client space not removed after Space.DeleteClient")
	}

	if err := srv.JoinSpace(space); err != nil {
		t.Fatal(err)
	}
	if err := c.JoinSpace(space); err != nil {
		t.Fatal(err)
	}
	if err := srv.DeleteSpace("room"); err != nil {
		t.Fatal(err)
	}
	if c.GetSpace("room") != nil {
		t.Fatal("client space not removed after DeleteSpace")
	}
	if srv.GetSpace("room") != nil {
		t.Fatal("space still exists after DeleteSpace")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDesignNegativeConfigRejected(t *testing.T) {
	cfg := testServerConfig()
	cfg.MaxMessageSize = -1
	if _, err := NewServer(context.Background(), cfg, slog.Default(), nil, nil); err == nil {
		t.Fatal("NewServer should reject negative max_message_size")
	}

	dir := t.TempDir()
	path := dir + "/config.json"
	if err := os.WriteFile(path, []byte(`{"addr":"127.0.0.1:0","max_message_size":-1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(path); err == nil {
		t.Fatal("LoadConfig should reject negative max_message_size")
	}
}

func TestDesignSendFlushAndCopy(t *testing.T) {
	up := websocket.Upgrader{}
	serverCh := make(chan *websocket.Conn, 1)
	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		serverCh <- conn
		<-release
	}))
	defer func() {
		close(release)
		ts.Close()
	}()
	clientConn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	serverConn := <-serverCh
	defer serverConn.Close()

	c := NewWebSocketClient(1, "flush", "/", PC_WEB, clientConn, nil)
	setRootClientProtocol(c, "v1", false)
	payload := []byte("hello")
	if err := c.SendBytes(&payload); err != nil {
		t.Fatal(err)
	}
	payload[0] = 'X'
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	serverConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	mt, data, err := serverConn.ReadMessage()
	if err != nil {
		t.Fatalf("read after send-close failed: %v", err)
	}
	if mt != websocket.BinaryMessage || string(data) != "hello" {
		t.Fatalf("got type=%d data=%q, want binary hello", mt, data)
	}
}

func TestReportErrorReentrantGuard(t *testing.T) {
	c := covNewClient(999, nil, nil)
	calls := 0
	c.OnError = func(EventError, error) {
		calls++
		c.reportError(CLOSE_ERROR, nil) // nil err ignored
		c.reportError(CLOSE_ERROR, errors.New("nested"))
	}
	c.reportError(PING_ERROR, errors.New("outer"))
	if calls != 1 {
		t.Fatalf("nested reportError should be suppressed, calls=%d", calls)
	}
}
