package connect

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

func TestClientConnectAccessorsNilReceiver(t *testing.T) {
	var nilClient *ClientConnect
	snap := nilClient.Snapshot()
	if snap != (ClientConnectSnapshot{Status: ws.CLOSED}) {
		t.Fatalf("nil ClientConnect Snapshot = %+v", snap)
	}
	if got := nilClient.GetName(); got != "" {
		t.Fatalf("nil ClientConnect GetName = %q", got)
	}
	if got := nilClient.GetStatus(); got != ws.CLOSED {
		t.Fatalf("nil ClientConnect GetStatus = %v, want CLOSED", got)
	}
	if nilClient.IsAuthenticated() {
		t.Fatal("nil ClientConnect IsAuthenticated = true, want false")
	}
	if got := nilClient.GetHeartbeatTimeStamp(); got != 0 {
		t.Fatalf("nil ClientConnect GetHeartbeatTimeStamp = %v, want 0", got)
	}
}

func TestClientConnectAccessorsZeroAndManual(t *testing.T) {
	// 完全零值客户端（无锁）走直接读取分支。
	zero := &ClientConnect{}
	if snap := zero.Snapshot(); snap != (ClientConnectSnapshot{}) {
		t.Fatalf("zero ClientConnect Snapshot = %+v", snap)
	}
	if got := zero.GetName(); got != "" {
		t.Fatalf("zero ClientConnect GetName = %q", got)
	}
	if got := zero.GetStatus(); got != ws.ClientStatus(0) {
		t.Fatalf("zero ClientConnect GetStatus = %v, want zero value", got)
	}
	if zero.IsAuthenticated() {
		t.Fatal("zero ClientConnect IsAuthenticated = true, want false")
	}
	if got := zero.GetHeartbeatTimeStamp(); got != 0 {
		t.Fatalf("zero ClientConnect GetHeartbeatTimeStamp = %v, want 0", got)
	}

	// 零值但带锁客户端同样安全。
	zeroLocked := &ClientConnect{rwMutex: new(sync.RWMutex)}
	if snap := zeroLocked.Snapshot(); snap != (ClientConnectSnapshot{}) {
		t.Fatalf("zero locked ClientConnect Snapshot = %+v", snap)
	}
	if got := zeroLocked.GetName(); got != "" {
		t.Fatalf("zero locked ClientConnect GetName = %q", got)
	}
	if got := zeroLocked.GetStatus(); got != ws.ClientStatus(0) {
		t.Fatalf("zero locked ClientConnect GetStatus = %v, want zero value", got)
	}
	if zeroLocked.IsAuthenticated() {
		t.Fatal("zero locked ClientConnect IsAuthenticated = true, want false")
	}
	if got := zeroLocked.GetHeartbeatTimeStamp(); got != 0 {
		t.Fatalf("zero locked ClientConnect GetHeartbeatTimeStamp = %v, want 0", got)
	}

	// 手工构造、无锁但带字段值的客户端（直接读取分支）。
	connectAt := time.Unix(110, 0)
	heartbeatAt := time.Unix(220, 0)
	manual := &ClientConnect{
		id:                 8,
		name:               "manual",
		clientType:         ws.PC_WEB,
		status:             ws.CLOSED,
		authReady:          true,
		connectTime:        connectAt,
		heartbeatTime:      heartbeatAt,
		heartbeatTimeStamp: 5 * time.Second,
		traceID:            "manual-trace",
		spanID:             "manual-span",
		traceFlags:         0x02,
	}
	want := ClientConnectSnapshot{
		ID:                 8,
		Name:               "manual",
		Type:               ws.PC_WEB,
		Status:             ws.CLOSED,
		IsAuth:             true,
		HasConn:            false,
		ConnectTime:        connectAt,
		HeartbeatTime:      heartbeatAt,
		HeartbeatTimeStamp: 5 * time.Second,
		TraceID:            "manual-trace",
		SpanID:             "manual-span",
		TraceFlags:         0x02,
	}
	if got := manual.Snapshot(); got != want {
		t.Fatalf("manual ClientConnect Snapshot = %+v, want %+v", got, want)
	}
	if got := manual.GetName(); got != "manual" {
		t.Fatalf("manual ClientConnect GetName = %q", got)
	}
	if got := manual.GetStatus(); got != ws.CLOSED {
		t.Fatalf("manual ClientConnect GetStatus = %v, want CLOSED", got)
	}
	if !manual.IsAuthenticated() {
		t.Fatal("manual ClientConnect IsAuthenticated = false, want true")
	}
	if got := manual.GetHeartbeatTimeStamp(); got != 5*time.Second {
		t.Fatalf("manual ClientConnect GetHeartbeatTimeStamp = %v, want 5s", got)
	}
}

func TestClientConnectAccessorsPopulatedAndSnapshotCopy(t *testing.T) {
	connectAt := time.Unix(100, 0)
	heartbeatAt := time.Unix(200, 0)
	const rawURL = "wss://alice:supersecret@example.com/ws?token=topsecret"
	client := &ClientConnect{
		id:                 42,
		name:               "alice",
		clientType:         ws.PHONE,
		status:             ws.CONNECTED,
		authReady:          true,
		connectTime:        connectAt,
		heartbeatTime:      heartbeatAt,
		heartbeatTimeStamp: 15 * time.Second,
		conn:               new(websocket.Conn),
		rwMutex:            new(sync.RWMutex),
		rawURL:             rawURL,
		traceID:            "0123456789abcdef0123456789abcdef",
		spanID:             "0123456789abcdef",
		traceFlags:         0x01,
	}

	want := ClientConnectSnapshot{
		ID:                 42,
		Name:               "alice",
		Type:               ws.PHONE,
		Status:             ws.CONNECTED,
		IsAuth:             true,
		HasConn:            true,
		ConnectTime:        connectAt,
		HeartbeatTime:      heartbeatAt,
		HeartbeatTimeStamp: 15 * time.Second,
		TraceID:            "0123456789abcdef0123456789abcdef",
		SpanID:             "0123456789abcdef",
		TraceFlags:         0x01,
	}
	snap := client.Snapshot()
	if snap != want {
		t.Fatalf("ClientConnect Snapshot = %+v, want %+v", snap, want)
	}
	if got := client.GetName(); got != "alice" {
		t.Fatalf("GetName = %q", got)
	}
	if got := client.GetStatus(); got != ws.CONNECTED {
		t.Fatalf("GetStatus = %v, want CONNECTED", got)
	}
	if !client.IsAuthenticated() {
		t.Fatal("IsAuthenticated = false, want true")
	}
	if got := client.GetHeartbeatTimeStamp(); got != 15*time.Second {
		t.Fatalf("GetHeartbeatTimeStamp = %v, want 15s", got)
	}

	// 快照为值拷贝，后续修改客户端字段不影响已获取快照。
	newHeartbeat := time.Unix(500, 0)
	client.rwMutex.Lock()
	client.id = 43
	client.name = "bob"
	client.clientType = ws.DEVICE
	client.status = ws.CLOSED
	client.authReady = false
	client.connectTime = time.Unix(300, 0)
	client.heartbeatTime = newHeartbeat
	client.heartbeatTimeStamp = 30 * time.Second
	client.conn = nil
	client.rawURL = "wss://changed:othersecret@example.com/ws?token=changedsecret"
	client.traceID = "changed-trace"
	client.spanID = "changed-span"
	client.traceFlags = 0x09
	client.rwMutex.Unlock()

	if snap != want {
		t.Fatalf("snapshot changed after client mutation: got %+v, want %+v", snap, want)
	}
	updated := client.Snapshot()
	if updated.ID != 43 || updated.Name != "bob" || updated.Type != ws.DEVICE ||
		updated.Status != ws.CLOSED || updated.IsAuth || updated.HasConn ||
		updated.ConnectTime != time.Unix(300, 0) || updated.HeartbeatTime != newHeartbeat ||
		updated.HeartbeatTimeStamp != 30*time.Second ||
		updated.TraceID != "changed-trace" || updated.SpanID != "changed-span" || updated.TraceFlags != 0x09 {
		t.Fatalf("updated ClientConnect Snapshot = %+v", updated)
	}
	if client.GetName() != "bob" || client.GetStatus() != ws.CLOSED || client.IsAuthenticated() {
		t.Fatalf("updated accessors name=%q status=%v auth=%v", client.GetName(), client.GetStatus(), client.IsAuthenticated())
	}
	if got := client.GetHeartbeatTimeStamp(); got != 30*time.Second {
		t.Fatalf("updated GetHeartbeatTimeStamp = %v, want 30s", got)
	}

	// 快照不得泄露 rawURL（userinfo/path token/query token）且不含连接句柄。
	rendered := fmt.Sprintf("%+v", snap)
	for _, secret := range []string{rawURL, "supersecret", "topsecret", "alice:supersecret", "example.com"} {
		if strings.Contains(rendered, secret) {
			t.Fatalf("snapshot leaked %q: %s", secret, rendered)
		}
	}
	renderedUpdated := fmt.Sprintf("%+v", updated)
	for _, secret := range []string{"othersecret", "changedsecret", "changed:othersecret", "example.com"} {
		if strings.Contains(renderedUpdated, secret) {
			t.Fatalf("updated snapshot leaked %q: %s", secret, renderedUpdated)
		}
	}
}

func TestClientConnectAccessorsSnapshotHasConnIndependent(t *testing.T) {
	withConn := &ClientConnect{id: 1, rwMutex: new(sync.RWMutex), conn: new(websocket.Conn)}
	if snap := withConn.Snapshot(); !snap.HasConn {
		t.Fatal("Snapshot HasConn = false, want true")
	}
	withoutConn := &ClientConnect{id: 2, rwMutex: new(sync.RWMutex)}
	if snap := withoutConn.Snapshot(); snap.HasConn {
		t.Fatal("Snapshot HasConn = true, want false")
	}
}

func TestClientConnectAccessorsConcurrentRace(t *testing.T) {
	client := &ClientConnect{
		id:            7,
		name:          "concurrent",
		clientType:    ws.PC_WEB,
		status:        ws.CONNECTED,
		authReady:     false,
		connectTime:   time.Unix(1, 0),
		heartbeatTime: time.Unix(2, 0),
		conn:          new(websocket.Conn),
		rwMutex:       new(sync.RWMutex),
		traceID:       "trace",
		spanID:        "span",
		traceFlags:    0x01,
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				client.rwMutex.Lock()
				client.heartbeatTime = time.Unix(int64(j+worker), 0)
				client.authReady = j%2 == 0
				client.name = fmt.Sprintf("name-%d-%d", worker, j)
				if j%2 == 0 {
					client.status = ws.CONNECTED
				} else {
					client.status = ws.CLOSEING
				}
				client.rwMutex.Unlock()
				client.updateHeartbeat()
				client.markAuthReady()
			}
		}(i)
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				snap := client.Snapshot()
				if snap.ID != 7 || snap.Type != ws.PC_WEB || !snap.HasConn ||
					snap.TraceID != "trace" || snap.SpanID != "span" || snap.TraceFlags != 0x01 {
					t.Errorf("inconsistent snapshot: %+v", snap)
					return
				}
				_ = client.GetName()
				_ = client.GetStatus()
				_ = client.IsAuthenticated()
				_ = client.GetHeartbeatTimeStamp()
			}
		}()
	}
	wg.Wait()
}

func TestClientConnectGovernanceAccessors(t *testing.T) {
	var nilClient *ClientConnect
	if nilClient.GetID() != 0 {
		t.Fatal("nil ClientConnect GetID should be 0")
	}
	if nilClient.GetType() != 0 {
		t.Fatal("nil ClientConnect GetType should be 0")
	}
	if !nilClient.GetConnectTime().IsZero() {
		t.Fatal("nil ClientConnect GetConnectTime should be zero")
	}
	if !nilClient.GetHeartbeatTime().IsZero() {
		t.Fatal("nil ClientConnect GetHeartbeatTime should be zero")
	}
	if nilClient.IsConnected() {
		t.Fatal("nil ClientConnect IsConnected should be false")
	}
	if nilClient.GetHeartbeatTimeStamp() != 0 {
		t.Fatal("nil ClientConnect GetHeartbeatTimeStamp should be 0")
	}

	connectAt := time.Unix(300, 0)
	heartbeatAt := time.Unix(400, 0)
	unlocked := &ClientConnect{
		id:            55,
		clientType:    ws.PHONE,
		status:        ws.CONNECTED,
		connectTime:   connectAt,
		heartbeatTime: heartbeatAt,
	}
	if unlocked.GetID() != 55 {
		t.Fatalf("unlocked GetID = %d", unlocked.GetID())
	}
	if unlocked.GetType() != ws.PHONE {
		t.Fatalf("unlocked GetType = %v", unlocked.GetType())
	}
	if !unlocked.GetConnectTime().Equal(connectAt) {
		t.Fatalf("unlocked GetConnectTime = %v", unlocked.GetConnectTime())
	}
	if !unlocked.GetHeartbeatTime().Equal(heartbeatAt) {
		t.Fatalf("unlocked GetHeartbeatTime = %v", unlocked.GetHeartbeatTime())
	}
	if !unlocked.IsConnected() {
		t.Fatal("unlocked IsConnected should be true")
	}

	locked := &ClientConnect{
		id:            66,
		clientType:    ws.DEVICE,
		status:        ws.CLOSEING,
		connectTime:   connectAt,
		heartbeatTime: heartbeatAt,
		rwMutex:       &sync.RWMutex{},
	}
	if locked.GetID() != 66 {
		t.Fatalf("locked GetID = %d", locked.GetID())
	}
	if locked.GetType() != ws.DEVICE {
		t.Fatalf("locked GetType = %v", locked.GetType())
	}
	if !locked.GetConnectTime().Equal(connectAt) {
		t.Fatalf("locked GetConnectTime = %v", locked.GetConnectTime())
	}
	if !locked.GetHeartbeatTime().Equal(heartbeatAt) {
		t.Fatalf("locked GetHeartbeatTime = %v", locked.GetHeartbeatTime())
	}
	if locked.IsConnected() {
		t.Fatal("locked IsConnected should be false for CLOSEING")
	}
}

func TestClientConnectStateSetters(t *testing.T) {
	var nilClient *ClientConnect
	nilClient.SetName("ignored")
	nilClient.SetStatus(ws.CONNECTED)
	nilClient.SetHeartbeatTime(time.Unix(1, 0))

	// 无锁零值客户端直接更新字段。
	unlocked := &ClientConnect{}
	unlocked.SetName("unlocked")
	unlocked.SetStatus(ws.CONNECTED)
	hb := time.Unix(10, 0)
	unlocked.SetHeartbeatTime(hb)
	if unlocked.GetName() != "unlocked" || unlocked.GetStatus() != ws.CONNECTED ||
		!unlocked.GetHeartbeatTime().Equal(hb) {
		t.Fatalf("unlocked setters name=%q status=%v heartbeat=%v", unlocked.GetName(), unlocked.GetStatus(), unlocked.GetHeartbeatTime())
	}

	// 带锁客户端在锁内更新字段，快照同步可见。
	locked := &ClientConnect{rwMutex: new(sync.RWMutex), id: 9, clientType: ws.PC_WEB}
	locked.SetName("locked")
	locked.SetStatus(ws.CLOSEING)
	hb2 := time.Unix(20, 0)
	locked.SetHeartbeatTime(hb2)
	snap := locked.Snapshot()
	if snap.Name != "locked" || snap.Status != ws.CLOSEING || !snap.HeartbeatTime.Equal(hb2) {
		t.Fatalf("locked setters snapshot = %+v", snap)
	}
}

func TestClientConnectCallbackSettersAndGetters(t *testing.T) {
	var nilClient *ClientConnect
	nilClient.SetOnAuth(nil)
	nilClient.SetOnHeartbeat(nil)
	nilClient.SetOnError(nil)
	nilClient.SetOnPing(nil)
	nilClient.SetOnPong(nil)
	nilClient.SetOnReConnect(nil)
	nilClient.SetOnClose(nil)
	nilClient.SetOnBinaryMessage(nil)
	nilClient.SetOnEventMessage(nil)
	if nilClient.onAuthHandler() != nil || nilClient.onHeartbeatHandler() != nil ||
		nilClient.onErrorHandler() != nil || nilClient.onPingHandler() != nil ||
		nilClient.onPongHandler() != nil || nilClient.onReConnectHandler() != nil ||
		nilClient.onCloseHandler() != nil || nilClient.onBinaryMessageHandler() != nil ||
		nilClient.onEventMessageHandler() != nil {
		t.Fatal("nil ClientConnect callback getters should return nil")
	}

	client := &ClientConnect{}
	authCalled, hbCalled, errCalled, pingCalled, pongCalled := false, false, false, false, false
	reconnectCalled, closeCalled, binaryCalled, eventCalled := false, false, false, false
	client.SetOnAuth(func(*[]byte) error { authCalled = true; return nil })
	client.SetOnHeartbeat(func(*[]byte) error { hbCalled = true; return nil })
	client.SetOnError(func(ws.EventError, error) { errCalled = true })
	client.SetOnPing(func(*[]byte) error { pingCalled = true; return nil })
	client.SetOnPong(func(*[]byte) error { pongCalled = true; return nil })
	client.SetOnReConnect(func(*[]byte) error { reconnectCalled = true; return nil })
	client.SetOnClose(func(int64, string) error { closeCalled = true; return nil })
	client.SetOnBinaryMessage(func(uint32, *ClientConnect, *[]byte) error { binaryCalled = true; return nil })
	client.SetOnEventMessage(func(*ws.EventMessage) error { eventCalled = true; return nil })

	data := []byte("cb")
	if err := client.onAuthHandler()(&data); err != nil || !authCalled {
		t.Fatalf("onAuthHandler err=%v called=%v", err, authCalled)
	}
	if err := client.onHeartbeatHandler()(&data); err != nil || !hbCalled {
		t.Fatalf("onHeartbeatHandler err=%v called=%v", err, hbCalled)
	}
	client.onErrorHandler()(ws.NULL, nil)
	if !errCalled {
		t.Fatal("onErrorHandler not called")
	}
	if err := client.onPingHandler()(&data); err != nil || !pingCalled {
		t.Fatalf("onPingHandler err=%v called=%v", err, pingCalled)
	}
	if err := client.onPongHandler()(&data); err != nil || !pongCalled {
		t.Fatalf("onPongHandler err=%v called=%v", err, pongCalled)
	}
	if err := client.onReConnectHandler()(&data); err != nil || !reconnectCalled {
		t.Fatalf("onReConnectHandler err=%v called=%v", err, reconnectCalled)
	}
	if err := client.onCloseHandler()(1, "n"); err != nil || !closeCalled {
		t.Fatalf("onCloseHandler err=%v called=%v", err, closeCalled)
	}
	if err := client.onBinaryMessageHandler()(100, client, &data); err != nil || !binaryCalled {
		t.Fatalf("onBinaryMessageHandler err=%v called=%v", err, binaryCalled)
	}
	if err := client.onEventMessageHandler()(&ws.EventMessage{EventName: "e"}); err != nil || !eventCalled {
		t.Fatalf("onEventMessageHandler err=%v called=%v", err, eventCalled)
	}
}

func TestClientConnectCallbackSettersConcurrent(t *testing.T) {
	client := &ClientConnect{}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				client.SetOnError(func(ws.EventError, error) {})
				client.SetOnBinaryMessage(func(uint32, *ClientConnect, *[]byte) error { return nil })
				client.SetOnClose(func(int64, string) error { return nil })
				if client.onErrorHandler() == nil || client.onBinaryMessageHandler() == nil || client.onCloseHandler() == nil {
					t.Errorf("callback getter returned nil during concurrent set")
					return
				}
			}
		}(i)
	}
	wg.Wait()
}
