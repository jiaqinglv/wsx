//go:build ws_faultinject

package connect

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/faultpoint"
)

// p0mf 前缀用于多连接故障隔离 P0 测试辅助，避免与其他测试文件命名冲突。

// p0mfTrackedShortConn 组合 p0WOTracker 与 p0ShortWriteConn：
// 既能注入短写/阻塞写失败，又保留每连接写并发/计数观测。
type p0mfTrackedShortConn struct {
	*p0ShortWriteConn
	tracker *p0WOTracker
}

func (c *p0mfTrackedShortConn) Write(p []byte) (int, error) {
	c.tracker.beginWrite(len(p))
	n, err := c.p0ShortWriteConn.Write(p)
	c.tracker.endWrite(n, err)
	return n, err
}

func p0mfDialShort(t *testing.T, srv *p0mcRawServer, cid int, conf *ClientConfig) (*ClientConnect, *p0mfTrackedShortConn, *p0WOTracker) {
	t.Helper()
	tracker := &p0WOTracker{}
	var wrapper *p0mfTrackedShortConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			sw := newP0ShortWriteConn(raw)
			wrapper = &p0mfTrackedShortConn{p0ShortWriteConn: sw, tracker: tracker}
			return wrapper, nil
		},
	}
	confCopy := *conf
	confCopy.ConnectUrl = fmt.Sprintf("%s/?cid=%d", srv.wsURL, cid)
	confCopy.Dialer = dialer
	if confCopy.Logger == nil {
		confCopy.Logger = p0WireDiscardLogger()
	}
	if confCopy.ProtocolVersion == "" {
		confCopy.ProtocolVersion = "v1"
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &confCopy, nil)
	if err != nil {
		t.Fatalf("p0mf short dial cid=%d: %v", cid, err)
	}
	if wrapper == nil {
		t.Fatal("p0mf short wrapper not installed by dialer")
	}
	t.Cleanup(func() {
		_ = c.Close()
		_ = wrapper.Close()
	})
	return c, wrapper, tracker
}

// p0mfTrackedTimeoutConn 组合 p0WOTracker 与 p0ptTimeoutConn，用于写超时故障注入。
type p0mfTrackedTimeoutConn struct {
	*p0ptTimeoutConn
	tracker *p0WOTracker
}

func (c *p0mfTrackedTimeoutConn) Write(p []byte) (int, error) {
	c.tracker.beginWrite(len(p))
	n, err := c.p0ptTimeoutConn.Write(p)
	c.tracker.endWrite(n, err)
	return n, err
}

func p0mfDialTimeout(t *testing.T, srv *p0mcRawServer, cid int, conf *ClientConfig) (*ClientConnect, *p0mfTrackedTimeoutConn, *p0WOTracker) {
	t.Helper()
	tracker := &p0WOTracker{}
	var wrapper *p0mfTrackedTimeoutConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			w := newP0ptTimeoutConn(raw)
			wrapper = &p0mfTrackedTimeoutConn{p0ptTimeoutConn: w, tracker: tracker}
			return wrapper, nil
		},
	}
	confCopy := *conf
	confCopy.ConnectUrl = fmt.Sprintf("%s/?cid=%d", srv.wsURL, cid)
	confCopy.Dialer = dialer
	if confCopy.Logger == nil {
		confCopy.Logger = p0WireDiscardLogger()
	}
	if confCopy.ProtocolVersion == "" {
		confCopy.ProtocolVersion = "v1"
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &confCopy, nil)
	if err != nil {
		t.Fatalf("p0mf timeout dial cid=%d: %v", cid, err)
	}
	if wrapper == nil {
		t.Fatal("p0mf timeout wrapper not installed by dialer")
	}
	t.Cleanup(func() {
		_ = c.Close()
		_ = wrapper.Close()
	})
	return c, wrapper, tracker
}

type p0mfServerShortClient struct {
	client  *ClientConnect
	wrapper *p0mfTrackedShortConn
	tracker *p0WOTracker
}

func p0mfDialServerShort(t *testing.T, srv *p0mcRawServer, server *WebSocketClientServer, cid int, conf *ClientConfig) *p0mfServerShortClient {
	t.Helper()
	tracker := &p0WOTracker{}
	var wrapper *p0mfTrackedShortConn
	dialer := &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			sw := newP0ShortWriteConn(raw)
			wrapper = &p0mfTrackedShortConn{p0ShortWriteConn: sw, tracker: tracker}
			return wrapper, nil
		},
	}
	confCopy := *conf
	confCopy.ConnectUrl = fmt.Sprintf("%s/?cid=%d", srv.wsURL, cid)
	confCopy.Dialer = dialer
	if confCopy.Logger == nil {
		confCopy.Logger = p0WireDiscardLogger()
	}
	if confCopy.ProtocolVersion == "" {
		confCopy.ProtocolVersion = "v1"
	}
	c, err := server.NewClientConnect(&confCopy, nil, nil)
	if err != nil {
		t.Fatalf("p0mf server short client cid=%d: %v", cid, err)
	}
	if wrapper == nil {
		t.Fatal("p0mf server short wrapper not installed by dialer")
	}
	t.Cleanup(func() {
		_ = c.Close()
		_ = wrapper.Close()
	})
	return &p0mfServerShortClient{client: c, wrapper: wrapper, tracker: tracker}
}

func p0mfModeConf(mode, name string, id int64) *ClientConfig {
	conf := &ClientConfig{
		ID:              id,
		Name:            name,
		HeartbeatTime:   time.Hour,
		WriteTimeout:    time.Second,
		ProtocolVersion: "v1",
		Logger:          p0WireDiscardLogger(),
	}
	switch mode {
	case WriteEngineSingleWriter:
		conf.WriteEngineMode = WriteEngineSingleWriter
		conf.SendQueue = SendQueueConfig{
			Size:              128,
			MaxQueuedBytes:    1 << 20,
			WriteTimeout:      time.Second,
			CloseDrainTimeout: time.Second,
		}
	case "legacy_async":
		conf.WriteEngineMode = WriteEngineLegacy
		conf.SendQueue = SendQueueConfig{
			Enabled:           true,
			Size:              128,
			MaxQueuedBytes:    1 << 20,
			WriteTimeout:      time.Second,
			CloseDrainTimeout: time.Second,
		}
	case WriteEngineLegacy, "legacy_sync":
		conf.WriteEngineMode = WriteEngineLegacy
	default:
		panic("p0mf unknown mode: " + mode)
	}
	return conf
}

func p0mfAuthAndStart(t *testing.T, c *ClientConnect, srv *p0mcRawServer, cid int, authToken string) {
	t.Helper()
	tok := []byte(authToken)
	if err := c.SendAuthData(&tok); err != nil {
		t.Fatalf("cid=%d SendAuthData: %v", cid, err)
	}
	if !c.isAuth() {
		t.Fatalf("cid=%d not authenticated after SendAuthData", cid)
	}
	if err := c.Start(); err != nil {
		t.Fatalf("cid=%d Start: %v", cid, err)
	}
	srv.logFor(cid).waitFor(t, 2*time.Second, fmt.Sprintf("cid=%d AUTH frame", cid), func(frames []p0mcRawFrameRecord, _, _ []string) bool {
		return p0mcCountRawType(frames, ws.AUTH) >= 1
	})
	srv.logFor(cid).waitFor(t, 2*time.Second, fmt.Sprintf("cid=%d initial heartbeat", cid), func(frames []p0mcRawFrameRecord, _, _ []string) bool {
		return p0mcCountRawType(frames, ws.HEARTBEAT) >= 1
	})
}

func p0mfWaitQueueIdle(t *testing.T, c *ClientConnect, desc string) {
	t.Helper()
	if c == nil || c.sendQueue == nil {
		return
	}
	waitFor(t, 2*time.Second, func() bool {
		q := c.sendQueue
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.count == 0 && q.queuedBytes == 0 &&
			q.inFlightCount == 0 && q.inFlightBytes == 0 &&
			q.inFlightLease == nil && q.inFlightOp == nil &&
			q.waiterCount == 0 && q.waiterBytes == 0
	}, desc)
	q := c.sendQueue
	q.mu.Lock()
	count, queuedBytes := q.count, q.queuedBytes
	inFlightCount, inFlightBytes := q.inFlightCount, q.inFlightBytes
	inFlightLease, inFlightOp := q.inFlightLease, q.inFlightOp
	waiterCount, waiterBytes := q.waiterCount, q.waiterBytes
	q.mu.Unlock()
	if count != 0 || queuedBytes != 0 || inFlightCount != 0 || inFlightBytes != 0 ||
		inFlightLease != nil || inFlightOp != nil || waiterCount != 0 || waiterBytes != 0 {
		t.Fatalf("%s: queue budget/lease residual count=%d queuedBytes=%d inFlightCount=%d inFlightBytes=%d lease=%v op=%v waiters=%d waiterBytes=%d",
			desc, count, queuedBytes, inFlightCount, inFlightBytes, inFlightLease, inFlightOp, waiterCount, waiterBytes)
	}
}

type p0mfPeerPlan struct {
	cid          int
	tag          string
	authToken    string
	dataPayload  string
	ownedPayload string
	textPayload  string
	pingPayload  string
	pongPayload  string
}

func newP0mfPeerPlan(prefix string, cid int, authToken string) p0mfPeerPlan {
	tag := fmt.Sprintf("%s-c%d", prefix, cid)
	return p0mfPeerPlan{
		cid:          cid,
		tag:          tag,
		authToken:    authToken,
		dataPayload:  tag + "-data",
		ownedPayload: tag + "-owned",
		textPayload:  tag + "-text",
		pingPayload:  "p0mf-ping-" + tag,
		pongPayload:  "p0mf-pong-" + tag,
	}
}

type p0mfPeerJob struct {
	cid        int
	client     *ClientConnect
	tracker    *p0WOTracker
	plan       p0mfPeerPlan
	ownedCalls atomic.Int32
	textCalls  atomic.Int32
}

func p0mfPeerOps(client *ClientConnect, plan p0mfPeerPlan, ownedCalls, textCalls *atomic.Int32) error {
	dataFrame := p0mcRawFrame(connectBinaryType, []byte(plan.dataPayload))
	if err := client.SendBytes(&dataFrame); err != nil {
		return fmt.Errorf("data: %w", err)
	}
	ownedFrame := p0mcRawFrame(connectBinaryType, []byte(plan.ownedPayload))
	if err := client.SendBytesOwned(ownedFrame, func() { ownedCalls.Add(1) }); err != nil {
		return fmt.Errorf("owned: %w", err)
	}
	if err := client.SendTextOwned([]byte(plan.textPayload), func() { textCalls.Add(1) }); err != nil {
		return fmt.Errorf("text owned: %w", err)
	}
	if err := client.Ping(plan.pingPayload); err != nil {
		return fmt.Errorf("ping: %w", err)
	}
	if err := client.Pong(plan.pongPayload); err != nil {
		return fmt.Errorf("pong: %w", err)
	}
	return nil
}

func p0mfRunPeerJobs(jobs []*p0mfPeerJob, start <-chan struct{}) <-chan error {
	errCh := make(chan error, len(jobs))
	for _, job := range jobs {
		job := job
		go func() {
			<-start
			if err := p0mfPeerOps(job.client, job.plan, &job.ownedCalls, &job.textCalls); err != nil {
				errCh <- fmt.Errorf("cid=%d: %w", job.cid, err)
				return
			}
			errCh <- nil
		}()
	}
	return errCh
}

func p0mfCollectPeerErrs(t *testing.T, errCh <-chan error, n int, desc string) {
	t.Helper()
	timer := time.NewTimer(4 * time.Second)
	defer timer.Stop()
	for i := 0; i < n; i++ {
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("%s: peer operation failed: %v", desc, err)
			}
		case <-timer.C:
			t.Fatalf("%s: peer operation did not complete (%d/%d)", desc, i, n)
		}
	}
}

func p0mfVerifyPeerJob(t *testing.T, srv *p0mcRawServer, job *p0mfPeerJob, minHeartbeats int) {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool {
		return job.ownedCalls.Load() == 1 && job.textCalls.Load() == 1
	}, fmt.Sprintf("cid=%d owned/text callbacks", job.cid))
	frames, pings, pongs := srv.logFor(job.cid).waitFor(t, 3*time.Second, fmt.Sprintf("cid=%d peer frames", job.cid),
		func(frames []p0mcRawFrameRecord, pings, pongs []string) bool {
			return p0mcCountBinary(frames, job.plan.dataPayload) == 1 &&
				p0mcCountBinary(frames, job.plan.ownedPayload) == 1 &&
				p0mcCountText(frames, job.plan.textPayload) == 1 &&
				len(pings) == 1 && pings[0] == job.plan.pingPayload &&
				len(pongs) == 1 && pongs[0] == job.plan.pongPayload &&
				p0mcCountRawType(frames, ws.HEARTBEAT) >= minHeartbeats
		})
	if len(pings) != 1 || pings[0] != job.plan.pingPayload {
		t.Fatalf("cid=%d pings=%v, want [%s]", job.cid, pings, job.plan.pingPayload)
	}
	if len(pongs) != 1 || pongs[0] != job.plan.pongPayload {
		t.Fatalf("cid=%d pongs=%v, want [%s]", job.cid, pongs, job.plan.pongPayload)
	}
	p0mcValidateFrames(t, frames, job.plan.authToken,
		map[string]int{job.plan.dataPayload: 1, job.plan.ownedPayload: 1},
		map[string]int{job.plan.textPayload: 1}, nil, minHeartbeats)
	if got := job.ownedCalls.Load(); got != 1 {
		t.Fatalf("cid=%d owned callback calls=%d, want 1", job.cid, got)
	}
	if got := job.textCalls.Load(); got != 1 {
		t.Fatalf("cid=%d text owned callback calls=%d, want 1", job.cid, got)
	}
	p0mfWaitQueueIdle(t, job.client, fmt.Sprintf("cid=%d queue idle after peer ops", job.cid))
	p0WORequireNoConcurrentWrite(t, job.tracker)
}

func p0mfPeerJobs(clients []*ClientConnect, trackers []*p0WOTracker, authTokens []string, prefix string, skipCID int) []*p0mfPeerJob {
	jobs := make([]*p0mfPeerJob, 0, len(clients)-1)
	for cid := range clients {
		if cid == skipCID {
			continue
		}
		plan := newP0mfPeerPlan(prefix, cid, authTokens[cid])
		jobs = append(jobs, &p0mfPeerJob{
			cid:     cid,
			client:  clients[cid],
			tracker: trackers[cid],
			plan:    plan,
		})
	}
	return jobs
}

func p0mfTargetLogClean(t *testing.T, srv *p0mcRawServer, cid int, jobs []*p0mfPeerJob, targetPayload string, wantAuth int) {
	t.Helper()
	frames, _, _ := srv.logFor(cid).snapshot()
	if got := p0mcCountRawType(frames, ws.AUTH); got != wantAuth {
		t.Fatalf("target cid=%d received AUTH frames=%d, want %d", cid, got, wantAuth)
	}
	if targetPayload != "" {
		if got := p0mcCountBinary(frames, targetPayload); got != 0 {
			t.Fatalf("target cid=%d received complete failed data frame count=%d, want 0", cid, got)
		}
	}
	for _, job := range jobs {
		if got := p0mcCountBinary(frames, job.plan.dataPayload); got != 0 {
			t.Fatalf("target cid=%d contaminated with cid=%d data payload (count=%d)", cid, job.cid, got)
		}
		if got := p0mcCountBinary(frames, job.plan.ownedPayload); got != 0 {
			t.Fatalf("target cid=%d contaminated with cid=%d owned payload (count=%d)", cid, job.cid, got)
		}
		if got := p0mcCountText(frames, job.plan.textPayload); got != 0 {
			t.Fatalf("target cid=%d contaminated with cid=%d text payload (count=%d)", cid, job.cid, got)
		}
	}
}

// ==================== 1. 短写故障隔离 ====================

func TestP0MultiConnFaultShortWriteIsolation(t *testing.T) {
	const (
		connCount = 4
		targetCID = 1
	)
	cases := []struct {
		name    string
		mode    string
		auth    bool
		shortBy int
		err     error
	}{
		{"auth_single_writer", WriteEngineSingleWriter, true, 0, p0ErrCustomShortWrite},
		{"auth_legacy_sync", WriteEngineLegacy, true, 1, io.ErrShortWrite},
		{"data_single_writer", WriteEngineSingleWriter, false, 1, p0ErrCustomShortWrite},
		{"data_legacy_sync", WriteEngineLegacy, false, 0, io.ErrShortWrite},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			baseGoroutines := countClientGoroutines()
			srv := newP0mcRawServer(t)
			clients := make([]*ClientConnect, connCount)
			trackers := make([]*p0WOTracker, connCount)
			authTokens := make([]string, connCount)
			onClose := make([]atomic.Int32, connCount)
			var targetWrapper *p0mfTrackedShortConn
			modes := []string{WriteEngineSingleWriter, tc.mode, "legacy_async", "legacy_sync"}
			for cid := 0; cid < connCount; cid++ {
				conf := p0mfModeConf(modes[cid], fmt.Sprintf("p0mf-short-%s-c%d", tc.name, cid), int64(700+cid))
				authTokens[cid] = fmt.Sprintf("p0mf-auth-short-%s-c%d", tc.name, cid)
				if cid == targetCID {
					c, w, tr := p0mfDialShort(t, srv, cid, conf)
					clients[cid], targetWrapper, trackers[cid] = c, w, tr
				} else {
					cl := p0mcDial(t, srv, cid, conf)
					clients[cid], trackers[cid] = cl.client, cl.tracker
				}
				clients[cid].SetOnClose(func(int64, string) error {
					onClose[cid].Add(1)
					return nil
				})
			}

			for cid := 0; cid < connCount; cid++ {
				if cid == targetCID {
					if tc.auth {
						if err := clients[cid].Start(); err != nil {
							t.Fatalf("target Start: %v", err)
						}
					} else {
						p0mfAuthAndStart(t, clients[cid], srv, cid, authTokens[cid])
					}
					continue
				}
				p0mfAuthAndStart(t, clients[cid], srv, cid, authTokens[cid])
			}
			if tc.auth && (clients[targetCID].isAuth() || clients[targetCID].IsAuthenticated()) {
				t.Fatal("target marked authenticated before auth injection")
			}

			base := targetWrapper.stats()
			targetWrapper.armNextShortWrite(tc.shortBy, tc.err)
			targetPayload := fmt.Sprintf("p0mf-short-target-%s", tc.name)
			var targetOwned atomic.Int32
			if !tc.auth {
				targetPayload = fmt.Sprintf("p0mf-short-target-%s", tc.name)
			}
			jobs := p0mfPeerJobs(clients, trackers, authTokens, "p0mf-short-"+tc.name, targetCID)
			start := make(chan struct{})
			peerErrs := p0mfRunPeerJobs(jobs, start)
			targetDone := make(chan error, 1)
			go func() {
				<-start
				if tc.auth {
					tok := []byte(authTokens[targetCID])
					targetDone <- clients[targetCID].SendAuthData(&tok)
					return
				}
				frame := p0mcRawFrame(connectBinaryType, []byte(targetPayload))
				targetDone <- clients[targetCID].SendBytesOwned(frame, func() { targetOwned.Add(1) })
			}()
			close(start)

			var targetErr error
			select {
			case targetErr = <-targetDone:
			case <-time.After(3 * time.Second):
				t.Fatal("target fault operation did not complete")
			}
			if targetErr == nil || !errors.Is(targetErr, tc.err) {
				t.Fatalf("target op err=%v, want errors.Is(%v)", targetErr, tc.err)
			}
			p0mfCollectPeerErrs(t, peerErrs, len(jobs), tc.name)
			for _, job := range jobs {
				p0mfVerifyPeerJob(t, srv, job, 1)
				if got := onClose[job.cid].Load(); got != 0 {
					t.Fatalf("unaffected cid=%d OnClose fired during target fault: %d", job.cid, got)
				}
			}
			if tc.auth {
				if clients[targetCID].isAuth() || clients[targetCID].IsAuthenticated() {
					t.Fatal("target marked auth ready after failed AUTH write")
				}
			} else {
				if got := targetOwned.Load(); got != 1 {
					t.Fatalf("target owned callback calls=%d, want 1", got)
				}
			}

			probe := p0mcRawFrame(connectBinaryType, []byte("p0mf-short-late-probe"))
			if tc.mode == WriteEngineSingleWriter {
				p0WaitStatus(t, clients[targetCID], ws.CLOSED, "target single_writer did not converge to CLOSED")
				if err := clients[targetCID].SendBytes(&probe); !errors.Is(err, ws.ErrClientClosed) {
					t.Fatalf("target post-failure SendBytes err=%v, want ErrClientClosed", err)
				}
				after := targetWrapper.stats()
				if after.calls != base.calls+1 {
					t.Fatalf("target write calls=%d, want %d", after.calls, base.calls+1)
				}
				if want := base.bytes + int64(tc.shortBy); after.bytes != want {
					t.Fatalf("target write bytes=%d, want %d", after.bytes, want)
				}
				closeErr := p0CloseBounded(t, clients[targetCID])
				if closeErr == nil || !errors.Is(closeErr, tc.err) {
					t.Fatalf("target Close err=%v, want injected error %v", closeErr, tc.err)
				}
				p0WaitSettled(t, clients[targetCID])
				p0WaitStatus(t, clients[targetCID], ws.CLOSED, "target not CLOSED after settle")
			} else {
				if got := clients[targetCID].GetStatus(); got != ws.CONNECTED {
					t.Fatalf("legacy target status=%v, want CONNECTED after sync write failure", got)
				}
				after := targetWrapper.stats()
				if after.calls != base.calls+1 {
					t.Fatalf("legacy target write calls=%d, want %d", after.calls, base.calls+1)
				}
				if want := base.bytes + int64(tc.shortBy); after.bytes != want {
					t.Fatalf("legacy target write bytes=%d, want %d", after.bytes, want)
				}
				if err := clients[targetCID].SendBytes(&probe); err == nil || !errors.Is(err, tc.err) {
					t.Fatalf("legacy target sticky SendBytes err=%v, want %v", err, tc.err)
				}
				if got := targetWrapper.stats(); got != after {
					t.Fatalf("legacy target post-failure SendBytes reached conn: %+v -> %+v", after, got)
				}
				if err := p0CloseBounded(t, clients[targetCID]); err != nil {
					t.Fatalf("legacy target Close err=%v", err)
				}
				p0WaitStatus(t, clients[targetCID], ws.CLOSED, "legacy target not CLOSED")
				p0WaitSettled(t, clients[targetCID])
				postBase := targetWrapper.stats()
				if err := clients[targetCID].SendBytes(&probe); !errors.Is(err, ws.ErrClientClosed) {
					t.Fatalf("legacy target post-close SendBytes err=%v, want ErrClientClosed", err)
				}
				if got := targetWrapper.stats(); got != postBase {
					t.Fatalf("legacy target post-close SendBytes reached conn: %+v -> %+v", postBase, got)
				}
			}
			if got := targetOwned.Load(); !tc.auth && got != 1 {
				t.Fatalf("target owned callback calls after settle=%d, want 1", got)
			}
			p0mfWaitQueueIdle(t, clients[targetCID], "target queue idle after short write")
			p0WORequireNoConcurrentWrite(t, trackers[targetCID])
			if got := onClose[targetCID].Load(); got != 1 {
				t.Fatalf("target OnClose calls=%d, want 1", got)
			}
			wantTargetAuth := 0
			if !tc.auth {
				wantTargetAuth = 1
			}
			p0mfTargetLogClean(t, srv, targetCID, jobs, targetPayload, wantTargetAuth)
			// 目标连接关闭不得影响其它连接继续发送与心跳。
			for _, job := range jobs {
				if err := p0WOSendOneHeartbeat(job.client); err != nil {
					t.Fatalf("unaffected cid=%d heartbeat after target close: %v", job.cid, err)
				}
			}
			for _, job := range jobs {
				if err := job.client.Close(); err != nil {
					t.Fatalf("unaffected cid=%d Close: %v", job.cid, err)
				}
				srv.waitClosed(t, job.cid, 2*time.Second)
				if got := onClose[job.cid].Load(); got != 1 {
					t.Fatalf("unaffected cid=%d OnClose calls=%d, want 1", job.cid, got)
				}
				p0WORequireNoConcurrentWrite(t, job.tracker)
			}
			srv.waitClosed(t, targetCID, 2*time.Second)
			waitFor(t, 3*time.Second, func() bool {
				now := countClientGoroutines()
				return now["watchContext"] <= baseGoroutines["watchContext"] &&
					now["reciveData"] <= baseGoroutines["reciveData"] &&
					now["Heartbeat"] <= baseGoroutines["Heartbeat"]
			}, "connect goroutines did not exit after short write isolation")
		})
	}
}

// ==================== 2. 阻塞写与写超时故障隔离 ====================

func TestP0MultiConnFaultBlockedWriteAndTimeout(t *testing.T) {
	const (
		connCount = 4
		targetCID = 1
	)
	type scenario struct {
		name      string
		inject    string // blocked | timeout
		auth      bool
		targetMod string
	}
	cases := []scenario{
		{"blocked_data_single_writer", "blocked", false, WriteEngineSingleWriter},
		{"blocked_auth_single_writer", "blocked", true, WriteEngineSingleWriter},
		{"timeout_data_single_writer", "timeout", false, WriteEngineSingleWriter},
		{"timeout_auth_legacy_sync", "timeout", true, WriteEngineLegacy},
	}
	for _, sc := range cases {
		sc := sc
		t.Run(sc.name, func(t *testing.T) {
			baseGoroutines := countClientGoroutines()
			srv := newP0mcRawServer(t)
			clients := make([]*ClientConnect, connCount)
			trackers := make([]*p0WOTracker, connCount)
			authTokens := make([]string, connCount)
			onClose := make([]atomic.Int32, connCount)
			modes := []string{WriteEngineSingleWriter, sc.targetMod, "legacy_async", "legacy_sync"}
			var (
				shortWrapper   *p0mfTrackedShortConn
				timeoutWrapper *p0mfTrackedTimeoutConn
			)
			for cid := 0; cid < connCount; cid++ {
				conf := p0mfModeConf(modes[cid], fmt.Sprintf("p0mf-%s-%s-c%d", sc.inject, sc.name, cid), int64(800+cid))
				if cid == targetCID && sc.inject == "timeout" {
					conf.WriteTimeout = 100 * time.Millisecond
				}
				authTokens[cid] = fmt.Sprintf("p0mf-auth-%s-%s-c%d", sc.inject, sc.name, cid)
				if cid == targetCID {
					switch sc.inject {
					case "blocked":
						c, w, tr := p0mfDialShort(t, srv, cid, conf)
						clients[cid], shortWrapper, trackers[cid] = c, w, tr
					case "timeout":
						c, w, tr := p0mfDialTimeout(t, srv, cid, conf)
						clients[cid], timeoutWrapper, trackers[cid] = c, w, tr
					}
				} else {
					cl := p0mcDial(t, srv, cid, conf)
					clients[cid], trackers[cid] = cl.client, cl.tracker
				}
				clients[cid].SetOnClose(func(int64, string) error {
					onClose[cid].Add(1)
					return nil
				})
			}

			// 先建立其它连接并完成认证/启动，目标连接根据场景决定是否认证。
			for cid := 0; cid < connCount; cid++ {
				if cid == targetCID {
					if sc.auth {
						if err := clients[cid].Start(); err != nil {
							t.Fatalf("target Start: %v", err)
						}
					} else {
						p0mfAuthAndStart(t, clients[cid], srv, cid, authTokens[cid])
					}
					continue
				}
				p0mfAuthAndStart(t, clients[cid], srv, cid, authTokens[cid])
			}

			targetPayload := fmt.Sprintf("p0mf-%s-target-%s", sc.inject, sc.name)
			var targetOwned atomic.Int32
			var release func()
			var entered <-chan struct{}
			switch sc.inject {
			case "blocked":
				entered, release = shortWrapper.armNextBlockThenFail(1, p0ErrCustomShortWrite)
				t.Cleanup(release)
			case "timeout":
				timeoutWrapper.armNextWriteDeadline()
				entered = timeoutWrapper.entered
			}

			targetDone := make(chan error, 1)
			go func() {
				if sc.auth {
					tok := []byte(authTokens[targetCID])
					targetDone <- clients[targetCID].SendAuthData(&tok)
					return
				}
				frame := p0mcRawFrame(connectBinaryType, []byte(targetPayload))
				targetDone <- clients[targetCID].SendBytesOwned(frame, func() { targetOwned.Add(1) })
			}()

			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("target write did not enter injected fault gate")
			}
			select {
			case err := <-targetDone:
				t.Fatalf("target operation returned while write still blocked: %v", err)
			default:
			}
			if got := targetOwned.Load(); got != 0 {
				t.Fatalf("target owned callback fired while write blocked: %d", got)
			}

			// 目标写阻塞/超时期间，其它三条连接并发执行数据/owned/心跳操作且必须全部成功。
			jobs := p0mfPeerJobs(clients, trackers, authTokens, "p0mf-"+sc.inject+"-"+sc.name, targetCID)
			start := make(chan struct{})
			peerErrs := p0mfRunPeerJobs(jobs, start)
			close(start)
			p0mfCollectPeerErrs(t, peerErrs, len(jobs), sc.name)
			for _, job := range jobs {
				p0mfVerifyPeerJob(t, srv, job, 1)
				if got := onClose[job.cid].Load(); got != 0 {
					t.Fatalf("unaffected cid=%d OnClose fired while target blocked: %d", job.cid, got)
				}
			}
			// 目标此时仍应处于阻塞态（blocked 场景）；短写场景下目标未释放前不应完成。
			if sc.inject == "blocked" {
				select {
				case err := <-targetDone:
					t.Fatalf("target operation returned before release: %v", err)
				default:
				}
				if got := targetOwned.Load(); got != 0 {
					t.Fatalf("target owned callback fired before release: %d", got)
				}
				if got := clients[targetCID].GetStatus(); got == ws.CLOSED {
					t.Fatal("target closed while write still blocked")
				}
				release()
			}

			var targetErr error
			select {
			case targetErr = <-targetDone:
			case <-time.After(3 * time.Second):
				t.Fatal("target operation did not complete after fault release/deadline")
			}
			if sc.inject == "timeout" {
				p0ptAssertTimeoutErr(t, targetErr, sc.name+" target write")
			} else if targetErr == nil || !errors.Is(targetErr, p0ErrCustomShortWrite) {
				t.Fatalf("target blocked write err=%v, want injected short write error", targetErr)
			}
			if sc.auth {
				if clients[targetCID].isAuth() || clients[targetCID].IsAuthenticated() {
					t.Fatal("target marked auth ready after failed AUTH write")
				}
			} else if got := targetOwned.Load(); got != 1 {
				t.Fatalf("target owned callback calls=%d, want 1", got)
			}

			probe := p0mcRawFrame(connectBinaryType, []byte("p0mf-late-probe-"+sc.name))
			if sc.targetMod == WriteEngineSingleWriter {
				p0WaitStatus(t, clients[targetCID], ws.CLOSED, "target single_writer did not converge to CLOSED")
				if err := clients[targetCID].SendBytes(&probe); !errors.Is(err, ws.ErrClientClosed) {
					t.Fatalf("target post-failure SendBytes err=%v, want ErrClientClosed", err)
				}
				closeErr := p0CloseBounded(t, clients[targetCID])
				if closeErr == nil {
					t.Fatal("target Close err=nil, want injected write error")
				}
				if sc.inject == "blocked" {
					if !errors.Is(closeErr, p0ErrCustomShortWrite) {
						t.Fatalf("target Close err=%v, want injected short write error", closeErr)
					}
				} else {
					p0ptAssertTimeoutErr(t, closeErr, sc.name+" target Close")
				}
				p0WaitSettled(t, clients[targetCID])
			} else {
				if got := clients[targetCID].GetStatus(); got != ws.CONNECTED {
					t.Fatalf("legacy target status=%v, want CONNECTED", got)
				}
				if err := clients[targetCID].SendBytes(&probe); err == nil {
					t.Fatal("legacy target SendBytes succeeded after injected write failure")
				} else if sc.inject == "timeout" {
					p0ptAssertTimeoutErr(t, err, "legacy target sticky SendBytes")
				} else if !errors.Is(err, p0ErrCustomShortWrite) {
					t.Fatalf("legacy target sticky SendBytes err=%v, want injected error", err)
				}
				if err := p0CloseBounded(t, clients[targetCID]); err != nil {
					t.Fatalf("legacy target Close err=%v", err)
				}
				p0WaitStatus(t, clients[targetCID], ws.CLOSED, "legacy target not CLOSED")
				p0WaitSettled(t, clients[targetCID])
				if err := clients[targetCID].SendBytes(&probe); !errors.Is(err, ws.ErrClientClosed) {
					t.Fatalf("legacy target post-close SendBytes err=%v, want ErrClientClosed", err)
				}
			}
			p0mfWaitQueueIdle(t, clients[targetCID], "target queue idle after blocked/timeout")
			p0WORequireNoConcurrentWrite(t, trackers[targetCID])
			if got := onClose[targetCID].Load(); got != 1 {
				t.Fatalf("target OnClose calls=%d, want 1", got)
			}
			wantTargetAuth := 0
			if !sc.auth {
				wantTargetAuth = 1
			}
			p0mfTargetLogClean(t, srv, targetCID, jobs, targetPayload, wantTargetAuth)

			// 故障释放后未受影响连接仍健康，可继续发送与心跳。
			for _, job := range jobs {
				if err := p0WOSendOneHeartbeat(job.client); err != nil {
					t.Fatalf("unaffected cid=%d heartbeat after target fault: %v", job.cid, err)
				}
			}
			for _, job := range jobs {
				if err := job.client.Close(); err != nil {
					t.Fatalf("unaffected cid=%d Close: %v", job.cid, err)
				}
				srv.waitClosed(t, job.cid, 2*time.Second)
				if got := onClose[job.cid].Load(); got != 1 {
					t.Fatalf("unaffected cid=%d OnClose calls=%d, want 1", job.cid, got)
				}
				p0WORequireNoConcurrentWrite(t, job.tracker)
			}
			srv.waitClosed(t, targetCID, 2*time.Second)
			waitFor(t, 3*time.Second, func() bool {
				now := countClientGoroutines()
				return now["watchContext"] <= baseGoroutines["watchContext"] &&
					now["reciveData"] <= baseGoroutines["reciveData"] &&
					now["Heartbeat"] <= baseGoroutines["Heartbeat"]
			}, "connect goroutines did not exit after blocked/timeout isolation")
		})
	}
}

// ==================== 3. faultpoint 触发写失败/关闭 + owner token/GID 清理隔离 ====================

func p0mfOwnerTokenEntries(s *WebSocketClientServer) (byGID, byClient int) {
	if s == nil || !s.closeOwnerIndexEnabled() {
		return 0, 0
	}
	idx := s.ownerTokenIndex()
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return len(idx.byGID), len(idx.byClient)
}

func p0mfLegacyGIDEntries(s *WebSocketClientServer) (byGID, byClient int) {
	if s == nil {
		return 0, 0
	}
	s.closingGIDMu.RLock()
	defer s.closingGIDMu.RUnlock()
	for i := range s.closingGIDShards {
		shard := &s.closingGIDShards[i]
		shard.mu.Lock()
		byGID += len(shard.byGID)
		byClient += len(shard.byClient)
		shard.mu.Unlock()
	}
	return byGID, byClient
}

func TestP0MultiConnFaultFaultpointWriteFailureAndOwnerCleanup(t *testing.T) {
	const (
		connCount = 3
		targetCID = 0
	)
	baseGoroutines := countClientGoroutines()
	srv := newP0mcRawServer(t)
	server := &WebSocketClientServer{
		CloseOwnerIndexMode: CloseOwnerIndexOwnerToken,
		ClientsRegistryMode: ClientsRegistryRCU,
		CloseTimeout:        2 * time.Second,
		CloseConcurrency:    2,
	}
	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("WebSocketClientServer Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = server.Stop(ctx)
	})

	clients := make([]*ClientConnect, connCount)
	trackers := make([]*p0WOTracker, connCount)
	onClose := make([]atomic.Int32, connCount)
	authTokens := make([]string, connCount)
	modes := []string{"legacy_async", "single_writer", "legacy_sync"}
	var targetShort *p0mfTrackedShortConn
	var asyncFailures atomic.Int32
	failureErrCh := make(chan error, 1)
	onAsyncFailure := func(f SendFailure) {
		select {
		case failureErrCh <- f.Cause:
		default:
		}
		asyncFailures.Add(1)
	}
	for cid := 0; cid < connCount; cid++ {
		conf := p0mfModeConf(modes[cid], fmt.Sprintf("p0mf-fp-c%d", cid), int64(900+cid))
		conf.NoAuth = true
		authTokens[cid] = "" // NoAuth: 不发送 AUTH 帧
		if cid == targetCID {
			conf.SendQueue.OnAsyncSendError = onAsyncFailure
			cl := p0mfDialServerShort(t, srv, server, cid, conf)
			clients[cid], targetShort, trackers[cid] = cl.client, cl.wrapper, cl.tracker
		} else {
			cl := p0mcServerClient(t, srv, server, cid, conf)
			clients[cid], trackers[cid] = cl.client, cl.tracker
		}
		clients[cid].SetOnClose(func(int64, string) error {
			onClose[cid].Add(1)
			return nil
		})
	}
	for cid := 0; cid < connCount; cid++ {
		if err := clients[cid].Start(); err != nil {
			t.Fatalf("cid=%d Start: %v", cid, err)
		}
	}
	for cid := 0; cid < connCount; cid++ {
		srv.logFor(cid).waitFor(t, 2*time.Second, fmt.Sprintf("cid=%d initial heartbeat", cid), func(frames []p0mcRawFrameRecord, _, _ []string) bool {
			return p0mcCountRawType(frames, ws.HEARTBEAT) >= 1
		})
	}
	if got := len(p0mcClientsSnapshot(server)); got != connCount {
		t.Fatalf("registered clients=%d, want %d", got, connCount)
	}
	for cid := 0; cid < connCount; cid++ {
		if clients[cid].ownerServer.Load() != server {
			t.Fatalf("cid=%d ownerServer not bound", cid)
		}
	}

	var (
		enqueueBefore atomic.Int32
		enqueueAfter  atomic.Int32
		budgetReserve atomic.Int32
		budgetRelease atomic.Int32
		workerWake    atomic.Int32
		stateTrans    atomic.Int32
		closePoint    atomic.Int32
		armTarget     atomic.Bool
		armFiredOnce  sync.Once
		armFired      = make(chan struct{})
		targetEntered <-chan struct{}
		targetRelease func()
	)
	unregisters := []func(){
		faultpoint.Register(faultpoint.PointEnqueueBefore, func() {
			enqueueBefore.Add(1)
			if armTarget.CompareAndSwap(true, false) {
				entered, release := targetShort.armNextBlockThenFail(0, p0ErrCustomShortWrite)
				targetEntered = entered
				targetRelease = release
				armFiredOnce.Do(func() { close(armFired) })
			}
		}),
		faultpoint.Register(faultpoint.PointEnqueueAfter, func() { enqueueAfter.Add(1) }),
		faultpoint.Register(faultpoint.PointBudgetReserve, func() { budgetReserve.Add(1) }),
		faultpoint.Register(faultpoint.PointBudgetRelease, func() { budgetRelease.Add(1) }),
		faultpoint.Register(faultpoint.PointWorkerWake, func() { workerWake.Add(1) }),
		faultpoint.Register(faultpoint.PointStateTransition, func() { stateTrans.Add(1) }),
		faultpoint.Register(faultpoint.PointClose, func() { closePoint.Add(1) }),
	}
	defer func() {
		for _, unregister := range unregisters {
			unregister()
		}
	}()
	baseState := stateTrans.Load()
	baseClose := closePoint.Load()
	beforeEB, beforeEA := enqueueBefore.Load(), enqueueAfter.Load()
	beforeBR, beforeBRel := budgetReserve.Load(), budgetRelease.Load()
	beforeWW := workerWake.Load()

	var targetOwned atomic.Int32

	targetPayload := "p0mf-fp-target-write-failure"
	frame := p0mcRawFrame(connectBinaryType, []byte(targetPayload))
	armTarget.Store(true)
	sendErr := clients[targetCID].SendBytesOwned(frame, func() { targetOwned.Add(1) })
	if sendErr != nil {
		t.Fatalf("target async SendBytesOwned enqueue err=%v, want nil (queued)", sendErr)
	}
	select {
	case <-armFired:
	case <-time.After(2 * time.Second):
		t.Fatal("faultpoint EnqueueBefore hook did not arm target write failure")
	}
	if armTarget.Load() {
		t.Fatal("armTarget flag not consumed by EnqueueBefore hook")
	}
	select {
	case <-targetEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("faultpoint-armed target write did not enter block")
	}
	t.Cleanup(func() {
		if targetRelease != nil {
			targetRelease()
		}
	})
	if got := targetOwned.Load(); got != 0 {
		t.Fatalf("target owned callback fired while faultpoint-armed write blocked: %d", got)
	}

	// 目标写被 faultpoint 注入的阻塞/短写挂起时，其它连接并发发送数据/owned/心跳并全部成功。
	otherJobs := p0mfPeerJobs(clients, trackers, authTokens, "p0mf-fp", targetCID)
	start := make(chan struct{})
	peerErrs := p0mfRunPeerJobs(otherJobs, start)
	close(start)
	p0mfCollectPeerErrs(t, peerErrs, len(otherJobs), "faultpoint write failure")
	for _, job := range otherJobs {
		p0mfVerifyPeerJob(t, srv, job, 1)
	}
	select {
	case err := <-failureErrCh:
		t.Fatalf("target failed/closed before release while still blocked: %v", err)
	default:
	}
	targetRelease()

	// 目标连接写失败 -> lease 回调一次 -> 连接关闭 -> OnClose 一次。
	waitFor(t, 3*time.Second, func() bool { return targetOwned.Load() == 1 }, "target owned callback after faultpoint write failure")
	waitFor(t, 3*time.Second, func() bool { return asyncFailures.Load() == 1 }, "target OnAsyncSendError after faultpoint write failure")
	select {
	case cause := <-failureErrCh:
		if !errors.Is(cause, p0ErrCustomShortWrite) {
			t.Fatalf("SendFailure.Cause=%v, want injected short write error", cause)
		}
	default:
		t.Fatal("missing SendFailure.Cause")
	}
	p0WaitStatus(t, clients[targetCID], ws.CLOSED, "target not CLOSED after faultpoint write failure")
	p0WaitSettled(t, clients[targetCID])
	if got := targetOwned.Load(); got != 1 {
		t.Fatalf("target owned callback calls=%d, want 1", got)
	}
	if got := asyncFailures.Load(); got != 1 {
		t.Fatalf("target OnAsyncSendError calls=%d, want 1", got)
	}
	p0mfWaitQueueIdle(t, clients[targetCID], "target queue idle after faultpoint failure")
	p0WORequireNoConcurrentWrite(t, trackers[targetCID])
	if got := onClose[targetCID].Load(); got != 1 {
		t.Fatalf("target OnClose calls=%d, want 1", got)
	}
	for _, job := range otherJobs {
		if got := onClose[job.cid].Load(); got != 0 {
			t.Fatalf("unaffected cid=%d OnClose fired during target failure: %d", job.cid, got)
		}
	}

	// 目标路径的 faultpoint 钩子必须被触发；即时有其它连接并发发送，关闭点仍只属于目标连接。
	if enqueueBefore.Load() <= beforeEB {
		t.Fatal("PointEnqueueBefore not triggered")
	}
	if enqueueAfter.Load() <= beforeEA {
		t.Fatal("PointEnqueueAfter not triggered")
	}
	if budgetReserve.Load() <= beforeBR {
		t.Fatal("PointBudgetReserve not triggered")
	}
	if budgetRelease.Load() <= beforeBRel {
		t.Fatal("PointBudgetRelease not triggered on write failure")
	}
	if workerWake.Load() <= beforeWW {
		t.Fatal("PointWorkerWake not triggered")
	}
	if got := stateTrans.Load() - baseState; got < 2 {
		t.Fatalf("PointStateTransition delta=%d, want >=2 for target close (only target closed)", got)
	}
	if got := closePoint.Load() - baseClose; got != 1 {
		t.Fatalf("PointClose delta=%d, want 1 (only target closed)", got)
	}

	// owner token / GID 清理只针对已关闭目标连接，其它连接仍注册且归属保持不变。
	gotClients := p0mcClientsSnapshot(server)
	if len(gotClients) != connCount-1 {
		t.Fatalf("registered clients after target close=%d, want %d", len(gotClients), connCount-1)
	}
	if _, ok := gotClients[clients[targetCID]]; ok {
		t.Fatal("closed target still present in shared Clients registry")
	}
	if clients[targetCID].ownerServer.Load() != nil {
		t.Fatal("closed target ownerServer not cleared")
	}
	if clients[targetCID].closingGID.Load() != 0 || clients[targetCID].closeOwnerToken.Load() != 0 {
		t.Fatalf("closed target GID/token residual: gid=%d token=%d", clients[targetCID].closingGID.Load(), clients[targetCID].closeOwnerToken.Load())
	}
	for _, job := range otherJobs {
		c := job.client
		if _, ok := gotClients[c]; !ok {
			t.Fatalf("unaffected cid=%d missing from shared Clients registry", job.cid)
		}
		if c.ownerServer.Load() != server {
			t.Fatalf("unaffected cid=%d ownerServer changed/clobbered", job.cid)
		}
		if c.closingGID.Load() != 0 || c.closeOwnerToken.Load() != 0 {
			t.Fatalf("unaffected cid=%d closing identity clobbered: gid=%d token=%d", job.cid, c.closingGID.Load(), c.closeOwnerToken.Load())
		}
		if _, status := c.getConn(); status == ws.CLOSED {
			t.Fatalf("unaffected cid=%d unexpectedly CLOSED", job.cid)
		}
	}
	if og, oc := p0mfOwnerTokenEntries(server); og != 0 || oc != 0 {
		t.Fatalf("owner token index residual after target close: byGID=%d byClient=%d", og, oc)
	}
	if lg, lc := p0mfLegacyGIDEntries(server); lg != 0 || lc != 0 {
		t.Fatalf("legacy GID index residual after target close: byGID=%d byClient=%d", lg, lc)
	}
	p0mfTargetLogClean(t, srv, targetCID, otherJobs, targetPayload, 0)

	// 未受影响连接在目标关闭后仍可继续发送探测帧与心跳。
	for _, job := range otherJobs {
		probe := fmt.Sprintf("p0mf-fp-probe-c%d", job.cid)
		p := p0mcRawFrame(connectBinaryType, []byte(probe))
		if err := job.client.SendBytes(&p); err != nil {
			t.Fatalf("unaffected cid=%d probe SendBytes: %v", job.cid, err)
		}
		if err := p0WOSendOneHeartbeat(job.client); err != nil {
			t.Fatalf("unaffected cid=%d probe heartbeat: %v", job.cid, err)
		}
		srv.logFor(job.cid).waitFor(t, 2*time.Second, fmt.Sprintf("cid=%d probe after target failure", job.cid), func(frames []p0mcRawFrameRecord, _, _ []string) bool {
			return p0mcCountBinary(frames, probe) == 1 && p0mcCountRawType(frames, ws.HEARTBEAT) >= 2
		})
	}

	for _, job := range otherJobs {
		if err := job.client.Close(); err != nil {
			t.Fatalf("unaffected cid=%d Close: %v", job.cid, err)
		}
		srv.waitClosed(t, job.cid, 2*time.Second)
		if got := onClose[job.cid].Load(); got != 1 {
			t.Fatalf("unaffected cid=%d OnClose calls=%d, want 1", job.cid, got)
		}
		p0WORequireNoConcurrentWrite(t, job.tracker)
	}
	if got := len(p0mcClientsSnapshot(server)); got != 0 {
		t.Fatalf("registered clients after all closes=%d, want 0", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	stopErr := server.Stop(ctx)
	cancel()
	if stopErr != nil {
		t.Fatalf("WebSocketClientServer Stop: %v", stopErr)
	}
	if og, oc := p0mfOwnerTokenEntries(server); og != 0 || oc != 0 {
		t.Fatalf("owner token index residual after Stop: byGID=%d byClient=%d", og, oc)
	}
	if lg, lc := p0mfLegacyGIDEntries(server); lg != 0 || lc != 0 {
		t.Fatalf("legacy GID index residual after Stop: byGID=%d byClient=%d", lg, lc)
	}
	waitFor(t, 3*time.Second, func() bool {
		now := countClientGoroutines()
		return now["watchContext"] <= baseGoroutines["watchContext"] &&
			now["reciveData"] <= baseGoroutines["reciveData"] &&
			now["Heartbeat"] <= baseGoroutines["Heartbeat"]
	}, "connect goroutines did not exit after faultpoint isolation")
}

// ==================== 4. 共享根包 Server/Space 广播慢/失败连接隔离 ====================

type p0mfServerConn struct {
	fault   *p0ShortWriteConn
	tracked *p0WOTrackedConn
	tracker *p0WOTracker
	gate    *p0WOGate
}

type p0mfFaultListener struct {
	net.Listener
	env *p0mfRootEnv
}

func (l *p0mfFaultListener) Accept() (net.Conn, error) {
	raw, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	sc := &p0mfServerConn{
		fault:   newP0ShortWriteConn(raw),
		tracker: &p0WOTracker{},
		gate:    newP0WOGate(),
	}
	sc.tracked = &p0WOTrackedConn{Conn: sc.fault, tracker: sc.tracker, gate: sc.gate}
	l.env.mu.Lock()
	l.env.serverConns = append(l.env.serverConns, sc)
	l.env.mu.Unlock()
	return sc.tracked, nil
}

type p0mfRootEnv struct {
	srv         *ws.Server
	space       *ws.Space
	ts          *httptest.Server
	url         string
	joined      chan *ws.Client
	mu          sync.Mutex
	serverConns []*p0mfServerConn
	errMu       sync.Mutex
	handlerErr  error
	closeOnce   sync.Once
}

func (e *p0mfRootEnv) recordHandlerErr(err error) {
	if err == nil {
		return
	}
	e.errMu.Lock()
	if e.handlerErr == nil {
		e.handlerErr = err
	}
	e.errMu.Unlock()
}

func (e *p0mfRootEnv) handlerError() error {
	e.errMu.Lock()
	defer e.errMu.Unlock()
	return e.handlerErr
}

func (e *p0mfRootEnv) serverConnSnapshot() []*p0mfServerConn {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]*p0mfServerConn, len(e.serverConns))
	copy(out, e.serverConns)
	return out
}

func newP0mfRootEnv(t *testing.T) *p0mfRootEnv {
	t.Helper()
	sp, err := ws.NewSpace("p0mf-shared-room", nil)
	if err != nil {
		t.Fatalf("NewSpace: %v", err)
	}
	env := &p0mfRootEnv{
		space:  sp,
		joined: make(chan *ws.Client, 16),
	}
	cfg := &ws.WSConfig{
		Addr:                  "127.0.0.1:0",
		IdleTimeout:           -1,
		ProtocolVersion:       "v1",
		DefaultAcceptAuth:     true,
		SendQueueSize:         8,
		MaxQueuedBytes:        1 << 20,
		WriteTimeoutSeconds:   5,
		AuthTimeoutSeconds:    5,
		ConnectTimeoutSeconds: 5,
		SlowConsumerMaxDrops:  0,
	}
	srv, err := ws.NewServer(context.Background(), cfg, p0WireDiscardLogger(), func(s *ws.Server) {
		s.OnAuth = func(c *ws.Client, _ *[]byte) error {
			c.SetAuth(true)
			if err := c.JoinSpace(sp); err != nil {
				return err
			}
			env.joined <- c
			return nil
		}
	}, nil)
	if err != nil {
		t.Fatalf("ws.NewServer: %v", err)
	}
	env.srv = srv
	if err := srv.JoinSpace(sp); err != nil {
		t.Fatalf("Server.JoinSpace: %v", err)
	}
	srv.SetOnBinaryMessage(func(typ uint32, c *ws.Client, msg *[]byte) error {
		if typ != uint32(p0mcReqType) {
			return nil
		}
		var req p0mcEchoReq
		if err := jsonUnmarshalP0mf(*msg, &req); err != nil {
			env.recordHandlerErr(err)
			return err
		}
		resp := p0mcEchoResp{Client: req.Client, Seq: req.Seq, Data: req.Data}
		if err := c.SendData(p0mcEchoType, resp); err != nil {
			env.recordHandlerErr(err)
			return err
		}
		return nil
	})
	ts := httptest.NewUnstartedServer(srv)
	ts.Listener = &p0mfFaultListener{Listener: ts.Listener, env: env}
	ts.Start()
	env.ts = ts
	env.url = "ws" + strings.TrimPrefix(ts.URL, "http")
	t.Cleanup(func() { env.shutdown(t) })
	return env
}

func (e *p0mfRootEnv) shutdown(t *testing.T) {
	t.Helper()
	e.closeOnce.Do(func() {
		conns := e.serverConnSnapshot()
		for _, sc := range conns {
			sc.gate.stop()
		}
		e.ts.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := e.srv.Stop(ctx); err != nil {
			t.Errorf("p0mf root server Stop: %v", err)
		}
		for _, sc := range conns {
			p0WORequireNoConcurrentWrite(t, sc.tracker)
		}
	})
}

type p0mfRootClient struct {
	cid          int
	client       *ClientConnect
	recv         *p0mcTypedLog
	serverClient *ws.Client
}

func p0mfDialRootClient(t *testing.T, env *p0mfRootEnv, cid int, conf *ClientConfig) *p0mfRootClient {
	t.Helper()
	confCopy := *conf
	confCopy.ConnectUrl = fmt.Sprintf("%s/?cid=%d", env.url, cid)
	confCopy.HeartbeatTime = time.Hour
	confCopy.WriteTimeout = 5 * time.Second
	confCopy.ProtocolVersion = "v1"
	if confCopy.Logger == nil {
		confCopy.Logger = p0WireDiscardLogger()
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &confCopy, nil)
	if err != nil {
		t.Fatalf("p0mf root dial cid=%d: %v", cid, err)
	}
	recv := newP0mcTypedLog()
	c.SetOnBinaryMessage(func(messageType uint32, _ *ClientConnect, message *[]byte) error {
		var payload []byte
		if message != nil {
			payload = append([]byte(nil), (*message)...)
		}
		recv.add(messageType, payload)
		return nil
	})
	if err := c.Start(); err != nil {
		_ = c.Close()
		t.Fatalf("p0mf root client cid=%d Start: %v", cid, err)
	}
	auth := []byte(fmt.Sprintf("p0mf-root-auth-c%d", cid))
	if err := c.SendAuthData(&auth); err != nil {
		_ = c.Close()
		t.Fatalf("p0mf root client cid=%d SendAuthData: %v", cid, err)
	}
	var serverClient *ws.Client
	select {
	case serverClient = <-env.joined:
	case <-time.After(3 * time.Second):
		_ = c.Close()
		t.Fatalf("p0mf root client cid=%d OnAuth/JoinSpace did not complete", cid)
	}
	waitFor(t, 3*time.Second, func() bool { return serverClient.IsAuthenticated() }, fmt.Sprintf("p0mf root client cid=%d authenticated", cid))
	t.Cleanup(func() { _ = c.Close() })
	return &p0mfRootClient{cid: cid, client: c, recv: recv, serverClient: serverClient}
}

func jsonUnmarshalP0mf(data []byte, v any) error {
	return json.Unmarshal(data, v)
}

func p0mfBroadcastErrorClientID(err error) int64 {
	if err == nil {
		return 0
	}
	if idErr, ok := err.(interface{ ClientID() int64 }); ok {
		return idErr.ClientID()
	}
	return 0
}

func TestP0MultiConnFaultSharedServerBroadcastIsolation(t *testing.T) {
	const (
		connCount = 4
		slowCID   = 1
		bcastN    = 20
		echoN     = 4
	)
	baseGoroutines := countClientGoroutines()
	env := newP0mfRootEnv(t)
	clients := make([]*p0mfRootClient, connCount)
	for cid := 0; cid < connCount; cid++ {
		conf := &ClientConfig{
			ID:            int64(500 + cid),
			Name:          fmt.Sprintf("p0mf-root-c%d", cid),
			Logger:        p0WireDiscardLogger(),
			HeartbeatTime: time.Hour,
		}
		if cid == 2 {
			conf.WriteEngineMode = WriteEngineSingleWriter
			conf.SendQueue = SendQueueConfig{Size: 128, MaxQueuedBytes: 1 << 20, CloseDrainTimeout: time.Second}
		}
		clients[cid] = p0mfDialRootClient(t, env, cid, conf)
	}
	conns := env.serverConnSnapshot()
	if len(conns) != connCount {
		t.Fatalf("gate/fault wrapped server conns=%d, want %d", len(conns), connCount)
	}
	slowConn := conns[slowCID]
	slowID := clients[slowCID].serverClient.ID

	// 慢连接服务端下一次写阻塞，释放后返回短写失败。先发首条广播触发阻塞。
	entered, releaseSlow := slowConn.fault.armNextBlockThenFail(0, p0ErrCustomShortWrite)
	t.Cleanup(releaseSlow)

	slowClient := clients[slowCID]
	slowServerClient := slowClient.serverClient
	// 快连接并发发送回显请求，慢连接只参与广播接收。
	type sendRes struct {
		cid int
		err error
	}
	echoDone := make(chan sendRes, connCount)
	for cid := 0; cid < connCount; cid++ {
		if cid == slowCID {
			continue
		}
		cid := cid
		cl := clients[cid]
		go func() {
			for seq := 0; seq < echoN; seq++ {
				req := p0mcEchoReq{Client: cid, Seq: seq, Data: fmt.Sprintf("echo-%d-%d", cid, seq)}
				if err := cl.client.SendData(p0mcReqType, req); err != nil {
					echoDone <- sendRes{cid: cid, err: err}
					return
				}
			}
			echoDone <- sendRes{cid: cid}
		}()
	}
	first := p0mcBroadcastMsg{Seq: 0, Data: "bcast-0"}
	if errs := env.space.SendAll(0, p0mcBroadcastType, first); len(errs) != 0 {
		t.Fatalf("first broadcast returned errors: %v", errs)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("slow server write did not enter fault gate")
	}

	// 继续广播直至慢连接队列满并产生丢弃错误；每发一条后等待快连接收到该序号，
	// 保证快连接队列不堆积（慢连接保持阻塞），任何错误都只能归属慢连接。
	slowDropErrors := 0
	waitFastBroadcast := func(want int) {
		t.Helper()
		for cid := 0; cid < connCount; cid++ {
			if cid == slowCID {
				continue
			}
			cl := clients[cid]
			waitFor(t, 4*time.Second, func() bool {
				frames := cl.recv.snapshot()
				n := 0
				for _, f := range frames {
					if f.typ == uint32(p0mcBroadcastType) {
						n++
					}
				}
				return n >= want
			}, fmt.Sprintf("fast cid=%d receives broadcast seq=%d while slow blocked", cid, want-1))
		}
	}
	for seq := 1; seq < bcastN; seq++ {
		msg := p0mcBroadcastMsg{Seq: seq, Data: fmt.Sprintf("bcast-%d", seq)}
		errs := env.space.SendAll(0, p0mcBroadcastType, msg)
		for _, err := range errs {
			id := p0mfBroadcastErrorClientID(err)
			if id != slowID {
				t.Fatalf("seq=%d broadcast error attributed to client=%d, want only slow client=%d: %v", seq, id, slowID, err)
			}
			slowDropErrors++
		}
		waitFastBroadcast(seq + 1)
	}
	if slowDropErrors == 0 {
		t.Fatal("slow connection queue never produced drop errors")
	}

	// 快连接必须完整收到所有广播与各自回显，且顺序/归属正确。
	fastCount := 0
	for cid := 0; cid < connCount; cid++ {
		if cid == slowCID {
			continue
		}
		fastCount++
		cl := clients[cid]
		frames := cl.recv.waitFor(t, 4*time.Second, fmt.Sprintf("fast cid=%d receives complete broadcast+echo", cid), func(frames []p0mcTypedFrame) bool {
			return len(frames) >= bcastN+echoN
		})
		if len(frames) != bcastN+echoN {
			t.Fatalf("fast cid=%d got %d frames, want %d", cid, len(frames), bcastN+echoN)
		}
		p0mcDecodeBroadcasts(t, frames, bcastN)
		p0mcDecodeEchoes(t, frames, cid, echoN)
	}
	for i := 0; i < connCount-1; i++ {
		select {
		case res := <-echoDone:
			if res.err != nil {
				t.Fatalf("fast cid=%d echo send: %v", res.cid, res.err)
			}
		case <-time.After(4 * time.Second):
			t.Fatal("fast echo send goroutine did not finish")
		}
	}
	if got := len(clients[slowCID].recv.snapshot()); got != 0 {
		t.Fatalf("slow cid=%d received %d frames while server write blocked", slowCID, got)
	}
	if fastCount != connCount-1 {
		t.Fatalf("fast client count=%d, want %d", fastCount, connCount-1)
	}

	// 失败计数器隔离：仅慢连接有丢弃计数，快连接无丢弃/预算异常且队列归零。
	slowStats := slowServerClient.Stats()
	if slowStats.DroppedMessages == 0 {
		t.Fatal("slow server client DroppedMessages=0, want >0")
	}
	if slowStats.BudgetAnomalies != 0 {
		t.Fatalf("slow server client BudgetAnomalies=%d, want 0", slowStats.BudgetAnomalies)
	}
	for cid := 0; cid < connCount; cid++ {
		if cid == slowCID {
			continue
		}
		stats := clients[cid].serverClient.Stats()
		if stats.DroppedMessages != 0 {
			t.Fatalf("fast cid=%d DroppedMessages=%d, want 0", cid, stats.DroppedMessages)
		}
		if stats.BudgetAnomalies != 0 {
			t.Fatalf("fast cid=%d BudgetAnomalies=%d, want 0", cid, stats.BudgetAnomalies)
		}
		if stats.QueuedBytes != 0 {
			t.Fatalf("fast cid=%d QueuedBytes=%d, want 0", cid, stats.QueuedBytes)
		}
	}
	if err := env.handlerError(); err != nil {
		t.Fatalf("root server echo handler error: %v", err)
	}

	// 释放慢连接写故障：仅慢连接失败关闭，快连接保持在线并继续收广播。
	releaseSlow()
	waitFor(t, 4*time.Second, func() bool {
		st := slowServerClient.Stats()
		return st.Status == ws.CLOSED || st.CloseDone
	}, "slow server client did not close after write failure")
	waitFor(t, 4*time.Second, func() bool {
		return env.srv.Stats().Clients == connCount-1
	}, "server client count did not drop only slow client")

	probeSeq := bcastN
	if errs := env.space.SendAll(0, p0mcBroadcastType, p0mcBroadcastMsg{Seq: probeSeq, Data: fmt.Sprintf("bcast-%d", probeSeq)}); len(errs) != 0 {
		t.Fatalf("broadcast after slow close returned errors: %v", errs)
	}
	for cid := 0; cid < connCount; cid++ {
		if cid == slowCID {
			continue
		}
		cl := clients[cid]
		frames := cl.recv.waitFor(t, 4*time.Second, fmt.Sprintf("fast cid=%d receives post-close broadcast", cid), func(frames []p0mcTypedFrame) bool {
			return len(frames) >= bcastN+echoN+1
		})
		if len(frames) != bcastN+echoN+1 {
			t.Fatalf("fast cid=%d got %d frames after slow close, want %d", cid, len(frames), bcastN+echoN+1)
		}
		p0mcDecodeBroadcasts(t, frames, bcastN+1)
		p0mcDecodeEchoes(t, frames, cid, echoN)
	}
	if err := env.handlerError(); err != nil {
		t.Fatalf("root server handler error after slow close: %v", err)
	}
	for _, sc := range conns {
		p0WORequireNoConcurrentWrite(t, sc.tracker)
	}
	if st := env.srv.Stats(); st.BudgetAnomalies != 0 {
		t.Fatalf("server BudgetAnomalies=%d, want 0", st.BudgetAnomalies)
	}

	for cid := 0; cid < connCount; cid++ {
		if cid == slowCID {
			continue
		}
		if err := clients[cid].client.Close(); err != nil {
			t.Fatalf("fast cid=%d Close: %v", cid, err)
		}
	}
	env.shutdown(t)
	waitFor(t, 3*time.Second, func() bool {
		now := countClientGoroutines()
		return now["watchContext"] <= baseGoroutines["watchContext"] &&
			now["reciveData"] <= baseGoroutines["reciveData"] &&
			now["Heartbeat"] <= baseGoroutines["Heartbeat"]
	}, "connect goroutines did not exit after shared broadcast isolation")
}
