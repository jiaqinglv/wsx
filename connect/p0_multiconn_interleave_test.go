package connect

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
)

// p0mc 前缀用于多连接/调度交错 P0 测试辅助，避免与其他测试文件命名冲突。

func p0mcRawFrame(typ ws.ClientMessageType, payload []byte) []byte {
	out := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(out[:4], uint32(typ))
	copy(out[4:], payload)
	return out
}

func p0mcFrameType(data []byte) ws.ClientMessageType {
	if len(data) < 4 {
		return 0
	}
	if len(data) >= 8 && data[0] == 'W' && data[1] == 'S' {
		return ws.ClientMessageType(binary.BigEndian.Uint32(data[4:8]))
	}
	return ws.ClientMessageType(binary.BigEndian.Uint32(data[:4]))
}

func p0mcFramePayload(data []byte) []byte {
	if len(data) >= 8 && data[0] == 'W' && data[1] == 'S' {
		return data[8:]
	}
	if len(data) >= 4 {
		return data[4:]
	}
	return nil
}

type p0mcRawFrameRecord struct {
	messageType int
	data        []byte
}

// p0mcConnLog 记录单条原始连接上的数据帧与控制帧；changed 在追加时关闭并替换，支持无轮询等待。
type p0mcConnLog struct {
	mu      sync.Mutex
	frames  []p0mcRawFrameRecord
	pings   []string
	pongs   []string
	changed chan struct{}
}

func newP0mcConnLog() *p0mcConnLog {
	return &p0mcConnLog{changed: make(chan struct{})}
}

func (l *p0mcConnLog) broadcastLocked() {
	close(l.changed)
	l.changed = make(chan struct{})
}

func (l *p0mcConnLog) addFrame(messageType int, data []byte) {
	cp := append([]byte(nil), data...)
	l.mu.Lock()
	l.frames = append(l.frames, p0mcRawFrameRecord{messageType: messageType, data: cp})
	l.broadcastLocked()
	l.mu.Unlock()
}

func (l *p0mcConnLog) addPing(data string) {
	l.mu.Lock()
	l.pings = append(l.pings, data)
	l.broadcastLocked()
	l.mu.Unlock()
}

func (l *p0mcConnLog) addPong(data string) {
	l.mu.Lock()
	l.pongs = append(l.pongs, data)
	l.broadcastLocked()
	l.mu.Unlock()
}

func (l *p0mcConnLog) snapshot() ([]p0mcRawFrameRecord, []string, []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	frames := make([]p0mcRawFrameRecord, len(l.frames))
	copy(frames, l.frames)
	pings := append([]string(nil), l.pings...)
	pongs := append([]string(nil), l.pongs...)
	return frames, pings, pongs
}

func (l *p0mcConnLog) waitFor(t *testing.T, timeout time.Duration, desc string, pred func(frames []p0mcRawFrameRecord, pings, pongs []string) bool) ([]p0mcRawFrameRecord, []string, []string) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		l.mu.Lock()
		frames := make([]p0mcRawFrameRecord, len(l.frames))
		copy(frames, l.frames)
		pings := append([]string(nil), l.pings...)
		pongs := append([]string(nil), l.pongs...)
		changed := l.changed
		l.mu.Unlock()
		if pred(frames, pings, pongs) {
			return frames, pings, pongs
		}
		select {
		case <-changed:
		case <-timer.C:
			l.mu.Lock()
			frames = make([]p0mcRawFrameRecord, len(l.frames))
			copy(frames, l.frames)
			pings = append([]string(nil), l.pings...)
			pongs = append([]string(nil), l.pongs...)
			l.mu.Unlock()
			if pred(frames, pings, pongs) {
				return frames, pings, pongs
			}
			t.Fatalf("timeout waiting for %s (frames=%d pings=%v pongs=%v)", desc, len(frames), pings, pongs)
		}
	}
}

// p0mcRawServer 是共享原始 WebSocket 测试服务端：按 ?cid= 标识每条连接，为每条连接
// 独立记录数据帧和 Ping/Pong 控制帧，并能观察连接关闭。
type p0mcRawServer struct {
	srv   *httptest.Server
	wsURL string
	wg    sync.WaitGroup

	mu     sync.Mutex
	conns  map[int]*websocket.Conn
	logs   map[int]*p0mcConnLog
	closed map[int]chan struct{}
	close  map[int]*sync.Once
}

func newP0mcRawServer(t *testing.T) *p0mcRawServer {
	t.Helper()
	s := &p0mcRawServer{
		conns:  make(map[int]*websocket.Conn),
		logs:   make(map[int]*p0mcConnLog),
		closed: make(map[int]chan struct{}),
		close:  make(map[int]*sync.Once),
	}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.wg.Add(1)
		defer s.wg.Done()
		cid, err := strconv.Atoi(r.URL.Query().Get("cid"))
		if err != nil {
			http.Error(w, "missing cid", http.StatusBadRequest)
			return
		}
		log := s.logFor(cid)
		closedCh, closeOnce := s.closedFor(cid)
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			closeOnce.Do(func() { close(closedCh) })
			return
		}
		s.mu.Lock()
		s.conns[cid] = conn
		s.mu.Unlock()
		conn.SetPingHandler(func(appData string) error {
			log.addPing(appData)
			return conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(time.Second))
		})
		conn.SetPongHandler(func(appData string) error {
			log.addPong(appData)
			return nil
		})
		defer func() {
			closeOnce.Do(func() { close(closedCh) })
		}()
		for {
			messageType, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			log.addFrame(messageType, data)
		}
	}))
	s.wsURL = "ws" + strings.TrimPrefix(s.srv.URL, "http")
	t.Cleanup(func() {
		s.mu.Lock()
		conns := make([]*websocket.Conn, 0, len(s.conns))
		for _, conn := range s.conns {
			conns = append(conns, conn)
		}
		s.mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		s.srv.Close()
		done := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("p0mc raw server handlers did not exit")
		}
	})
	return s
}

func (s *p0mcRawServer) logFor(cid int) *p0mcConnLog {
	s.mu.Lock()
	defer s.mu.Unlock()
	if log := s.logs[cid]; log != nil {
		return log
	}
	log := newP0mcConnLog()
	s.logs[cid] = log
	return log
}

func (s *p0mcRawServer) closedFor(cid int) (chan struct{}, *sync.Once) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed[cid] == nil {
		s.closed[cid] = make(chan struct{})
		s.close[cid] = new(sync.Once)
	}
	return s.closed[cid], s.close[cid]
}

func (s *p0mcRawServer) waitClosed(t *testing.T, cid int, timeout time.Duration) {
	t.Helper()
	ch, _ := s.closedFor(cid)
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ch:
	case <-timer.C:
		t.Fatalf("timeout waiting for p0mc connection cid=%d close", cid)
	}
}

type p0mcClientConn struct {
	cid     int
	client  *ClientConnect
	tracker *p0WOTracker
	gate    *p0WOGate
}

func p0mcNewDialer(tracker *p0WOTracker, gate *p0WOGate) *websocket.Dialer {
	return &websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &p0WOTrackedConn{Conn: raw, tracker: tracker, gate: gate}, nil
		},
	}
}

func p0mcDial(t *testing.T, srv *p0mcRawServer, cid int, conf *ClientConfig) *p0mcClientConn {
	t.Helper()
	tracker := &p0WOTracker{}
	gate := newP0WOGate()
	confCopy := *conf
	confCopy.ConnectUrl = fmt.Sprintf("%s/?cid=%d", srv.wsURL, cid)
	confCopy.Dialer = p0mcNewDialer(tracker, gate)
	if confCopy.Logger == nil {
		confCopy.Logger = p0WireDiscardLogger()
	}
	if confCopy.ProtocolVersion == "" {
		confCopy.ProtocolVersion = "v1"
	}
	c, err := NewWebSocketClientWithContext(context.Background(), &confCopy, nil)
	if err != nil {
		t.Fatalf("p0mc dial cid=%d: %v", cid, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return &p0mcClientConn{cid: cid, client: c, tracker: tracker, gate: gate}
}

func p0mcServerClient(t *testing.T, srv *p0mcRawServer, server *WebSocketClientServer, cid int, conf *ClientConfig) *p0mcClientConn {
	t.Helper()
	tracker := &p0WOTracker{}
	gate := newP0WOGate()
	confCopy := *conf
	confCopy.ConnectUrl = fmt.Sprintf("%s/?cid=%d", srv.wsURL, cid)
	confCopy.Dialer = p0mcNewDialer(tracker, gate)
	if confCopy.Logger == nil {
		confCopy.Logger = p0WireDiscardLogger()
	}
	if confCopy.ProtocolVersion == "" {
		confCopy.ProtocolVersion = "v1"
	}
	c, err := server.NewClientConnect(&confCopy, nil, nil)
	if err != nil {
		t.Fatalf("p0mc NewClientConnect cid=%d: %v", cid, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return &p0mcClientConn{cid: cid, client: c, tracker: tracker, gate: gate}
}

func p0mcCountRawType(frames []p0mcRawFrameRecord, typ ws.ClientMessageType) int {
	n := 0
	for _, f := range frames {
		if f.messageType == websocket.BinaryMessage && p0mcFrameType(f.data) == typ {
			n++
		}
	}
	return n
}

func p0mcCountText(frames []p0mcRawFrameRecord, payload string) int {
	n := 0
	for _, f := range frames {
		if f.messageType == websocket.TextMessage && string(f.data) == payload {
			n++
		}
	}
	return n
}

func p0mcCountBinary(frames []p0mcRawFrameRecord, payload string) int {
	n := 0
	for _, f := range frames {
		if f.messageType != websocket.BinaryMessage {
			continue
		}
		if p0mcFrameType(f.data) != connectBinaryType {
			continue
		}
		if string(p0mcFramePayload(f.data)) == payload {
			n++
		}
	}
	return n
}

func p0mcValidateFrames(
	t *testing.T,
	frames []p0mcRawFrameRecord,
	wantAuth string,
	wantBinary map[string]int,
	wantText map[string]int,
	seq []string,
	minHeartbeats int,
) {
	t.Helper()
	binaryCounts := make(map[string]int)
	textCounts := make(map[string]int)
	authCount := 0
	heartbeatCount := 0
	seqPos := make(map[string]int, len(seq))
	for i, p := range seq {
		seqPos[p] = i
	}
	nextSeq := 0
	for i, f := range frames {
		switch f.messageType {
		case websocket.TextMessage:
			payload := string(f.data)
			if _, ok := wantText[payload]; !ok {
				t.Fatalf("conn frame %d: unexpected text payload %q", i, payload)
			}
			textCounts[payload]++
		case websocket.BinaryMessage:
			typ := p0mcFrameType(f.data)
			payload := p0mcFramePayload(f.data)
			switch typ {
			case ws.AUTH:
				authCount++
				if wantAuth == "" {
					t.Fatalf("conn frame %d: unexpected AUTH with auth disabled", i)
				}
				if string(payload) != wantAuth {
					t.Fatalf("conn frame %d: AUTH payload %q, want %q", i, string(payload), wantAuth)
				}
			case ws.HEARTBEAT:
				heartbeatCount++
			case connectBinaryType:
				p := string(payload)
				if _, ok := wantBinary[p]; !ok {
					t.Fatalf("conn frame %d: unexpected binary payload %q", i, p)
				}
				binaryCounts[p]++
				if idx, ok := seqPos[p]; ok {
					if idx != nextSeq {
						t.Fatalf("conn frame %d: sequence payload %q out of order: got %d want %d", i, p, idx, nextSeq)
					}
					nextSeq++
				}
			default:
				t.Fatalf("conn frame %d: unexpected binary frame type %v", i, typ)
			}
		default:
			t.Fatalf("conn frame %d: unexpected websocket message type %d", i, f.messageType)
		}
	}
	if wantAuth != "" {
		if authCount != 1 {
			t.Fatalf("AUTH frames=%d, want 1", authCount)
		}
	} else if authCount != 0 {
		t.Fatalf("AUTH frames=%d, want 0", authCount)
	}
	for p, want := range wantBinary {
		if got := binaryCounts[p]; got != want {
			t.Fatalf("binary payload %q count=%d, want %d", p, got, want)
		}
	}
	for p, want := range wantText {
		if got := textCounts[p]; got != want {
			t.Fatalf("text payload %q count=%d, want %d", p, got, want)
		}
	}
	if len(seq) > 0 && nextSeq != len(seq) {
		t.Fatalf("sequence coverage=%d, want %d", nextSeq, len(seq))
	}
	if heartbeatCount < minHeartbeats {
		t.Fatalf("HEARTBEAT frames=%d, want >=%d", heartbeatCount, minHeartbeats)
	}
}

type p0mcSendMode struct {
	name      string
	configure func(*ClientConfig)
}

func p0mcSendModes() []p0mcSendMode {
	return []p0mcSendMode{
		{
			name: "single_writer",
			configure: func(c *ClientConfig) {
				c.WriteEngineMode = WriteEngineSingleWriter
				c.SendQueue = SendQueueConfig{
					Size:              128,
					MaxQueuedBytes:    1 << 20,
					CloseDrainTimeout: time.Second,
				}
			},
		},
		{
			name:      "legacy_sync",
			configure: func(*ClientConfig) {},
		},
		{
			name: "legacy_sendqueue",
			configure: func(c *ClientConfig) {
				c.SendQueue = SendQueueConfig{
					Enabled:           true,
					Size:              128,
					MaxQueuedBytes:    1 << 20,
					WriteTimeout:      2 * time.Second,
					CloseDrainTimeout: time.Second,
				}
			},
		},
	}
}

func TestP0MultiConnInterleaveConcurrentSends(t *testing.T) {
	const connCount = 4
	for _, mode := range p0mcSendModes() {
		mode := mode
		t.Run(mode.name, func(t *testing.T) {
			srv := newP0mcRawServer(t)
			clients := make([]*p0mcClientConn, connCount)
			authPayloads := make([]string, connCount)
			for cid := 0; cid < connCount; cid++ {
				conf := &ClientConfig{
					ID:              int64(100 + cid),
					Name:            fmt.Sprintf("p0mc-%s-c%d", mode.name, cid),
					HeartbeatTime:   time.Hour,
					WriteTimeout:    5 * time.Second,
					ProtocolVersion: "v1",
					Logger:          p0WireDiscardLogger(),
				}
				mode.configure(conf)
				clients[cid] = p0mcDial(t, srv, cid, conf)
				authPayloads[cid] = fmt.Sprintf("p0mc-auth-%s-c%d", mode.name, cid)
			}

			// 阶段 1：所有连接同时发起 AUTH，各自写闸门阻塞在 net.Conn.Write；
			// 按交错顺序逐个释放，验证未释放连接不产生任何帧、AUTH 精确归属各自连接。
			authErrCh := make(chan error, connCount)
			for cid := 0; cid < connCount; cid++ {
				cl := clients[cid]
				payload := []byte(authPayloads[cid])
				cl.gate.Arm()
				go func() {
					authErrCh <- cl.client.SendAuthData(&payload)
				}()
			}
			for cid := 0; cid < connCount; cid++ {
				clients[cid].gate.waitEntered(t)
			}
			authOrder := []int{2, 0, 3, 1}
			released := make(map[int]bool, connCount)
			for _, cid := range authOrder {
				clients[cid].gate.ReleasePhase()
				released[cid] = true
				srv.logFor(cid).waitFor(t, 2*time.Second, fmt.Sprintf("cid=%d AUTH frame", cid), func(frames []p0mcRawFrameRecord, _, _ []string) bool {
					return p0mcCountRawType(frames, ws.AUTH) >= 1
				})
				for other := 0; other < connCount; other++ {
					if released[other] {
						continue
					}
					frames, _, _ := srv.logFor(other).snapshot()
					if len(frames) != 0 {
						t.Fatalf("cid=%d received %d frames while its write gate still armed", other, len(frames))
					}
				}
			}
			for i := 0; i < connCount; i++ {
				select {
				case err := <-authErrCh:
					if err != nil {
						t.Fatalf("concurrent SendAuthData failed: %v", err)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("SendAuthData did not complete")
				}
			}
			for cid := 0; cid < connCount; cid++ {
				if !clients[cid].client.isAuth() {
					t.Fatalf("cid=%d not authenticated after SendAuthData", cid)
				}
				frames, _, _ := srv.logFor(cid).snapshot()
				if got := p0mcCountRawType(frames, ws.AUTH); got != 1 {
					t.Fatalf("cid=%d AUTH count=%d, want 1", cid, got)
				}
				if got := string(p0mcFramePayload(frames[0].data)); got != authPayloads[cid] {
					t.Fatalf("cid=%d AUTH payload=%q, want %q", cid, got, authPayloads[cid])
				}
			}

			// 启动连接并等待初始心跳，确保后续竞争阶段所有业务操作都在已监听状态执行。
			for cid := 0; cid < connCount; cid++ {
				if err := clients[cid].client.Start(); err != nil {
					t.Fatalf("cid=%d Start: %v", cid, err)
				}
			}
			for cid := 0; cid < connCount; cid++ {
				srv.logFor(cid).waitFor(t, 2*time.Second, fmt.Sprintf("cid=%d initial heartbeat", cid), func(frames []p0mcRawFrameRecord, _, _ []string) bool {
					return p0mcCountRawType(frames, ws.HEARTBEAT) >= 1
				})
			}

			// 阶段 2：每连接先由 blocker 占领唯一写者并在闸门阻塞，再同时并发提交
			// 同步数据/顺序序列/owned/文本 owned/控制帧/心跳；按交错顺序释放写闸门。
			const (
				syncCount  = 4
				seqLen     = 3
				ownedCount = 2
				textCount  = 1
			)
			type clientExpect struct {
				binary map[string]int
				text   map[string]int
				seq    []string
			}
			expects := make([]clientExpect, connCount)
			for cid := 0; cid < connCount; cid++ {
				tag := fmt.Sprintf("%s-c%d", mode.name, cid)
				exp := clientExpect{binary: make(map[string]int), text: make(map[string]int)}
				addBin := func(p string) {
					exp.binary[p]++
				}
				addText := func(p string) {
					exp.text[p]++
				}
				blocker := "p0mc-blocker-" + tag
				addBin(blocker)
				for i := 0; i < syncCount; i++ {
					addBin(fmt.Sprintf("p0mc-sync-%s-%d", tag, i))
				}
				for i := 0; i < seqLen; i++ {
					p := fmt.Sprintf("p0mc-seq-%s-%d", tag, i)
					addBin(p)
					exp.seq = append(exp.seq, p)
				}
				for i := 0; i < ownedCount; i++ {
					addBin(fmt.Sprintf("p0mc-owned-%s-%d", tag, i))
				}
				for i := 0; i < textCount; i++ {
					addText(fmt.Sprintf("p0mc-text-%s-%d", tag, i))
				}
				expects[cid] = exp
			}

			totalOps := 1 + syncCount + ownedCount + textCount + 3 // blocker + seq goroutine + 3 control
			errCh := make(chan error, totalOps*connCount)
			releases := make([]atomic.Int32, connCount*(ownedCount+textCount))
			releaseBase := func(cid int) int { return cid * (ownedCount + textCount) }

			baselineFrames := make([]int, connCount)
			for cid := 0; cid < connCount; cid++ {
				frames, _, _ := srv.logFor(cid).snapshot()
				baselineFrames[cid] = len(frames)
				clients[cid].gate.Arm()
			}
			for cid := 0; cid < connCount; cid++ {
				cl := clients[cid]
				blocker := p0mcRawFrame(connectBinaryType, []byte(fmt.Sprintf("p0mc-blocker-%s-c%d", mode.name, cid)))
				go func() {
					errCh <- cl.client.SendBytes(&blocker)
				}()
			}
			for cid := 0; cid < connCount; cid++ {
				clients[cid].gate.waitEntered(t)
			}

			ready := make(chan struct{}, totalOps*connCount)
			invoking := make(chan struct{}, totalOps*connCount)
			start := make(chan struct{})
			launch := func(fn func() error) {
				go func() {
					ready <- struct{}{}
					<-start
					invoking <- struct{}{}
					errCh <- fn()
				}()
			}
			for cid := 0; cid < connCount; cid++ {
				cl := clients[cid]
				tag := fmt.Sprintf("%s-c%d", mode.name, cid)
				for i := 0; i < syncCount; i++ {
					payload := fmt.Sprintf("p0mc-sync-%s-%d", tag, i)
					launch(func() error {
						frame := p0mcRawFrame(connectBinaryType, []byte(payload))
						return cl.client.SendBytes(&frame)
					})
				}
				launch(func() error {
					for i := 0; i < seqLen; i++ {
						frame := p0mcRawFrame(connectBinaryType, []byte(fmt.Sprintf("p0mc-seq-%s-%d", tag, i)))
						if err := cl.client.SendBytes(&frame); err != nil {
							return fmt.Errorf("sequence payload %d: %w", i, err)
						}
					}
					return nil
				})
				for i := 0; i < ownedCount; i++ {
					idx := releaseBase(cid) + i
					payload := fmt.Sprintf("p0mc-owned-%s-%d", tag, i)
					launch(func() error {
						frame := p0mcRawFrame(connectBinaryType, []byte(payload))
						return cl.client.SendBytesOwned(frame, func() { releases[idx].Add(1) })
					})
				}
				for i := 0; i < textCount; i++ {
					idx := releaseBase(cid) + ownedCount + i
					payload := fmt.Sprintf("p0mc-text-%s-%d", tag, i)
					launch(func() error {
						return cl.client.SendTextOwned([]byte(payload), func() { releases[idx].Add(1) })
					})
				}
				launch(func() error { return cl.client.Ping("p0mc-ping-" + tag) })
				launch(func() error { return cl.client.Pong("p0mc-pong-" + tag) })
				launch(func() error { return p0WOSendOneHeartbeat(cl.client) })
			}

			rest := totalOps*connCount - connCount
			for i := 0; i < rest; i++ {
				select {
				case <-ready:
				case <-time.After(2 * time.Second):
					t.Fatal("contention goroutines did not become ready")
				}
			}
			close(start)
			for i := 0; i < rest; i++ {
				select {
				case <-invoking:
				case <-time.After(2 * time.Second):
					t.Fatal("contention goroutines did not invoke send APIs")
				}
			}

			for cid := 0; cid < connCount; cid++ {
				cl := clients[cid]
				if cl.client.sendQueue == nil {
					continue
				}
				if cl.client.sendQueue.unifiedWriter {
					wantQueued := syncCount + ownedCount + textCount + 2 + 1
					waitFor(t, 2*time.Second, func() bool {
						q := cl.client.sendQueue
						q.mu.Lock()
						defer q.mu.Unlock()
						return q.count >= wantQueued && len(q.hbWaiters) >= 1
					}, fmt.Sprintf("cid=%d single writer operations queued behind blocked write", cid))
				} else {
					wantQueued := syncCount + seqLen + ownedCount + textCount
					waitFor(t, 2*time.Second, func() bool {
						q := cl.client.sendQueue
						q.mu.Lock()
						defer q.mu.Unlock()
						return q.count >= wantQueued && len(q.hbWaiters) >= 1
					}, fmt.Sprintf("cid=%d sendqueue operations queued behind blocked write", cid))
				}
			}
			for i := range releases {
				if got := releases[i].Load(); got != 0 {
					t.Fatalf("owned callback %d fired while writes still blocked: %d", i, got)
				}
			}

			releaseOrder := []int{3, 1, 0, 2}
			for _, cid := range releaseOrder {
				clients[cid].gate.ReleasePhase()
				srv.logFor(cid).waitFor(t, 3*time.Second, fmt.Sprintf("cid=%d blocker after release", cid), func(frames []p0mcRawFrameRecord, _, _ []string) bool {
					return len(frames) > baselineFrames[cid]
				})
			}

			for i := 0; i < totalOps*connCount; i++ {
				select {
				case err := <-errCh:
					if err != nil {
						t.Fatalf("concurrent send operation failed: %v", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatalf("concurrent send operation did not complete (%d/%d received)", i, totalOps*connCount)
				}
			}
			wantCallbacks := int32(ownedCount + textCount)
			for cid := 0; cid < connCount; cid++ {
				for i := 0; i < int(wantCallbacks); i++ {
					idx := releaseBase(cid) + i
					waitFor(t, 2*time.Second, func() bool { return releases[idx].Load() == 1 }, fmt.Sprintf("cid=%d owned callback %d", cid, i))
				}
				// 所有帧到达服务端后再次确认每个 owned 回调仍恰好一次。
				waitFor(t, 3*time.Second, func() bool {
					frames, _, _ := srv.logFor(cid).snapshot()
					if len(frames) == 0 {
						return false
					}
					for p, want := range expects[cid].binary {
						if p0mcCountBinary(frames, p) != want {
							return false
						}
					}
					for p, want := range expects[cid].text {
						if p0mcCountText(frames, p) != want {
							return false
						}
					}
					return p0mcCountRawType(frames, ws.HEARTBEAT) >= 2
				}, fmt.Sprintf("cid=%d expected frames did not arrive", cid))
				for i := 0; i < int(wantCallbacks); i++ {
					idx := releaseBase(cid) + i
					if got := releases[idx].Load(); got != 1 {
						t.Fatalf("cid=%d owned callback %d calls=%d, want 1", cid, i, got)
					}
				}

				frames, pings, pongs := srv.logFor(cid).waitFor(t, 3*time.Second, fmt.Sprintf("cid=%d all frames and control", cid), func(frames []p0mcRawFrameRecord, pings, pongs []string) bool {
					ping := "p0mc-ping-" + fmt.Sprintf("%s-c%d", mode.name, cid)
					pong := "p0mc-pong-" + fmt.Sprintf("%s-c%d", mode.name, cid)
					if len(pings) == 0 || len(pongs) == 0 {
						return false
					}
					if pings[0] != ping || pongs[0] != pong {
						return false
					}
					return p0mcCountRawType(frames, ws.HEARTBEAT) >= 2
				})
				if len(pings) != 1 || pings[0] != fmt.Sprintf("p0mc-ping-%s-c%d", mode.name, cid) {
					t.Fatalf("cid=%d pings=%v", cid, pings)
				}
				if len(pongs) != 1 || pongs[0] != fmt.Sprintf("p0mc-pong-%s-c%d", mode.name, cid) {
					t.Fatalf("cid=%d pongs=%v", cid, pongs)
				}
				p0mcValidateFrames(t, frames, authPayloads[cid], expects[cid].binary, expects[cid].text, expects[cid].seq, 2)
				p0WORequireNoConcurrentWrite(t, clients[cid].tracker)
			}

			// 竞争结束后每条连接仍健康可发送，验证帧边界与复用连接未被破坏。
			for cid := 0; cid < connCount; cid++ {
				probe := fmt.Sprintf("p0mc-probe-%s-c%d", mode.name, cid)
				frame := p0mcRawFrame(connectBinaryType, []byte(probe))
				if err := clients[cid].client.SendBytes(&frame); err != nil {
					t.Fatalf("cid=%d probe send: %v", cid, err)
				}
				expects[cid].binary[probe]++
				srv.logFor(cid).waitFor(t, 2*time.Second, fmt.Sprintf("cid=%d probe", cid), func(frames []p0mcRawFrameRecord, _, _ []string) bool {
					return p0mcCountBinary(frames, probe) == 1
				})
			}
			for cid := 0; cid < connCount; cid++ {
				if err := clients[cid].client.Close(); err != nil {
					t.Fatalf("cid=%d Close: %v", cid, err)
				}
				frames, _, _ := srv.logFor(cid).snapshot()
				p0mcValidateFrames(t, frames, authPayloads[cid], expects[cid].binary, expects[cid].text, expects[cid].seq, 2)
				p0WORequireNoConcurrentWrite(t, clients[cid].tracker)
			}
		})
	}
}

func p0mcClientsSnapshot(s *WebSocketClientServer) map[*ClientConnect]struct{} {
	if s.RWMutex != nil {
		s.RWMutex.RLock()
		defer s.RWMutex.RUnlock()
	}
	out := make(map[*ClientConnect]struct{}, len(s.Clients))
	for _, c := range s.Clients {
		if c != nil {
			out[c] = struct{}{}
		}
	}
	return out
}

func TestP0MultiConnInterleaveCloseIsolation(t *testing.T) {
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

	const connCount = 3
	clients := make([]*p0mcClientConn, connCount)
	onCloseCounts := make([]atomic.Int32, connCount)
	for cid := 0; cid < connCount; cid++ {
		conf := &ClientConfig{
			ID:              int64(200 + cid),
			Name:            fmt.Sprintf("p0mc-close-c%d", cid),
			NoAuth:          true,
			HeartbeatTime:   time.Hour,
			WriteTimeout:    5 * time.Second,
			ProtocolVersion: "v1",
			Logger:          p0WireDiscardLogger(),
		}
		switch cid {
		case 1:
			conf.WriteEngineMode = WriteEngineSingleWriter
			conf.SendQueue = SendQueueConfig{Size: 128, MaxQueuedBytes: 1 << 20, CloseDrainTimeout: time.Second}
		case 2:
			conf.SendQueue = SendQueueConfig{Enabled: true, Size: 128, MaxQueuedBytes: 1 << 20, WriteTimeout: 2 * time.Second, CloseDrainTimeout: time.Second}
		}
		cl := p0mcServerClient(t, srv, server, cid, conf)
		clients[cid] = cl
		cl.client.SetOnClose(func(int64, string) error {
			onCloseCounts[cid].Add(1)
			return nil
		})
		if err := cl.client.Start(); err != nil {
			t.Fatalf("cid=%d Start: %v", cid, err)
		}
	}
	for cid := 0; cid < connCount; cid++ {
		srv.logFor(cid).waitFor(t, 2*time.Second, fmt.Sprintf("cid=%d initial heartbeat", cid), func(frames []p0mcRawFrameRecord, _, _ []string) bool {
			return p0mcCountRawType(frames, ws.HEARTBEAT) >= 1
		})
	}
	if got := p0mcClientsSnapshot(server); len(got) != connCount {
		t.Fatalf("registered clients=%d, want %d", len(got), connCount)
	}

	// 阻塞未受影响的两条连接（single_writer 与 sendqueue），在其各自唯一写者被 gate 占住时
	// 追加发送/owned/心跳；同时并发关闭第三条连接（两个 goroutine 重复调用 Close）。
	for cid := 1; cid < connCount; cid++ {
		cl := clients[cid]
		cl.gate.Arm()
		blocker := p0mcRawFrame(connectBinaryType, []byte(fmt.Sprintf("p0mc-close-blocker-%d", cid)))
		go func() {
			if err := cl.client.SendBytes(&blocker); err != nil {
				t.Errorf("cid=%d blocker SendBytes: %v", cid, err)
			}
		}()
	}
	for cid := 1; cid < connCount; cid++ {
		clients[cid].gate.waitEntered(t)
	}

	ownedCalls := make([]atomic.Int32, connCount)
	errCh := make(chan error, 8)
	for cid := 1; cid < connCount; cid++ {
		cl := clients[cid]
		extra := p0mcRawFrame(connectBinaryType, []byte(fmt.Sprintf("p0mc-close-extra-%d", cid)))
		owned := p0mcRawFrame(connectBinaryType, []byte(fmt.Sprintf("p0mc-close-owned-%d", cid)))
		go func() { errCh <- cl.client.SendBytes(&extra) }()
		go func() {
			errCh <- cl.client.SendBytesOwned(owned, func() { ownedCalls[cid].Add(1) })
		}()
		go func() { errCh <- p0WOSendOneHeartbeat(cl.client) }()
	}
	for cid := 1; cid < connCount; cid++ {
		cl := clients[cid]
		waitFor(t, 2*time.Second, func() bool {
			q := cl.client.sendQueue
			q.mu.Lock()
			defer q.mu.Unlock()
			return q.count >= 2 && len(q.hbWaiters) >= 1
		}, fmt.Sprintf("cid=%d queued operations behind blocked write", cid))
		if got := ownedCalls[cid].Load(); got != 0 {
			t.Fatalf("cid=%d owned callback fired while blocked: %d", cid, got)
		}
	}

	closeStart := make(chan struct{})
	closeErrs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			<-closeStart
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			closeErrs <- clients[0].client.CloseContext(ctx)
		}()
	}
	close(closeStart)
	// 交错释放未受影响连接，与目标连接关闭并发执行。
	clients[2].gate.ReleasePhase()
	clients[1].gate.ReleasePhase()

	for i := 0; i < 2; i++ {
		select {
		case err := <-closeErrs:
			if err != nil {
				t.Fatalf("concurrent target CloseContext err=%v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("concurrent target CloseContext did not complete")
		}
	}
	if got := onCloseCounts[0].Load(); got != 1 {
		t.Fatalf("target OnClose calls=%d, want 1", got)
	}
	if _, status := clients[0].client.getConn(); status != ws.CLOSED {
		t.Fatalf("target status=%v, want CLOSED", status)
	}
	srv.waitClosed(t, 0, 2*time.Second)

	// 未受影响连接的后台操作全部成功且 owned 回调恰好一次。
	for i := 0; i < 6; i++ {
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("unaffected send/heartbeat failed during peer close: %v", err)
			}
		case <-time.After(4 * time.Second):
			t.Fatalf("unaffected operation did not complete (%d/6)", i)
		}
	}
	for cid := 1; cid < connCount; cid++ {
		waitFor(t, 2*time.Second, func() bool { return ownedCalls[cid].Load() == 1 }, fmt.Sprintf("cid=%d owned callback", cid))
		if got := ownedCalls[cid].Load(); got != 1 {
			t.Fatalf("cid=%d owned calls=%d, want 1", cid, got)
		}
		srv.logFor(cid).waitFor(t, 2*time.Second, fmt.Sprintf("cid=%d frames after peer close", cid), func(frames []p0mcRawFrameRecord, _, _ []string) bool {
			return p0mcCountBinary(frames, fmt.Sprintf("p0mc-close-blocker-%d", cid)) == 1 &&
				p0mcCountBinary(frames, fmt.Sprintf("p0mc-close-extra-%d", cid)) == 1 &&
				p0mcCountBinary(frames, fmt.Sprintf("p0mc-close-owned-%d", cid)) == 1 &&
				p0mcCountRawType(frames, ws.HEARTBEAT) >= 2
		})
		frames, _, _ := srv.logFor(cid).snapshot()
		if got := p0mcCountRawType(frames, ws.AUTH); got != 0 {
			t.Fatalf("cid=%d unexpected AUTH frames=%d", cid, got)
		}
		if got := onCloseCounts[cid].Load(); got != 0 {
			t.Fatalf("cid=%d OnClose fired early: %d", cid, got)
		}
	}

	// 共享 ClientServer 注册表只移除被关闭目标，其余连接仍在。
	gotClients := p0mcClientsSnapshot(server)
	if len(gotClients) != 2 {
		t.Fatalf("registered clients after target close=%d, want 2", len(gotClients))
	}
	if _, ok := gotClients[clients[0].client]; ok {
		t.Fatal("closed target still present in shared Clients registry")
	}
	for cid := 1; cid < connCount; cid++ {
		if _, ok := gotClients[clients[cid].client]; !ok {
			t.Fatalf("unaffected cid=%d missing from shared Clients registry", cid)
		}
	}
	if clients[0].client.ownerServer.Load() != nil {
		t.Fatal("closed target ownerServer not cleared")
	}

	// 目标关闭后未受影响连接仍可继续发送探测帧与心跳。
	for cid := 1; cid < connCount; cid++ {
		probe := fmt.Sprintf("p0mc-close-probe-%d", cid)
		frame := p0mcRawFrame(connectBinaryType, []byte(probe))
		if err := clients[cid].client.SendBytes(&frame); err != nil {
			t.Fatalf("cid=%d probe send after peer close: %v", cid, err)
		}
		if err := p0WOSendOneHeartbeat(clients[cid].client); err != nil {
			t.Fatalf("cid=%d probe heartbeat after peer close: %v", cid, err)
		}
		srv.logFor(cid).waitFor(t, 2*time.Second, fmt.Sprintf("cid=%d probe after peer close", cid), func(frames []p0mcRawFrameRecord, _, _ []string) bool {
			return p0mcCountBinary(frames, probe) == 1 && p0mcCountRawType(frames, ws.HEARTBEAT) >= 3
		})
	}

	for cid := 1; cid < connCount; cid++ {
		if err := clients[cid].client.Close(); err != nil {
			t.Fatalf("cid=%d Close: %v", cid, err)
		}
		srv.waitClosed(t, cid, 2*time.Second)
	}
	for cid := 0; cid < connCount; cid++ {
		if got := onCloseCounts[cid].Load(); got != 1 {
			t.Fatalf("cid=%d OnClose calls=%d, want 1", cid, got)
		}
		p0WORequireNoConcurrentWrite(t, clients[cid].tracker)
	}
	if got := p0mcClientsSnapshot(server); len(got) != 0 {
		t.Fatalf("registered clients after all closes=%d, want 0", len(got))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := server.Stop(ctx)
	cancel()
	if err != nil {
		t.Fatalf("WebSocketClientServer Stop: %v", err)
	}
	// close_owner owner_token 索引在全部关闭后无残留条目。
	if idx := server.closeOwnerIndex; idx != nil {
		idx.mu.Lock()
		byGID, byClient := len(idx.byGID), len(idx.byClient)
		idx.mu.Unlock()
		if byGID != 0 || byClient != 0 {
			t.Fatalf("close owner token index not cleaned: byGID=%d byClient=%d", byGID, byClient)
		}
	}
	waitFor(t, 3*time.Second, func() bool {
		now := countClientGoroutines()
		return now["watchContext"] <= baseGoroutines["watchContext"] &&
			now["reciveData"] <= baseGoroutines["reciveData"] &&
			now["Heartbeat"] <= baseGoroutines["Heartbeat"]
	}, "connect client goroutines did not exit after close isolation test")
}

// ==================== 共享根包 Server/Space 广播/回显测试 ====================

const (
	p0mcReqType       ws.ClientMessageType = 100
	p0mcEchoType      ws.ClientMessageType = 102
	p0mcBroadcastType ws.ClientMessageType = 103
)

type p0mcEchoReq struct {
	Client int    `json:"client"`
	Seq    int    `json:"seq"`
	Data   string `json:"data"`
}

type p0mcEchoResp struct {
	Client int    `json:"client"`
	Seq    int    `json:"seq"`
	Data   string `json:"data"`
}

type p0mcBroadcastMsg struct {
	Seq  int    `json:"seq"`
	Data string `json:"data"`
}

type p0mcTypedFrame struct {
	typ     uint32
	payload []byte
}

type p0mcTypedLog struct {
	mu      sync.Mutex
	frames  []p0mcTypedFrame
	changed chan struct{}
}

func newP0mcTypedLog() *p0mcTypedLog {
	return &p0mcTypedLog{changed: make(chan struct{})}
}

func (l *p0mcTypedLog) add(typ uint32, payload []byte) {
	cp := append([]byte(nil), payload...)
	l.mu.Lock()
	l.frames = append(l.frames, p0mcTypedFrame{typ: typ, payload: cp})
	close(l.changed)
	l.changed = make(chan struct{})
	l.mu.Unlock()
}

func (l *p0mcTypedLog) snapshot() []p0mcTypedFrame {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]p0mcTypedFrame, len(l.frames))
	copy(out, l.frames)
	return out
}

func (l *p0mcTypedLog) waitFor(t *testing.T, timeout time.Duration, desc string, pred func([]p0mcTypedFrame) bool) []p0mcTypedFrame {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		l.mu.Lock()
		frames := make([]p0mcTypedFrame, len(l.frames))
		copy(frames, l.frames)
		changed := l.changed
		l.mu.Unlock()
		if pred(frames) {
			return frames
		}
		select {
		case <-changed:
		case <-timer.C:
			l.mu.Lock()
			frames = make([]p0mcTypedFrame, len(l.frames))
			copy(frames, l.frames)
			l.mu.Unlock()
			if pred(frames) {
				return frames
			}
			t.Fatalf("timeout waiting for %s (frames=%d)", desc, len(frames))
		}
	}
}

type p0mcServerConn struct {
	tracker *p0WOTracker
	gate    *p0WOGate
}

type p0mcGatedListener struct {
	net.Listener
	env *p0mcRootEnv
}

func (l *p0mcGatedListener) Accept() (net.Conn, error) {
	raw, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	sc := &p0mcServerConn{tracker: &p0WOTracker{}, gate: newP0WOGate()}
	l.env.mu.Lock()
	l.env.serverConns = append(l.env.serverConns, sc)
	l.env.mu.Unlock()
	return &p0WOTrackedConn{Conn: raw, tracker: sc.tracker, gate: sc.gate}, nil
}

type p0mcRootEnv struct {
	srv         *ws.Server
	space       *ws.Space
	ts          *httptest.Server
	url         string
	joined      chan *ws.Client
	mu          sync.Mutex
	serverConns []*p0mcServerConn
	errMu       sync.Mutex
	handlerErr  error
	closeOnce   sync.Once
}

func (e *p0mcRootEnv) recordHandlerErr(err error) {
	if err == nil {
		return
	}
	e.errMu.Lock()
	if e.handlerErr == nil {
		e.handlerErr = err
	}
	e.errMu.Unlock()
}

func (e *p0mcRootEnv) handlerError() error {
	e.errMu.Lock()
	defer e.errMu.Unlock()
	return e.handlerErr
}

func (e *p0mcRootEnv) serverConnSnapshot() []*p0mcServerConn {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]*p0mcServerConn, len(e.serverConns))
	copy(out, e.serverConns)
	return out
}

func newP0mcRootEnv(t *testing.T) *p0mcRootEnv {
	t.Helper()
	sp, err := ws.NewSpace("p0mc-shared-room", nil)
	if err != nil {
		t.Fatalf("NewSpace: %v", err)
	}
	env := &p0mcRootEnv{
		space:  sp,
		joined: make(chan *ws.Client, 16),
	}
	cfg := &ws.WSConfig{
		Addr:                  "127.0.0.1:0",
		IdleTimeout:           -1,
		ProtocolVersion:       "v1",
		DefaultAcceptAuth:     true,
		SendQueueSize:         256,
		MaxQueuedBytes:        1 << 20,
		WriteTimeoutSeconds:   5,
		AuthTimeoutSeconds:    5,
		ConnectTimeoutSeconds: 5,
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
		if err := json.Unmarshal(*msg, &req); err != nil {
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
	ts.Listener = &p0mcGatedListener{Listener: ts.Listener, env: env}
	ts.Start()
	env.ts = ts
	env.url = "ws" + strings.TrimPrefix(ts.URL, "http")
	t.Cleanup(func() { env.shutdown(t) })
	return env
}

func (e *p0mcRootEnv) shutdown(t *testing.T) {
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
			t.Errorf("p0mc root server Stop: %v", err)
		}
		for _, sc := range conns {
			p0WORequireNoConcurrentWrite(t, sc.tracker)
		}
	})
}

type p0mcRootClient struct {
	cid          int
	client       *ClientConnect
	recv         *p0mcTypedLog
	serverClient *ws.Client
}

func p0mcDialRootClient(t *testing.T, env *p0mcRootEnv, cid int, conf *ClientConfig) *p0mcRootClient {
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
		t.Fatalf("p0mc root dial cid=%d: %v", cid, err)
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
		t.Fatalf("p0mc root client cid=%d Start: %v", cid, err)
	}
	auth := []byte(fmt.Sprintf("p0mc-root-auth-c%d", cid))
	if err := c.SendAuthData(&auth); err != nil {
		_ = c.Close()
		t.Fatalf("p0mc root client cid=%d SendAuthData: %v", cid, err)
	}
	var serverClient *ws.Client
	select {
	case serverClient = <-env.joined:
	case <-time.After(3 * time.Second):
		_ = c.Close()
		t.Fatalf("p0mc root client cid=%d OnAuth/JoinSpace did not complete", cid)
	}
	waitFor(t, 3*time.Second, func() bool { return serverClient.IsAuthenticated() }, fmt.Sprintf("p0mc root client cid=%d authenticated", cid))
	t.Cleanup(func() { _ = c.Close() })
	return &p0mcRootClient{cid: cid, client: c, recv: recv, serverClient: serverClient}
}

func p0mcDecodeBroadcasts(t *testing.T, frames []p0mcTypedFrame, want int) {
	t.Helper()
	next := 0
	broadcasts := 0
	for _, f := range frames {
		switch f.typ {
		case uint32(p0mcBroadcastType):
			var msg p0mcBroadcastMsg
			if err := json.Unmarshal(f.payload, &msg); err != nil {
				t.Fatalf("broadcast frame %d invalid JSON %q: %v", broadcasts, string(f.payload), err)
			}
			if msg.Seq != next {
				t.Fatalf("broadcast sequence out of order: got %d want %d (payload=%q)", msg.Seq, next, string(f.payload))
			}
			if wantData := fmt.Sprintf("bcast-%d", msg.Seq); msg.Data != wantData {
				t.Fatalf("broadcast seq=%d data=%q, want %q", msg.Seq, msg.Data, wantData)
			}
			next++
			broadcasts++
		case uint32(p0mcEchoType):
		default:
			t.Fatalf("unexpected client frame type=%d payload=%q", f.typ, string(f.payload))
		}
	}
	if broadcasts != want {
		t.Fatalf("broadcast frame count=%d, want %d", broadcasts, want)
	}
}

func p0mcDecodeEchoes(t *testing.T, frames []p0mcTypedFrame, cid, want int) {
	t.Helper()
	next := 0
	echoes := 0
	for _, f := range frames {
		if f.typ != uint32(p0mcEchoType) {
			continue
		}
		var msg p0mcEchoResp
		if err := json.Unmarshal(f.payload, &msg); err != nil {
			t.Fatalf("echo frame %d invalid JSON %q: %v", echoes, string(f.payload), err)
		}
		if msg.Client != cid {
			t.Fatalf("echo misrouted/cross-connection payload: got client=%d want %d (payload=%q)", msg.Client, cid, string(f.payload))
		}
		if msg.Seq != next {
			t.Fatalf("echo sequence out of order for cid=%d: got %d want %d", cid, msg.Seq, next)
		}
		wantData := fmt.Sprintf("echo-%d-%d", cid, msg.Seq)
		if msg.Data != wantData {
			t.Fatalf("echo cid=%d seq=%d data=%q, want %q", cid, msg.Seq, msg.Data, wantData)
		}
		next++
		echoes++
	}
	if echoes != want {
		t.Fatalf("cid=%d echo frame count=%d, want %d", cid, echoes, want)
	}
}

func TestP0MultiConnInterleaveSharedServerBroadcastEcho(t *testing.T) {
	const (
		connCount = 3
		bcastN    = 6
		echoN     = 4
	)
	for _, modeName := range []string{"default", "single_writer"} {
		modeName := modeName
		t.Run(modeName, func(t *testing.T) {
			baseGoroutines := countClientGoroutines()
			env := newP0mcRootEnv(t)
			clients := make([]*p0mcRootClient, connCount)
			for cid := 0; cid < connCount; cid++ {
				conf := &ClientConfig{
					ID:            int64(300 + cid),
					Name:          fmt.Sprintf("p0mc-root-%s-c%d", modeName, cid),
					Logger:        p0WireDiscardLogger(),
					HeartbeatTime: time.Hour,
				}
				if modeName == "single_writer" {
					conf.WriteEngineMode = WriteEngineSingleWriter
					conf.SendQueue = SendQueueConfig{Size: 128, MaxQueuedBytes: 1 << 20, CloseDrainTimeout: time.Second}
				}
				clients[cid] = p0mcDialRootClient(t, env, cid, conf)
			}
			conns := env.serverConnSnapshot()
			if len(conns) != connCount {
				t.Fatalf("gate-wrapped server conns=%d, want %d", len(conns), connCount)
			}
			slow := conns[1]
			slow.gate.Arm()

			// 一个广播 goroutine 按序发送带序号的广播；三条连接同时并发发送回显请求。
			// 慢连接（cid=1）的服务端写出被 gate 阻塞，其余连接必须正常收齐广播与各自回显。
			type sendResult struct {
				cid int
				err error
			}
			echoDone := make(chan sendResult, connCount)
			for cid := 0; cid < connCount; cid++ {
				cid := cid
				cl := clients[cid]
				go func() {
					for seq := 0; seq < echoN; seq++ {
						req := p0mcEchoReq{Client: cid, Seq: seq, Data: fmt.Sprintf("echo-%d-%d", cid, seq)}
						if err := cl.client.SendData(p0mcReqType, req); err != nil {
							echoDone <- sendResult{cid: cid, err: err}
							return
						}
					}
					echoDone <- sendResult{cid: cid}
				}()
			}
			bcastDone := make(chan []error, 1)
			go func() {
				var errs []error
				for seq := 0; seq < bcastN; seq++ {
					msg := p0mcBroadcastMsg{Seq: seq, Data: fmt.Sprintf("bcast-%d", seq)}
					for _, err := range env.space.SendAll(0, p0mcBroadcastType, msg) {
						if err != nil {
							errs = append(errs, err)
						}
					}
				}
				bcastDone <- errs
			}()

			slow.gate.waitEntered(t)
			select {
			case errs := <-bcastDone:
				if len(errs) != 0 {
					t.Fatalf("space broadcast returned errors: %v", errs)
				}
			case <-time.After(4 * time.Second):
				t.Fatal("space broadcast did not enqueue")
			}
			for i := 0; i < connCount; i++ {
				select {
				case res := <-echoDone:
					if res.err != nil {
						t.Fatalf("cid=%d echo send: %v", res.cid, res.err)
					}
				case <-time.After(4 * time.Second):
					t.Fatal("echo send goroutine did not finish")
				}
			}

			// 慢连接写出被阻塞在服务端 net.Conn gate：其客户端此时不应收到任何广播/回显。
			fastExpect := func(frames []p0mcTypedFrame) bool {
				return len(frames) >= bcastN+echoN
			}
			for cid := 0; cid < connCount; cid++ {
				if cid == 1 {
					continue
				}
				frames := clients[cid].recv.waitFor(t, 4*time.Second, fmt.Sprintf("fast cid=%d receives broadcast+echo while slow blocked", cid), fastExpect)
				if len(frames) != bcastN+echoN {
					t.Fatalf("fast cid=%d got %d frames, want %d", cid, len(frames), bcastN+echoN)
				}
				p0mcDecodeBroadcasts(t, frames, bcastN)
				p0mcDecodeEchoes(t, frames, cid, echoN)
			}
			if frames := clients[1].recv.snapshot(); len(frames) != 0 {
				t.Fatalf("slow cid=1 received %d frames while server write gate armed", len(frames))
			}

			slow.gate.ReleasePhase()
			slowFrames := clients[1].recv.waitFor(t, 4*time.Second, "slow cid=1 receives buffered broadcast+echo", fastExpect)
			if len(slowFrames) != bcastN+echoN {
				t.Fatalf("slow cid=1 got %d frames, want %d", len(slowFrames), bcastN+echoN)
			}
			p0mcDecodeBroadcasts(t, slowFrames, bcastN)
			p0mcDecodeEchoes(t, slowFrames, 1, echoN)

			// 慢连接释放后再次检查快连接未重复/串帧。
			for cid := 0; cid < connCount; cid++ {
				if cid == 1 {
					continue
				}
				frames := clients[cid].recv.snapshot()
				if len(frames) != bcastN+echoN {
					t.Fatalf("fast cid=%d frame count changed to %d", cid, len(frames))
				}
				p0mcDecodeBroadcasts(t, frames, bcastN)
				p0mcDecodeEchoes(t, frames, cid, echoN)
			}
			if err := env.handlerError(); err != nil {
				t.Fatalf("root server binary/echo handler error: %v", err)
			}

			for cid := 0; cid < connCount; cid++ {
				if err := clients[cid].client.Close(); err != nil {
					t.Fatalf("cid=%d Close: %v", cid, err)
				}
				p0WORequireNoConcurrentWrite(t, conns[cid].tracker)
			}
			env.shutdown(t)
			waitFor(t, 3*time.Second, func() bool {
				now := countClientGoroutines()
				return now["watchContext"] <= baseGoroutines["watchContext"] &&
					now["reciveData"] <= baseGoroutines["reciveData"] &&
					now["Heartbeat"] <= baseGoroutines["Heartbeat"]
			}, "connect client goroutines did not exit after shared server test")
		})
	}
}

func p0mcCountRootClientGoroutines() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, len(buf)*2)
	}
	n := 0
	for _, stack := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(stack, "github.com/jiaqinglv/wsx.(*Client).reciveData") ||
			strings.Contains(stack, "github.com/jiaqinglv/wsx.(*Client).writeLoop") {
			n++
		}
	}
	return n
}

func TestP0MultiConnInterleaveServerSideGateOrder(t *testing.T) {
	baseConnect := countClientGoroutines()
	baseRoot := p0mcCountRootClientGoroutines()
	baseNum := runtime.NumGoroutine()

	env := newP0mcRootEnv(t)
	clients := make([]*p0mcRootClient, 2)
	for cid := 0; cid < 2; cid++ {
		conf := &ClientConfig{
			ID:            int64(400 + cid),
			Name:          fmt.Sprintf("p0mc-order-c%d", cid),
			Logger:        p0WireDiscardLogger(),
			HeartbeatTime: time.Hour,
		}
		if cid == 1 {
			conf.WriteEngineMode = WriteEngineSingleWriter
			conf.SendQueue = SendQueueConfig{Size: 128, MaxQueuedBytes: 1 << 20, CloseDrainTimeout: time.Second}
		}
		clients[cid] = p0mcDialRootClient(t, env, cid, conf)
	}
	conns := env.serverConnSnapshot()
	if len(conns) != 2 {
		t.Fatalf("gate-wrapped server conns=%d, want 2", len(conns))
	}
	slowGate := conns[0].gate

	const seqCount = 5
	for seq := 0; seq < seqCount; seq++ {
		slowGate.Arm()
		msg := p0mcBroadcastMsg{Seq: seq, Data: fmt.Sprintf("bcast-%d", seq)}
		if errs := env.space.SendAll(0, p0mcBroadcastType, msg); len(errs) != 0 {
			t.Fatalf("seq=%d SendAll errors: %v", seq, errs)
		}
		slowGate.waitEntered(t)

		// 服务端对慢连接的写停在该消息的 net.Conn.Write 入口；快连接必须先收到该消息。
		fastFrames := clients[1].recv.waitFor(t, 3*time.Second, fmt.Sprintf("fast client receives seq=%d while slow gate blocked", seq), func(frames []p0mcTypedFrame) bool {
			return len(frames) >= seq+1
		})
		if len(fastFrames) != seq+1 {
			t.Fatalf("seq=%d fast frames=%d, want %d", seq, len(fastFrames), seq+1)
		}
		p0mcDecodeBroadcasts(t, fastFrames, seq+1)

		slowFrames := clients[0].recv.snapshot()
		if len(slowFrames) != seq {
			t.Fatalf("seq=%d slow frames=%d before gate release, want %d", seq, len(slowFrames), seq)
		}
		p0mcDecodeBroadcasts(t, slowFrames, seq)

		slowGate.ReleasePhase()
		slowFrames = clients[0].recv.waitFor(t, 3*time.Second, fmt.Sprintf("slow client receives seq=%d after release", seq), func(frames []p0mcTypedFrame) bool {
			return len(frames) >= seq+1
		})
		if len(slowFrames) != seq+1 {
			t.Fatalf("seq=%d slow frames=%d after release, want %d", seq, len(slowFrames), seq+1)
		}
		p0mcDecodeBroadcasts(t, slowFrames, seq+1)
	}

	if err := env.handlerError(); err != nil {
		t.Fatalf("root server handler error: %v", err)
	}

	// 有界关闭：客户端 CloseContext 在预算内完成，随后 Stop 在预算内收敛。
	for cid := 0; cid < 2; cid++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		start := time.Now()
		err := clients[cid].client.CloseContext(ctx)
		elapsed := time.Since(start)
		cancel()
		if err != nil {
			t.Fatalf("cid=%d CloseContext: %v", cid, err)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("cid=%d CloseContext exceeded bound: %v", cid, elapsed)
		}
	}
	waitFor(t, 3*time.Second, func() bool {
		now := countClientGoroutines()
		return now["watchContext"] <= baseConnect["watchContext"] &&
			now["reciveData"] <= baseConnect["reciveData"] &&
			now["Heartbeat"] <= baseConnect["Heartbeat"]
	}, "connect client goroutines did not exit")

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
	stopStart := time.Now()
	stopErr := env.srv.Stop(stopCtx)
	stopElapsed := time.Since(stopStart)
	stopCancel()
	if stopErr != nil {
		t.Fatalf("root server Stop: %v", stopErr)
	}
	if stopElapsed > 3*time.Second {
		t.Fatalf("root server Stop exceeded bound: %v", stopElapsed)
	}
	if got := env.srv.Stats().Clients; got != 0 {
		t.Fatalf("root server remaining clients=%d, want 0", got)
	}
	for _, sc := range conns {
		p0WORequireNoConcurrentWrite(t, sc.tracker)
	}
	env.shutdown(t)
	waitFor(t, 3*time.Second, func() bool {
		return p0mcCountRootClientGoroutines() <= baseRoot
	}, "root server client goroutines did not exit")
	waitFor(t, 3*time.Second, func() bool {
		return runtime.NumGoroutine() <= baseNum+8
	}, "overall goroutines did not converge after bounded close")
}
