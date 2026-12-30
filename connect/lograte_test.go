package connect

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/internal/clock"
)

func TestLogRateNowNano(t *testing.T) {
	if got := logRateNowNano(nil); got <= 0 {
		t.Fatalf("logRateNowNano(nil) = %d, want > 0", got)
	}
	fake := clock.NewFake(time.Unix(1234, 567))
	if got, want := logRateNowNano(fake), fake.Now().UnixNano(); got != want {
		t.Fatalf("logRateNowNano(fake) = %d, want %d", got, want)
	}
	epoch := clock.NewFake(time.Unix(0, 0))
	if got := logRateNowNano(epoch); got != 1 {
		t.Fatalf("logRateNowNano(epoch) = %d, want 1", got)
	}
}

func TestLogRateAllowWindowClockBoundaryAndRollback(t *testing.T) {
	const window = time.Second

	// nil last 与 nil clock 分支：nil last 失败开放；nil clock 回退真实时钟。
	if !logRateAllowWindow(nil, nil, window) {
		t.Fatal("nil last should fail open")
	}
	var realLast atomic.Int64
	if !logRateAllowWindow(&realLast, nil, time.Hour) {
		t.Fatal("first event with real clock should be allowed")
	}
	if logRateAllowWindow(&realLast, nil, time.Hour) {
		t.Fatal("second event inside real-clock window should be suppressed")
	}

	fake := clock.NewFake(time.Unix(1700000000, 0))
	var last atomic.Int64
	if !logRateAllowWindow(&last, fake, window) {
		t.Fatal("first event should be allowed")
	}
	if got, want := last.Load(), fake.Now().UnixNano(); got != want {
		t.Fatalf("last = %d, want %d", got, want)
	}
	fake.Advance(999 * time.Millisecond)
	if logRateAllowWindow(&last, fake, window) {
		t.Fatal("event inside window should be suppressed")
	}
	fake.Advance(time.Millisecond)
	if !logRateAllowWindow(&last, fake, window) {
		t.Fatal("event at exact window boundary should be allowed")
	}

	// 时钟回拨重新开放并刷新记录；随后窗口内仍抑制。
	rollback := time.Unix(1700000000, int64(500*time.Millisecond))
	if !logRateAllowWindow(&last, clock.NewFake(rollback), window) {
		t.Fatal("clock rollback should reopen window")
	}
	if got := last.Load(); got != rollback.UnixNano() {
		t.Fatalf("last after rollback = %d, want %d", got, rollback.UnixNano())
	}
	if logRateAllowWindow(&last, clock.NewFake(rollback.Add(500*time.Millisecond)), window) {
		t.Fatal("event inside window after rollback should be suppressed")
	}

	// Unix epoch 0 归一化为哨兵安全值 1。
	var epochLast atomic.Int64
	if !logRateAllowWindow(&epochLast, clock.NewFake(time.Unix(0, 0)), window) {
		t.Fatal("epoch first event should be allowed")
	}
	if got := epochLast.Load(); got != 1 {
		t.Fatalf("epoch last = %d, want 1", got)
	}
}

func TestLogRateAllowWindowSaturationAndConcurrentCAS(t *testing.T) {
	const window = time.Second
	maxVal := int64(^uint64(0) >> 1)
	minVal := -maxVal - 1
	var saturated atomic.Int64
	saturated.Store(minVal)
	if !logRateAllowWindow(&saturated, clock.NewFake(time.Unix(0, maxVal)), window) {
		t.Fatal("int64 range difference should open window without overflow")
	}
	if got := saturated.Load(); got != maxVal {
		t.Fatalf("saturated last = %d, want %d", got, maxVal)
	}
	if logRateAllowWindow(&saturated, clock.NewFake(time.Unix(0, maxVal)), window) {
		t.Fatal("same saturated timestamp should stay suppressed")
	}
	if !logRateAllowWindow(&saturated, clock.NewFake(time.Unix(0, minVal)), window) {
		t.Fatal("rollback from saturated timestamp should open")
	}

	const workers = 64
	var last atomic.Int64
	fake := clock.NewFake(time.Unix(4000, 0))
	var allowed atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if logRateAllowWindow(&last, fake, window) {
				allowed.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := allowed.Load(); got != 1 {
		t.Fatalf("concurrent allowed = %d, want 1", got)
	}
}

func TestLogRateCountHitThresholds(t *testing.T) {
	for _, every := range []uint64{64, 100} {
		for count := uint64(1); count <= every*2+1; count++ {
			want := count == 1 || count%every == 0
			if got := logRateCountHit(count, every); got != want {
				t.Fatalf("logRateCountHit(%d, %d) = %v, want %v", count, every, got, want)
			}
		}
	}
}

func TestLogRateCountReconnectThresholdsAndCriticalErrorPreserved(t *testing.T) {
	var buf bytes.Buffer
	rc := newNotifyTestClient(ReconnectConfig{Logger: slog.New(slog.NewTextHandler(&buf, nil))})

	rc.notifyMu.Lock()
	for i := 1; i <= 200; i++ {
		got := rc.recordNotifyDropLocked()
		want := uint64(0)
		if i == 1 || i%100 == 0 {
			want = uint64(i)
		}
		if got != want {
			rc.notifyMu.Unlock()
			t.Fatalf("drop[%d] = %d, want %d", i, got, want)
		}
	}
	for i := 1; i <= 200; i++ {
		got := rc.recordTerminalBackpressureLocked()
		want := uint64(0)
		if i == 1 || i%100 == 0 {
			want = uint64(i)
		}
		if got != want {
			rc.notifyMu.Unlock()
			t.Fatalf("backpressure[%d] = %d, want %d", i, got, want)
		}
	}
	rc.notifyMu.Unlock()

	// 限频日志存在时，关键错误日志仍完整输出且保留原始错误文本。
	rc.reportError(ws.WRITE_MESSAGE_ERROR, errors.New("critical reconnect error"))
	out := buf.String()
	if !strings.Contains(out, "reconnect event error") || !strings.Contains(out, "critical reconnect error") {
		t.Fatalf("critical error log missing: %s", out)
	}
	var emitBuf bytes.Buffer
	notifyLogEvent{dropped: 1, backpressure: 1}.emit(slog.New(slog.NewTextHandler(&emitBuf, nil)))
	emitOut := emitBuf.String()
	if !strings.Contains(emitOut, "reconnect notify queue dropped callback") || !strings.Contains(emitOut, "reconnect terminal notify backpressure") {
		t.Fatalf("notify log emit missing messages: %s", emitOut)
	}
	rc.stopNotifier()
}

func TestLogRateThrottlePreservesCriticalLifecycleLogs(t *testing.T) {
	h := &countLogHandler{}
	logger := slog.New(h)
	rc := newNotifyTestClient(ReconnectConfig{Logger: logger})
	for i := 0; i < maxNotifyQueue+101; i++ {
		rc.enqueueNotify(func() {}, true, false)
	}
	rc.reportError(ws.WRITE_MESSAGE_ERROR, errors.New("critical error"))
	rc.failReconnect(1, errors.New("exhausted"))

	c := &ClientConnect{
		status:    ws.CONNECTED,
		rwMutex:   new(sync.RWMutex),
		sendMutex: new(sync.Mutex),
		closed:    make(chan struct{}),
		Logger:    logger,
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return h.countMessage("reconnect event error") == 1 &&
			h.countMessage("reconnect failed") == 1 &&
			h.countMessage("connection closed") == 1 &&
			asyncLogDrained(c)
	}, "critical error/close/reconnect logs were dropped")
}
