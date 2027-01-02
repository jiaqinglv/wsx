package serverstate

import (
	"math"
	"sync"
	"sync/atomic"
	"testing"
)

func TestMetricsZeroValueAndSnapshot(t *testing.T) {
	var m Metrics
	if got := m.GlobalQueuedBytes(); got != 0 {
		t.Fatalf("zero GlobalQueuedBytes = %d, want 0", got)
	}
	snap := m.Snapshot()
	want := MetricsSnapshot{}
	if snap != want {
		t.Fatalf("zero Metrics snapshot = %+v, want %+v", snap, want)
	}
	for i := Stage(0); i < StageCount; i++ {
		if snap.StopStageNanos[i] != 0 {
			t.Fatalf("zero StopStageNanos[%d] = %d, want 0", i, snap.StopStageNanos[i])
		}
	}
}

func TestMetricsGlobalBudget(t *testing.T) {
	var m Metrics

	if charged, reserved := m.ReserveGlobalQueuedBytes(0, 100); charged || !reserved {
		t.Fatalf("size=0 reserve = %v/%v, want false/true", charged, reserved)
	}
	if charged, reserved := m.ReserveGlobalQueuedBytes(-1, 100); charged || !reserved {
		t.Fatalf("size<0 reserve = %v/%v, want false/true", charged, reserved)
	}
	if charged, reserved := m.ReserveGlobalQueuedBytes(10, 0); charged || !reserved {
		t.Fatalf("limit=0 reserve = %v/%v, want false/true", charged, reserved)
	}
	if charged, reserved := m.ReserveGlobalQueuedBytes(10, -5); charged || !reserved {
		t.Fatalf("limit<0 reserve = %v/%v, want false/true", charged, reserved)
	}
	if got := m.Snapshot(); got.GlobalQueuedBytes != 0 || got.BudgetAnomalies != 0 {
		t.Fatalf("disabled reserve changed state: %+v", got)
	}

	if charged, reserved := m.ReserveGlobalQueuedBytes(11, 10); charged || reserved {
		t.Fatalf("size>limit reserve = %v/%v, want false/false", charged, reserved)
	}
	if got := m.Snapshot(); got.GlobalQueuedBytes != 0 || got.BudgetAnomalies != 0 {
		t.Fatalf("size>limit reserve changed state: %+v", got)
	}
	if charged, reserved := m.ReserveGlobalQueuedBytes(4, 10); !charged || !reserved {
		t.Fatalf("reserve(4,10) = %v/%v, want true/true", charged, reserved)
	}
	if got := m.GlobalQueuedBytes(); got != 4 {
		t.Fatalf("queued after reserve(4,10) = %d, want 4", got)
	}
	if charged, reserved := m.ReserveGlobalQueuedBytes(7, 10); charged || reserved {
		t.Fatalf("over-limit reserve(7,10) = %v/%v, want false/false", charged, reserved)
	}
	if charged, reserved := m.ReserveGlobalQueuedBytes(6, 10); !charged || !reserved {
		t.Fatalf("exact-limit reserve(6,10) = %v/%v, want true/true", charged, reserved)
	}
	if got := m.GlobalQueuedBytes(); got != 10 {
		t.Fatalf("queued at limit = %d, want 10", got)
	}
	if charged, reserved := m.ReserveGlobalQueuedBytes(1, 10); charged || reserved {
		t.Fatalf("reserve at full limit = %v/%v, want false/false", charged, reserved)
	}
	// 溢出边界：size 本身超限及 cur > limit-size 均拒绝且不改变计数。
	if charged, reserved := m.ReserveGlobalQueuedBytes(math.MaxInt64, math.MaxInt64); charged || reserved {
		t.Fatalf("overflow reserve = %v/%v, want false/false", charged, reserved)
	}
	if got := m.GlobalQueuedBytes(); got != 10 {
		t.Fatalf("rejected reserves changed queued = %d, want 10", got)
	}

	// 归还：非正值忽略且不计异常；不足时计异常且不改变计数。
	if m.ReleaseGlobalChargedBytes(0) || m.ReleaseGlobalChargedBytes(-3) {
		t.Fatal("non-positive release should return false")
	}
	if snap := m.Snapshot(); snap.BudgetAnomalies != 0 {
		t.Fatalf("non-positive release anomaly = %d, want 0", snap.BudgetAnomalies)
	}
	if !m.ReleaseGlobalChargedBytes(4) {
		t.Fatal("release(4) should succeed")
	}
	if got := m.GlobalQueuedBytes(); got != 6 {
		t.Fatalf("queued after release(4) = %d, want 6", got)
	}
	if m.ReleaseGlobalChargedBytes(7) {
		t.Fatal("underflow release(7) should fail")
	}
	if snap := m.Snapshot(); snap.GlobalQueuedBytes != 6 || snap.BudgetAnomalies != 1 {
		t.Fatalf("after underflow release = %+v, want queued=6 anomalies=1", snap)
	}
	if !m.ReleaseGlobalChargedBytes(6) {
		t.Fatal("release(6) should succeed")
	}
	if m.ReleaseGlobalChargedBytes(1) {
		t.Fatal("duplicate release should fail")
	}
	// 异常计数与强关结算计数单调递增。
	m.RecordBudgetAnomaly()
	m.RecordForceSettledEntry()
	m.RecordForceSettledEntry()
	snap := m.Snapshot()
	if snap.GlobalQueuedBytes != 0 || snap.BudgetAnomalies != 3 || snap.ForceSettledEntries != 2 {
		t.Fatalf("final global snapshot = %+v, want queued=0 anomalies=3 forceSettled=2", snap)
	}
}

func TestMetricsSharedFrames(t *testing.T) {
	var m Metrics

	if m.ReserveSharedFrame(0) || m.ReserveSharedFrame(-1) {
		t.Fatal("non-positive shared reserve should return false")
	}
	if snap := m.Snapshot(); snap.SharedFramesActive != 0 || snap.SharedFrameBytes != 0 ||
		snap.FrameBudgetReserves != 0 || snap.FrameBudgetReleases != 0 {
		t.Fatalf("invalid shared reserve changed state: %+v", snap)
	}

	if !m.ReserveSharedFrame(100) {
		t.Fatal("reserve shared frame 100 should succeed")
	}
	snap := m.Snapshot()
	if snap.SharedFramesActive != 1 || snap.SharedFrameBytes != 100 ||
		snap.FrameBudgetReserves != 1 || snap.FrameBudgetReleases != 0 {
		t.Fatalf("after shared reserve = %+v", snap)
	}
	if m.ReleaseSharedFrame(0) || m.ReleaseSharedFrame(-1) {
		t.Fatal("non-positive shared release should return false")
	}
	if snap := m.Snapshot(); snap.BudgetAnomalies != 0 {
		t.Fatalf("non-positive shared release anomaly = %d, want 0", snap.BudgetAnomalies)
	}
	if !m.ReleaseSharedFrame(100) {
		t.Fatal("release shared frame 100 should succeed")
	}
	snap = m.Snapshot()
	if snap.SharedFramesActive != 0 || snap.SharedFrameBytes != 0 ||
		snap.FrameBudgetReserves != 1 || snap.FrameBudgetReleases != 1 {
		t.Fatalf("after shared release = %+v", snap)
	}

	// 活跃数下溢：计异常且不改变计数/释放计数。
	if m.ReleaseSharedFrame(100) {
		t.Fatal("release with no active frame should fail")
	}
	snap = m.Snapshot()
	if snap.SharedFramesActive != 0 || snap.SharedFrameBytes != 0 ||
		snap.FrameBudgetReleases != 1 || snap.BudgetAnomalies != 1 {
		t.Fatalf("after active underflow = %+v", snap)
	}

	// 字节数下溢：扣减活跃帧后回滚，字节与释放计数保持不变。
	if !m.ReserveSharedFrame(5) {
		t.Fatal("reserve shared frame 5 should succeed")
	}
	if m.ReleaseSharedFrame(10) {
		t.Fatal("release larger than reserved bytes should fail")
	}
	snap = m.Snapshot()
	if snap.SharedFramesActive != 1 || snap.SharedFrameBytes != 5 ||
		snap.FrameBudgetReserves != 2 || snap.FrameBudgetReleases != 1 ||
		snap.BudgetAnomalies != 2 {
		t.Fatalf("after bytes underflow = %+v", snap)
	}
	if !m.ReleaseSharedFrame(5) {
		t.Fatal("release remaining shared frame should succeed")
	}
	snap = m.Snapshot()
	if snap.SharedFramesActive != 0 || snap.SharedFrameBytes != 0 ||
		snap.FrameBudgetReserves != 2 || snap.FrameBudgetReleases != 2 {
		t.Fatalf("shared frame balance mismatch: %+v", snap)
	}
}

func TestMetricsStopStatsAndSnapshotCopy(t *testing.T) {
	var m Metrics
	for i := 0; i < 3; i++ {
		m.RecordStopAttempt()
	}
	m.SetStopCloseNanos(123)
	if snap := m.Snapshot(); snap.StopCloseNanos != 123 || snap.StopAttempts != 3 {
		t.Fatalf("stop close/attempts = %+v", snap)
	}
	m.SetStopCloseNanos(-9)
	if snap := m.Snapshot(); snap.StopCloseNanos != 0 {
		t.Fatalf("negative close nanos = %d, want 0", snap.StopCloseNanos)
	}
	m.SetStopTotalNanos(456)
	m.SetStopTotalNanos(-1)
	if snap := m.Snapshot(); snap.StopTotalNanos != 0 {
		t.Fatalf("negative total nanos = %d, want 0", snap.StopTotalNanos)
	}
	m.SetStopTotalNanos(789)
	m.SetStopRemainingClients(4)
	if snap := m.Snapshot(); snap.StopRemaining != 4 {
		t.Fatalf("stop remaining = %d, want 4", snap.StopRemaining)
	}
	m.SetStopRemainingClients(-2)
	if snap := m.Snapshot(); snap.StopRemaining != 0 {
		t.Fatalf("negative stop remaining = %d, want 0", snap.StopRemaining)
	}
	m.SetStopRemainingClients(7)

	for s := Stage(0); s < StageCount; s++ {
		m.SetStopStageNanos(s, int64(s+1)*100)
	}
	// 非法阶段忽略；负耗时按 0 处理。
	m.SetStopStageNanos(StageCount, 999)
	m.SetStopStageNanos(Stage(255), 999)
	m.SetStopStageNanos(StageHeartbeat, -5)

	snap := m.Snapshot()
	if snap.StopTotalNanos != 789 || snap.StopRemaining != 7 {
		t.Fatalf("stop totals = %+v", snap)
	}
	for s := Stage(0); s < StageCount; s++ {
		want := int64(s+1) * 100
		if s == StageHeartbeat {
			want = 0
		}
		if got := snap.StopStageNanos[s]; got != want {
			t.Fatalf("StopStageNanos[%d] = %d, want %d", s, got, want)
		}
	}

	// 快照是值拷贝：后续变更不影响已取得快照。
	old := m.Snapshot()
	m.SetStopStageNanos(StagePrecheck, 42)
	m.SetStopTotalNanos(1000)
	m.SetStopRemainingClients(9)
	if old.StopStageNanos[StagePrecheck] != 100 ||
		old.StopTotalNanos != 789 || old.StopRemaining != 7 {
		t.Fatalf("old snapshot mutated: %+v", old)
	}
}

func TestMetricsConcurrentBudgetSharedAndMonotonic(t *testing.T) {
	var m Metrics
	const (
		workers = 8
		iters   = 200
	)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				if charged, reserved := m.ReserveGlobalQueuedBytes(8, 1<<30); !charged || !reserved {
					t.Errorf("concurrent reserve failed: %v/%v", charged, reserved)
					return
				}
				if !m.ReleaseGlobalChargedBytes(8) {
					t.Error("concurrent global release failed")
					return
				}
				if !m.ReserveSharedFrame(16) {
					t.Error("concurrent shared reserve failed")
					return
				}
				if !m.ReleaseSharedFrame(16) {
					t.Error("concurrent shared release failed")
					return
				}
				m.RecordStopAttempt()
				m.RecordForceSettledEntry()
			}
		}()
	}

	done := make(chan struct{})
	var readerWG sync.WaitGroup
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		var prevAttempts, prevForce uint64
		for {
			select {
			case <-done:
				return
			default:
			}
			snap := m.Snapshot()
			if snap.GlobalQueuedBytes < 0 || snap.SharedFramesActive < 0 || snap.SharedFrameBytes < 0 {
				t.Errorf("negative snapshot counter: %+v", snap)
				return
			}
			if snap.StopAttempts < prevAttempts || snap.ForceSettledEntries < prevForce {
				t.Errorf("monotonic counter regressed: %+v prev=%d/%d", snap, prevAttempts, prevForce)
				return
			}
			prevAttempts = snap.StopAttempts
			prevForce = snap.ForceSettledEntries
		}
	}()

	wg.Wait()
	close(done)
	readerWG.Wait()

	snap := m.Snapshot()
	wantCount := uint64(workers * iters)
	if snap.GlobalQueuedBytes != 0 || snap.BudgetAnomalies != 0 ||
		snap.SharedFramesActive != 0 || snap.SharedFrameBytes != 0 {
		t.Fatalf("concurrent balance not zero: %+v", snap)
	}
	if snap.FrameBudgetReserves != wantCount || snap.FrameBudgetReleases != wantCount {
		t.Fatalf("shared reserve/release = %d/%d, want %d", snap.FrameBudgetReserves, snap.FrameBudgetReleases, wantCount)
	}
	if snap.StopAttempts != wantCount || snap.ForceSettledEntries != wantCount {
		t.Fatalf("stop attempts/force settled = %d/%d, want %d", snap.StopAttempts, snap.ForceSettledEntries, wantCount)
	}
}

func TestMetricsGlobalBudgetExactMaxLimitAndConcurrentBound(t *testing.T) {
	var m Metrics
	if charged, reserved := m.ReserveGlobalQueuedBytes(math.MaxInt64, math.MaxInt64); !charged || !reserved {
		t.Fatalf("reserve exact MaxInt64 limit = %v/%v, want true/true", charged, reserved)
	}
	if got := m.GlobalQueuedBytes(); got != math.MaxInt64 {
		t.Fatalf("queued after exact MaxInt64 reserve = %d", got)
	}
	if charged, reserved := m.ReserveGlobalQueuedBytes(1, math.MaxInt64); charged || reserved {
		t.Fatalf("reserve over MaxInt64 limit = %v/%v, want false/false", charged, reserved)
	}
	if !m.ReleaseGlobalChargedBytes(math.MaxInt64) {
		t.Fatal("release MaxInt64 should succeed")
	}
	if snap := m.Snapshot(); snap.GlobalQueuedBytes != 0 || snap.BudgetAnomalies != 0 {
		t.Fatalf("after MaxInt64 roundtrip = %+v", snap)
	}

	// 并发预留同一上限：成功量之和不超过 limit，拒绝不改变计数/异常。
	var bounded Metrics
	const (
		limit      = int64(64)
		size       = int64(8)
		goroutines = 32
	)
	var wg sync.WaitGroup
	var successes atomic.Int64
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			charged, reserved := bounded.ReserveGlobalQueuedBytes(size, limit)
			if charged != reserved {
				t.Errorf("reserve result mismatch: %v/%v", charged, reserved)
				return
			}
			if charged {
				successes.Add(1)
			}
		}()
	}
	wg.Wait()
	successCount := successes.Load()
	if successCount == 0 || successCount > limit/size {
		t.Fatalf("concurrent successes = %d, want 1..%d", successCount, limit/size)
	}
	snap := bounded.Snapshot()
	if snap.GlobalQueuedBytes != successCount*size || snap.GlobalQueuedBytes > limit ||
		snap.BudgetAnomalies != 0 {
		t.Fatalf("bounded reserve snapshot = %+v successes=%d", snap, successCount)
	}
	if !bounded.ReleaseGlobalChargedBytes(successCount * size) {
		t.Fatal("release bounded total should succeed")
	}
	if snap := bounded.Snapshot(); snap.GlobalQueuedBytes != 0 || snap.BudgetAnomalies != 0 {
		t.Fatalf("bounded final snapshot = %+v", snap)
	}
}

func TestMetricsGlobalBudgetShardedFastPathReclaimAndLimitChange(t *testing.T) {
	// 覆盖 16 分片批量下发后的快路径（各分片已有 credit）。
	var fast Metrics
	const limit = int64(1 << 30)
	for i := 0; i < budgetShardCount*2; i++ {
		if charged, reserved := fast.ReserveGlobalQueuedBytes(1024, limit); !charged || !reserved {
			t.Fatalf("fast reserve[%d] = %v/%v", i, charged, reserved)
		}
	}
	if got := fast.GlobalQueuedBytes(); got != budgetShardCount*2*1024 {
		t.Fatalf("fast queued = %d", got)
	}
	if !fast.ReleaseGlobalChargedBytes(budgetShardCount * 1024) {
		t.Fatal("multi-shard release should succeed")
	}
	if got := fast.GlobalQueuedBytes(); got != budgetShardCount*1024 {
		t.Fatalf("queued after partial release = %d", got)
	}

	// 小额预算下回收闲置 credit 后成功预留（不因批次闲置误拒）。
	var reclaim Metrics
	if charged, reserved := reclaim.ReserveGlobalQueuedBytes(4, 10); !charged || !reserved {
		t.Fatalf("reserve(4,10) = %v/%v", charged, reserved)
	}
	if charged, reserved := reclaim.ReserveGlobalQueuedBytes(6, 10); !charged || !reserved {
		t.Fatalf("reclaim reserve(6,10) = %v/%v", charged, reserved)
	}
	if got := reclaim.GlobalQueuedBytes(); got != 10 {
		t.Fatalf("reclaim queued = %d, want 10", got)
	}
	if charged, reserved := reclaim.ReserveGlobalQueuedBytes(1, 10); charged || reserved {
		t.Fatalf("full reclaim reserve = %v/%v", charged, reserved)
	}
	if !reclaim.ReleaseGlobalChargedBytes(10) || reclaim.GlobalQueuedBytes() != 0 {
		t.Fatal("reclaim release failed")
	}

	// 大批次按 size 分配（size > budgetBatchBytes）。
	var large Metrics
	if charged, reserved := large.ReserveGlobalQueuedBytes(budgetBatchBytes+1, 2*budgetBatchBytes); !charged || !reserved {
		t.Fatalf("large reserve = %v/%v", charged, reserved)
	}
	if !large.ReleaseGlobalChargedBytes(budgetBatchBytes + 1) {
		t.Fatal("large release failed")
	}

	// 上限调低后不误放行超限预留，归还补齐后才允许新预留。
	var lowered Metrics
	if charged, reserved := lowered.ReserveGlobalQueuedBytes(100, 100); !charged || !reserved {
		t.Fatalf("initial reserve = %v/%v", charged, reserved)
	}
	if charged, reserved := lowered.ReserveGlobalQueuedBytes(1, 20); charged || reserved {
		t.Fatalf("lowered limit reserve = %v/%v, want false/false", charged, reserved)
	}
	if !lowered.ReleaseGlobalChargedBytes(80) {
		t.Fatal("release excess should succeed")
	}
	if charged, reserved := lowered.ReserveGlobalQueuedBytes(1, 20); charged || reserved {
		t.Fatalf("still over lowered limit = %v/%v, want false/false", charged, reserved)
	}
	if !lowered.ReleaseGlobalChargedBytes(10) {
		t.Fatal("release to lower limit should succeed")
	}
	if charged, reserved := lowered.ReserveGlobalQueuedBytes(10, 20); !charged || !reserved {
		t.Fatalf("reserve within lowered limit = %v/%v", charged, reserved)
	}
	if got := lowered.GlobalQueuedBytes(); got != 20 {
		t.Fatalf("lowered queued = %d, want 20", got)
	}
}
