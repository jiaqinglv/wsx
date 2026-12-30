package broadcaststate

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestConfigNormalization(t *testing.T) {
	def := DefaultConfig()
	if def.Workers != 4 || def.QueueSize != 1024 || def.QueueBytes != 64*1024*1024 ||
		def.MaxSpaces != 64 || def.MaxErrorSamples != 64 || def.AuthWorkers != 4 ||
		def.AuthTimeout != 2*time.Second {
		t.Fatalf("DefaultConfig = %+v", def)
	}
	if got := NormalizeConfig(Config{}); got != def {
		t.Fatalf("NormalizeConfig(zero) = %+v, want %+v", got, def)
	}
	custom := NormalizeConfig(Config{
		Workers:         3,
		QueueSize:       7,
		QueueBytes:      99,
		MaxSpaces:       5,
		MaxErrorSamples: 2,
		AuthWorkers:     6,
		AuthTimeout:     1500 * time.Millisecond,
	})
	if custom.Workers != 3 || custom.QueueSize != 7 || custom.QueueBytes != 99 ||
		custom.MaxSpaces != 5 || custom.MaxErrorSamples != 2 || custom.AuthWorkers != 6 ||
		custom.AuthTimeout != 1500*time.Millisecond {
		t.Fatalf("NormalizeConfig(custom) = %+v", custom)
	}
	clamped := NormalizeConfig(Config{
		Workers:         int(^uint(0) >> 1),
		QueueSize:       int(^uint(0) >> 1),
		QueueBytes:      int64(^uint64(0) >> 1),
		MaxSpaces:       int(^uint(0) >> 1),
		MaxErrorSamples: int(^uint(0) >> 1),
		AuthWorkers:     int(^uint(0) >> 1),
		AuthTimeout:     365 * 24 * time.Hour,
	})
	if clamped.Workers != 64 || clamped.QueueSize != 65536 || clamped.QueueBytes != 1024*1024*1024 ||
		clamped.MaxSpaces != 1024 || clamped.MaxErrorSamples != 1024 || clamped.AuthWorkers != 64 ||
		clamped.AuthTimeout != 60*time.Second {
		t.Fatalf("NormalizeConfig(clamped) = %+v", clamped)
	}
}

func TestHubNilAndZeroValue(t *testing.T) {
	var nilHub *Hub[string]
	if task, err := nilHub.Submit("s", 1); task != nil || !errors.Is(err, ErrNilHub) {
		t.Fatalf("nil Submit = %v/%v", task, err)
	}
	if task, ok := nilHub.Next("s"); task != nil || ok {
		t.Fatalf("nil Next = %v/%v", task, ok)
	}
	if nilHub.Cancel(nil) || nilHub.Complete(nil) {
		t.Fatal("nil Cancel/Complete should be false")
	}
	nilHub.RecordOutcome(nil, OutcomeFailed, 1, nil)
	nilHub.SetRecipients(nil, 1)
	nilHub.SetContextErr(nil, errors.New("x"))
	nilHub.SetFatalErr(nil, errors.New("x"))
	nilHub.SetPending(nil, 1, 1)
	nilHub.AddPendingAuth(nil)
	if nilHub.BatchDone(nil) || nilHub.AuthDone(nil) {
		t.Fatal("nil BatchDone/AuthDone should be false")
	}
	nilHub.DeleteSpace("s")
	nilHub.Close()
	if got := nilHub.Drain(); got != nil {
		t.Fatalf("nil Drain = %v", got)
	}
	if got := nilHub.Stats(); got != (Stats{}) {
		t.Fatalf("nil Stats = %+v", got)
	}
	if got := nilHub.Config(); got != DefaultConfig() {
		t.Fatalf("nil Config = %+v", got)
	}
	if err := nilHub.Reset(); !errors.Is(err, ErrNilHub) {
		t.Fatalf("nil Reset = %v", err)
	}
	if nilHub.TryAcquireAuthSlot() {
		t.Fatal("nil TryAcquireAuthSlot should be false")
	}
	nilHub.ReleaseAuthSlot()
	nilHub.AddAuthResidual()
	nilHub.ReleaseAuthResidual()
	nilHub.RecordAuthTimeout()
	nilHub.RecordAuthRejected()

	var zero Hub[string]
	if got := zero.Config(); got != DefaultConfig() {
		t.Fatalf("zero Config = %+v", got)
	}
	if got := zero.Stats(); got != (Stats{}) {
		t.Fatalf("zero Stats = %+v", got)
	}
	task, err := zero.Submit("zero", -5)
	if err != nil {
		t.Fatalf("zero Submit err = %v", err)
	}
	if task.Seq() != 1 || task.Space() != "zero" || task.PayloadBytes() != 0 || task.Started() || task.Finished() {
		t.Fatalf("zero task metadata = seq:%d space:%q bytes:%d started:%v finished:%v",
			task.Seq(), task.Space(), task.PayloadBytes(), task.Started(), task.Finished())
	}
	if task.Done() == nil || task.AbortCh() == nil {
		t.Fatal("submitted task channels should be non-nil")
	}
	got, ok := zero.Next("zero")
	if !ok || got != task || !task.Started() {
		t.Fatalf("zero Next = %v/%v started=%v", got, ok, task.Started())
	}
	if !zero.Complete(task) || !task.Finished() {
		t.Fatal("zero Complete failed")
	}
	if err := zero.Reset(); err != nil {
		t.Fatalf("zero Reset = %v", err)
	}
}

func TestSubmitLimitsAndErrors(t *testing.T) {
	h := NewHub[string](Config{
		Workers:         1,
		QueueSize:       1,
		QueueBytes:      10,
		MaxSpaces:       1,
		MaxErrorSamples: 1,
		AuthWorkers:     1,
	})
	t1, err := h.Submit("a", 5)
	if err != nil {
		t.Fatalf("Submit a = %v", err)
	}
	if _, err := h.Submit("b", 1); !errors.Is(err, ErrSpaceLimit) {
		t.Fatalf("space limit err = %v", err)
	}
	if _, err := h.Submit("a", 1); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("queue full err = %v", err)
	}
	if !h.Complete(t1) {
		t.Fatal("Complete t1 failed")
	}

	hb := NewHub[string](Config{QueueSize: 10, QueueBytes: 10, MaxSpaces: 4, MaxErrorSamples: 2})
	b1, err := hb.Submit("s", 8)
	if err != nil {
		t.Fatalf("Submit b1 = %v", err)
	}
	if _, err := hb.Submit("s", 3); !errors.Is(err, ErrQueuedBytesExceeded) {
		t.Fatalf("bytes active limit err = %v", err)
	}
	if _, err := hb.Submit("s", 11); !errors.Is(err, ErrQueuedBytesExceeded) {
		t.Fatalf("bytes payload limit err = %v", err)
	}
	if !hb.Complete(b1) {
		t.Fatal("Complete b1 failed")
	}
	b2, err := hb.Submit("s", 10)
	if err != nil {
		t.Fatalf("Submit exact bytes = %v", err)
	}
	if !hb.Complete(b2) {
		t.Fatal("Complete b2 failed")
	}

	h.Close()
	if _, err := h.Submit("a", 1); !errors.Is(err, ErrHubStopped) {
		t.Fatalf("stopped Submit err = %v", err)
	}
	st := h.Stats()
	if st.Enqueued != 1 || st.Rejected != 3 || st.QueueFull != 1 || st.Completed != 1 {
		t.Fatalf("limit stats = %+v", st)
	}
	if got := h.Config(); got.MaxSpaces != 1 || got.MaxErrorSamples != 1 || got.AuthWorkers != 1 {
		t.Fatalf("Config = %+v", got)
	}
}

func TestNextFIFOAndCoordinator(t *testing.T) {
	h := NewHub[string](Config{QueueSize: 8, MaxSpaces: 4})
	t1, err := h.Submit("a", 1)
	if err != nil {
		t.Fatal(err)
	}
	t2, err := h.Submit("a", 2)
	if err != nil {
		t.Fatal(err)
	}
	t3, err := h.Submit("b", 3)
	if err != nil {
		t.Fatal(err)
	}
	if task, ok := h.Next("missing"); ok || task != nil {
		t.Fatalf("Next missing = %v/%v", task, ok)
	}
	got, ok := h.Next("a")
	if !ok || got != t1 {
		t.Fatalf("Next a = %v/%v, want t1", got, ok)
	}
	if task, ok := h.Next("a"); ok || task != nil {
		t.Fatalf("Next active a = %v/%v", task, ok)
	}
	gotB, ok := h.Next("b")
	if !ok || gotB != t3 {
		t.Fatalf("Next b = %v/%v, want t3", gotB, ok)
	}
	if st := h.Stats(); st.ActiveTasks != 3 || st.ActiveTaskBytes != 6 || st.ActiveSpaces != 2 {
		t.Fatalf("active stats = %+v", st)
	}
	if !h.Complete(t1) {
		t.Fatal("Complete t1 failed")
	}
	got, ok = h.Next("a")
	if !ok || got != t2 {
		t.Fatalf("Next second a = %v/%v, want t2", got, ok)
	}
	if !h.Complete(t2) {
		t.Fatal("Complete t2 failed")
	}
	if !h.Complete(t3) {
		t.Fatal("Complete t3 failed")
	}
	if st := h.Stats(); st.ActiveTasks != 0 || st.ActiveTaskBytes != 0 || st.ActiveSpaces != 0 || st.Completed != 3 {
		t.Fatalf("final stats = %+v", st)
	}

	// 内部空 coordinator 与 detached 分支（外部 API 正常不会留下空 coordinator）。
	h.mu.Lock()
	h.coords["empty"] = &coordinator[string]{space: "empty"}
	h.coords["detached"] = &coordinator[string]{space: "detached", detached: true}
	h.mu.Unlock()
	if task, ok := h.Next("detached"); ok || task != nil {
		t.Fatalf("Next detached = %v/%v", task, ok)
	}
	if task, ok := h.Next("empty"); ok || task != nil {
		t.Fatalf("Next empty = %v/%v", task, ok)
	}
	h.mu.Lock()
	_, emptyStill := h.coords["empty"]
	h.mu.Unlock()
	if emptyStill {
		t.Fatal("empty coordinator should be removed by Next")
	}
	// 清理手动插入的 detached coordinator，保证后续 Reset 成功。
	h.mu.Lock()
	delete(h.coords, "detached")
	h.mu.Unlock()
	if err := h.Reset(); err != nil {
		t.Fatalf("Reset after cleanup = %v", err)
	}
}

func TestCancelSemantics(t *testing.T) {
	h := NewHub[int](Config{QueueSize: 8, MaxSpaces: 4})

	pending, err := h.Submit(1, 4)
	if err != nil {
		t.Fatal(err)
	}
	if !h.Cancel(pending) {
		t.Fatal("pending Cancel should succeed")
	}
	if !pending.Finished() {
		t.Fatal("pending task should finalize on Cancel")
	}
	if h.Cancel(pending) {
		t.Fatal("second Cancel should return false")
	}
	select {
	case <-pending.Done():
	default:
		t.Fatal("pending Done should be closed")
	}
	select {
	case <-pending.AbortCh():
	default:
		t.Fatal("pending AbortCh should be closed")
	}
	res, err := pending.Result()
	if !errors.Is(err, ErrBroadcastCanceled) || res.Recipients != 0 {
		t.Fatalf("pending cancel result = %+v err=%v", res, err)
	}

	active, err := h.Submit(1, 4)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := h.Next(1); !ok || got != active {
		t.Fatalf("Next active = %v/%v", got, ok)
	}
	if !h.Cancel(active) {
		t.Fatal("active Cancel should mark flag")
	}
	if active.Finished() {
		t.Fatal("active task must not finalize before Complete")
	}
	if h.Cancel(active) {
		t.Fatal("second active Cancel should return false")
	}
	h.SetRecipients(active, 2)
	h.RecordOutcome(active, OutcomeCanceled, 10, nil)
	h.RecordOutcome(active, OutcomeEnqueued, 11, nil)
	if !h.Complete(active) {
		t.Fatal("active Complete failed")
	}
	res, err = active.Result()
	if !errors.Is(err, ErrBroadcastCanceled) || res.Canceled != 1 || res.Enqueued != 1 ||
		res.Recipients != 2 || len(res.Samples) != 1 || res.Samples[0].ClientID != 10 ||
		!errors.Is(res.Samples[0].Err, ErrBroadcastCanceled) {
		t.Fatalf("active cancel result = %+v err=%v", res, err)
	}
	if h.Cancel(active) || h.Complete(active) {
		t.Fatal("finished task Cancel/Complete should return false")
	}
	if h.Cancel(nil) {
		t.Fatal("nil task Cancel should return false")
	}
	other := NewHub[int](Config{})
	foreign, err := other.Submit(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if h.Cancel(foreign) || h.Complete(foreign) {
		t.Fatal("foreign task should be rejected")
	}
	var zeroTask Task[int]
	if h.Cancel(&zeroTask) || h.Complete(&zeroTask) {
		t.Fatal("zero task should be rejected")
	}
	if st := h.Stats(); st.Canceled != 2 || st.ActiveTasks != 0 {
		t.Fatalf("cancel stats = %+v", st)
	}
}

func TestCompleteAndOutcomes(t *testing.T) {
	h := NewHub[int](Config{QueueSize: 8, MaxErrorSamples: 16})
	task, err := h.Submit(7, 3)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := h.Next(7); !ok {
		t.Fatal("Next failed")
	}
	h.SetRecipients(task, -1)
	if res, _ := task.Result(); res.Recipients != 0 {
		t.Fatalf("negative recipients = %d", res.Recipients)
	}
	h.SetRecipients(task, 7)
	h.RecordOutcome(task, OutcomeEnqueued, 1, nil)
	h.RecordOutcome(task, OutcomeSkipped, 2, nil)
	h.RecordOutcome(task, OutcomeFailed, 3, nil)
	h.RecordOutcome(task, OutcomeDeleted, 4, nil)
	h.RecordOutcome(task, OutcomeCanceled, 5, nil)
	h.RecordOutcome(task, OutcomeAuthUnsupported, 6, nil)
	h.RecordOutcome(task, Outcome(99), 7, nil)
	if !h.Complete(task) {
		t.Fatal("Complete failed")
	}
	res, err := task.Result()
	if err == nil {
		t.Fatal("expected auth-unsupported error")
	}
	if !errors.Is(err, ErrAuthUnsupported) {
		t.Fatalf("err = %v, want auth unsupported", err)
	}
	if res.Recipients != 7 || res.Enqueued != 1 || res.Skipped != 1 || res.Failed != 3 ||
		res.Deleted != 1 || res.Canceled != 1 || len(res.Samples) != 5 || res.Omitted != 0 {
		t.Fatalf("result = %+v", res)
	}
	wantSamples := []struct {
		clientID int64
		err      error
	}{
		{3, ErrRecipientFailed},
		{4, ErrSpaceDeleted},
		{5, ErrBroadcastCanceled},
		{6, ErrAuthUnsupported},
		{7, ErrRecipientFailed},
	}
	for i, want := range wantSamples {
		if res.Samples[i].ClientID != want.clientID || !errors.Is(res.Samples[i].Err, want.err) {
			t.Fatalf("sample[%d] = %+v, want id=%d err=%v", i, res.Samples[i], want.clientID, want.err)
		}
	}
	// 结果样本必须是独立拷贝。
	res.Samples[0].ClientID = 999
	res2, _ := task.Result()
	if res2.Samples[0].ClientID != 3 {
		t.Fatal("Result Samples copy was aliased")
	}

	// 已完成任务上的写入均被忽略。
	h.RecordOutcome(task, OutcomeFailed, 8, errors.New("ignored"))
	h.SetRecipients(task, 100)
	h.SetContextErr(task, errors.New("ignored"))
	h.SetFatalErr(task, errors.New("ignored"))
	h.SetPending(task, 5, 5)
	h.AddPendingAuth(task)
	resAfter, errAfter := task.Result()
	if resAfter.Recipients != 7 || resAfter.Failed != 3 || errAfter != err {
		t.Fatalf("writes after finish changed result: %+v err=%v", resAfter, errAfter)
	}

	// nil/非法目标忽略。
	h.RecordOutcome(nil, OutcomeFailed, 1, nil)
	h.RecordOutcome(task, OutcomeFailed, 1, nil)
	h.SetRecipients(nil, 1)
	h.SetContextErr(nil, errors.New("x"))
	h.SetContextErr(task, nil)
	h.SetFatalErr(nil, errors.New("x"))
	h.SetFatalErr(task, nil)
	h.SetPending(nil, 1, 1)
	h.AddPendingAuth(nil)

	// maxSamples 截断 + Omitted 计算。
	hm := NewHub[int](Config{MaxErrorSamples: 1})
	tm, _ := hm.Submit(1, 1)
	hm.SetRecipients(tm, 2)
	hm.RecordOutcome(tm, OutcomeFailed, 1, nil)
	hm.RecordOutcome(tm, OutcomeFailed, 2, nil)
	hm.Complete(tm)
	rm, _ := tm.Result()
	if rm.Failed != 2 || len(rm.Samples) != 1 || rm.Omitted != 1 {
		t.Fatalf("truncated result = %+v", rm)
	}

	// 未进入快照阶段的任务终态清空计数与样本，避免 Omitted/样本与计数错配。
	hn := NewHub[int](Config{})
	tn, _ := hn.Submit(1, 1)
	hn.RecordOutcome(tn, OutcomeFailed, 9, nil)
	hn.Complete(tn)
	rn, _ := tn.Result()
	if rn.Recipients != 0 || rn.Failed != 0 || rn.Omitted != 0 || len(rn.Samples) != 0 {
		t.Fatalf("unsnapshotted result = %+v", rn)
	}

	if _, err := (&Task[int]{}).Result(); err != nil {
		t.Fatalf("zero task Result err = %v", err)
	}
	if _, err := (*Task[int])(nil).Result(); !errors.Is(err, ErrNilTask) {
		t.Fatalf("nil task Result err = %v", err)
	}
}

func TestTaskAccessorsNilAndZero(t *testing.T) {
	var nilTask *Task[string]
	if nilTask.Seq() != 0 || nilTask.Space() != "" || nilTask.PayloadBytes() != 0 ||
		nilTask.Started() || nilTask.Finished() || nilTask.Done() != nil || nilTask.AbortCh() != nil {
		t.Fatal("nil Task accessors mismatch")
	}
	var zero Task[string]
	if zero.Seq() != 0 || zero.Space() != "" || zero.PayloadBytes() != 0 ||
		zero.Started() || zero.Finished() || zero.Done() != nil || zero.AbortCh() != nil {
		t.Fatal("zero Task accessors mismatch")
	}
	h := NewHub[string](Config{})
	task, err := h.Submit("k", 9)
	if err != nil {
		t.Fatal(err)
	}
	if task.Seq() != 1 || task.Space() != "k" || task.PayloadBytes() != 9 {
		t.Fatalf("task accessors = seq:%d space:%q bytes:%d", task.Seq(), task.Space(), task.PayloadBytes())
	}
	res, err := task.Result()
	if err != nil || res.Samples != nil {
		t.Fatalf("pending Result = %+v err=%v", res, err)
	}
}

func TestErrorAggregationAndStatsBranches(t *testing.T) {
	// 同一错误指针去重。
	shared := errors.New("same")
	h := NewHub[int](Config{MaxSpaces: 8})
	t1, _ := h.Submit(1, 1)
	h.SetRecipients(t1, 1)
	h.SetContextErr(t1, shared)
	h.SetContextErr(t1, errors.New("ignored-second"))
	h.SetFatalErr(t1, shared)
	h.SetFatalErr(t1, errors.New("ignored-second"))
	if !h.Complete(t1) {
		t.Fatal("Complete t1 failed")
	}
	if _, err := t1.Result(); err != shared {
		t.Fatalf("same-pointer dedup err = %v, want shared", err)
	}

	// 不同错误对象但相同文本去重。
	ctx := errors.New("dup-text")
	fatal := errors.New("dup-text")
	t2, _ := h.Submit(1, 1)
	h.SetContextErr(t2, ctx)
	h.SetFatalErr(t2, fatal)
	h.Complete(t2)
	if _, err := t2.Result(); err != ctx {
		t.Fatalf("same-text dedup err = %v, want ctx", err)
	}

	// 多个不同错误使用 errors.Join，且默认分支计入 Failed。
	ctxA := errors.New("ctx-a")
	fatalB := errors.New("fatal-b")
	t3, _ := h.Submit(1, 1)
	h.SetContextErr(t3, ctxA)
	h.SetFatalErr(t3, fatalB)
	h.Complete(t3)
	res3, err3 := t3.Result()
	if !errors.Is(err3, ctxA) || !errors.Is(err3, fatalB) {
		t.Fatalf("joined err = %v", err3)
	}
	if res3.Recipients != 0 || res3.Omitted != 0 {
		t.Fatalf("joined result = %+v", res3)
	}

	// 仅 fatalErr 的失败统计分支。
	hf := NewHub[int](Config{})
	tf, _ := hf.Submit(1, 1)
	hf.SetFatalErr(tf, errors.New("boom"))
	hf.Complete(tf)
	if st := hf.Stats(); st.Failed != 1 || st.Canceled != 0 || st.Completed != 0 {
		t.Fatalf("failed stats = %+v", st)
	}
}

func TestDeleteSpace(t *testing.T) {
	var nilHub *Hub[string]
	nilHub.DeleteSpace("x")

	h := NewHub[string](Config{QueueSize: 8, MaxSpaces: 4})
	h.DeleteSpace("unknown")

	onlyPending, err := h.Submit("pending-only", 1)
	if err != nil {
		t.Fatal(err)
	}
	h.DeleteSpace("pending-only")
	if !onlyPending.Finished() {
		t.Fatal("pending-only task should finalize on DeleteSpace")
	}

	active, err := h.Submit("space", 2)
	if err != nil {
		t.Fatal(err)
	}
	pending, err := h.Submit("space", 3)
	if err != nil {
		t.Fatal(err)
	}
	otherSpace, err := h.Submit("other", 4)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := h.Next("space"); !ok || got != active {
		t.Fatalf("Next space = %v/%v", got, ok)
	}
	// 对 active 同时设置 cancel + delete，验证 Deleted 错误优先统计。
	if !h.Cancel(active) {
		t.Fatal("Cancel active failed")
	}
	h.DeleteSpace("space")
	h.DeleteSpace("space")
	if !pending.Finished() {
		t.Fatal("pending task should finalize on DeleteSpace")
	}
	if active.Finished() {
		t.Fatal("active task should wait for Complete")
	}
	select {
	case <-pending.AbortCh():
	default:
		t.Fatal("pending AbortCh should be closed")
	}
	select {
	case <-active.AbortCh():
	default:
		t.Fatal("active AbortCh should be closed")
	}
	pres, perr := pending.Result()
	if !errors.Is(perr, ErrSpaceDeleted) || pres.Recipients != 0 {
		t.Fatalf("pending delete result = %+v err=%v", pres, perr)
	}
	if st := h.Stats(); st.Deleted != 2 || st.ActiveTasks != 2 || st.ActiveSpaces != 1 {
		t.Fatalf("after DeleteSpace stats = %+v", st)
	}
	h.SetRecipients(active, 2)
	h.RecordOutcome(active, OutcomeDeleted, 1, nil)
	h.RecordOutcome(active, OutcomeDeleted, 2, nil)
	if !h.Complete(active) {
		t.Fatal("Complete active failed")
	}
	ares, aerr := active.Result()
	if !errors.Is(aerr, ErrSpaceDeleted) || !errors.Is(aerr, ErrBroadcastCanceled) ||
		ares.Deleted != 2 || len(ares.Samples) != 2 {
		t.Fatalf("active delete result = %+v err=%v", ares, aerr)
	}
	// other space 不受影响。
	if got, ok := h.Next("other"); !ok || got != otherSpace {
		t.Fatalf("Next other = %v/%v", got, ok)
	}
	if !h.Complete(otherSpace) {
		t.Fatal("Complete other failed")
	}
	if st := h.Stats(); st.Deleted != 3 || st.ActiveTasks != 0 || st.ActiveSpaces != 0 {
		t.Fatalf("final delete stats = %+v", st)
	}
}

func TestCloseDrainAndStopReasons(t *testing.T) {
	var nilHub *Hub[string]
	nilHub.Close()
	if got := nilHub.Drain(); got != nil {
		t.Fatalf("nil Drain = %v", got)
	}

	h := NewHub[int](Config{QueueSize: 16, MaxSpaces: 8})
	t1, _ := h.Submit(1, 1)
	t2, _ := h.Submit(1, 2)
	t3, _ := h.Submit(2, 3)
	if got, ok := h.Next(1); !ok || got != t1 {
		t.Fatalf("Next = %v/%v", got, ok)
	}
	remaining := h.Drain()
	if len(remaining) != 1 || remaining[0] != t1 {
		t.Fatalf("Drain remaining = %v, want [t1]", remaining)
	}
	if t1.Finished() || !t2.Finished() || !t3.Finished() {
		t.Fatalf("Drain finish state = %v/%v/%v", t1.Finished(), t2.Finished(), t3.Finished())
	}
	for _, task := range []*Task[int]{t1, t2, t3} {
		select {
		case <-task.AbortCh():
		default:
			t.Fatalf("task %d AbortCh should be closed", task.Seq())
		}
	}
	if _, err := t2.Result(); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("t2 err = %v, want ErrServerClosed", err)
	}
	if _, err := t3.Result(); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("t3 err = %v, want ErrServerClosed", err)
	}
	if task, ok := h.Next(1); ok || task != nil {
		t.Fatalf("Next after stop = %v/%v", task, ok)
	}
	if _, err := h.Submit(3, 1); !errors.Is(err, ErrHubStopped) {
		t.Fatalf("Submit after stop err = %v", err)
	}
	st := h.Stats()
	if st.ActiveTasks != 1 || st.ActiveSpaces != 0 || st.Canceled != 2 || st.Completed != 0 {
		t.Fatalf("after Drain stats = %+v", st)
	}
	// 已开始任务停止后携带 ctxErr 仍按 canceled 统计并合并 err。
	ctxErr := errors.New("ctx stopped")
	h.SetContextErr(t1, ctxErr)
	h.SetRecipients(t1, 1)
	h.RecordOutcome(t1, OutcomeCanceled, 1, nil)
	if !h.Complete(t1) {
		t.Fatal("Complete t1 failed")
	}
	res, err := t1.Result()
	if !errors.Is(err, ErrServerClosed) || !errors.Is(err, ctxErr) || res.Canceled != 1 {
		t.Fatalf("t1 stop result = %+v err=%v", res, err)
	}
	if st := h.Stats(); st.ActiveTasks != 0 || st.Canceled != 3 {
		t.Fatalf("final Drain stats = %+v", st)
	}
	// 幂等 Close/Drain，无剩余任务时返回 nil。
	h.Close()
	if got := h.Drain(); got != nil {
		t.Fatalf("second Drain = %v", got)
	}
	if h.Complete(t1) {
		t.Fatal("double Complete should return false")
	}
	if h.Complete((*Task[int])(nil)) {
		t.Fatal("nil Complete should be false")
	}
}

func TestPendingCountsAndAuthDone(t *testing.T) {
	h := NewHub[int](Config{QueueSize: 16})
	t1, _ := h.Submit(1, 1)
	if got, ok := h.Next(1); !ok || got != t1 {
		t.Fatalf("Next = %v/%v", got, ok)
	}
	h.SetPending(t1, -1, -2)
	if res, _ := t1.Result(); res.Recipients != 0 || res.Enqueued != 0 || res.Failed != 0 {
		t.Fatalf("negative pending changed result: %+v", res)
	}
	h.SetPending(t1, 2, 1)
	if h.BatchDone(t1) {
		t.Fatal("BatchDone should not finish with remaining counts")
	}
	if h.BatchDone(t1) {
		t.Fatal("second BatchDone should not finish with pending auth")
	}
	if !h.AuthDone(t1) {
		t.Fatal("AuthDone should finish task")
	}
	if !t1.Finished() || h.BatchDone(t1) || h.AuthDone(t1) {
		t.Fatalf("task finished = %v", t1.Finished())
	}

	// 计数为 0 时调用递减不报错并可直接收敛。
	t2, _ := h.Submit(2, 1)
	if !h.BatchDone(t2) {
		t.Fatal("BatchDone with zero counts should finish")
	}
	t3, _ := h.Submit(3, 1)
	h.SetPending(t3, 1, 0)
	if h.AuthDone(t3) {
		t.Fatal("AuthDone should not finish with pending batch")
	}
	if !h.BatchDone(t3) {
		t.Fatal("BatchDone should finish after zero auth")
	}
	t4, _ := h.Submit(4, 1)
	h.SetPending(t4, 1, 0)
	h.AddPendingAuth(t4)
	h.AddPendingAuth(t4)
	if h.AuthDone(t4) {
		t.Fatal("first AuthDone should leave one auth pending")
	}
	if h.BatchDone(t4) {
		t.Fatal("BatchDone should still wait for auth")
	}
	if !h.AuthDone(t4) {
		t.Fatal("final AuthDone should finish")
	}

	// 非法目标与已完成目标忽略/返回 false。
	h.SetPending(nil, 1, 1)
	h.AddPendingAuth(nil)
	h.SetPending(t4, 9, 9)
	h.AddPendingAuth(t4)
	if h.BatchDone(nil) || h.AuthDone(nil) {
		t.Fatal("nil BatchDone/AuthDone should be false")
	}
	other := NewHub[int](Config{})
	foreign, _ := other.Submit(1, 1)
	if h.BatchDone(foreign) || h.AuthDone(foreign) {
		t.Fatal("foreign BatchDone/AuthDone should be false")
	}
	if st := h.Stats(); st.ActiveTasks != 0 || st.Completed != 4 {
		t.Fatalf("pending stats = %+v", st)
	}
}

func TestAuthSlotStatsAndReset(t *testing.T) {
	h := NewHub[int](Config{AuthWorkers: 1})
	if !h.TryAcquireAuthSlot() {
		t.Fatal("first auth slot acquire failed")
	}
	if h.TryAcquireAuthSlot() {
		t.Fatal("second auth slot acquire should fail")
	}
	h.ReleaseAuthSlot()
	h.ReleaseAuthSlot() // 下溢忽略
	if !h.TryAcquireAuthSlot() {
		t.Fatal("re-acquire after release failed")
	}
	h.ReleaseAuthSlot()
	h.AddAuthResidual()
	h.AddAuthResidual()
	h.ReleaseAuthResidual()
	h.ReleaseAuthResidual()
	h.ReleaseAuthResidual() // 下溢忽略
	h.RecordAuthTimeout()
	h.RecordAuthRejected()
	st := h.Stats()
	if st.AuthActive != 0 || st.AuthResidual != 0 || st.AuthTimeouts != 1 ||
		st.AuthCapacityExhausted != 1 || st.AuthRejected != 3 {
		t.Fatalf("auth stats = %+v", st)
	}

	// Reset 行为：有活跃任务/coordinator 时拒绝；干净后可重置并清空统计。
	task, _ := h.Submit(9, 5)
	if err := h.Reset(); !errors.Is(err, ErrHubActive) {
		t.Fatalf("active Reset err = %v", err)
	}
	h.RecordOutcome(task, OutcomeFailed, 1, errors.New("x"))
	h.Complete(task)
	if err := h.Reset(); err != nil {
		t.Fatalf("Reset after complete = %v", err)
	}
	if st := h.Stats(); st != (Stats{}) {
		t.Fatalf("reset stats = %+v", st)
	}
	// Reset 后停止标志清除且序号从头开始。
	task2, err := h.Submit(9, 1)
	if err != nil || task2.Seq() != 1 {
		t.Fatalf("Submit after Reset = %v seq=%d", err, task2.Seq())
	}
	h.Complete(task2)
	h.Close()
	if err := h.Reset(); err != nil {
		t.Fatalf("Reset after Close = %v", err)
	}
	// 仅存在空 coordinator 时也视为活跃。
	h.mu.Lock()
	h.coords[1] = &coordinator[int]{space: 1}
	h.mu.Unlock()
	if err := h.Reset(); !errors.Is(err, ErrHubActive) {
		t.Fatalf("empty coordinator Reset err = %v", err)
	}
	h.mu.Lock()
	delete(h.coords, 1)
	h.mu.Unlock()
	if err := h.Reset(); err != nil {
		t.Fatalf("final Reset = %v", err)
	}
}

func TestAuthAcquireConcurrent(t *testing.T) {
	h := NewHub[int](Config{AuthWorkers: 4})
	const goroutines = 16
	var wg sync.WaitGroup
	var attempted sync.WaitGroup
	var acquired atomic.Int64
	release := make(chan struct{})
	attempted.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if h.TryAcquireAuthSlot() {
				acquired.Add(1)
				attempted.Done()
				<-release
				h.ReleaseAuthSlot()
				return
			}
			attempted.Done()
		}()
	}
	attempted.Wait()
	close(release)
	wg.Wait()
	if acquired.Load() != 4 {
		t.Fatalf("concurrent acquired = %d, want 4", acquired.Load())
	}
	st := h.Stats()
	if st.AuthActive != 0 || st.AuthCapacityExhausted != 12 || st.AuthRejected != 12 {
		t.Fatalf("concurrent auth stats = %+v", st)
	}
}

func TestHubConcurrentSharedSpace(t *testing.T) {
	h := NewHub[string](Config{
		Workers:    4,
		QueueSize:  1024,
		QueueBytes: 1 << 20,
		MaxSpaces:  8,
	})
	const total = 200
	var subWG sync.WaitGroup
	for i := 0; i < total; i++ {
		subWG.Add(1)
		go func(id int) {
			defer subWG.Done()
			if _, err := h.Submit("shared", int64(id%17)); err != nil {
				t.Errorf("Submit %d: %v", id, err)
			}
		}(i)
	}
	subWG.Wait()

	var processed atomic.Int64
	var workWG sync.WaitGroup
	for w := 0; w < 8; w++ {
		workWG.Add(1)
		go func() {
			defer workWG.Done()
			for {
				task, ok := h.Next("shared")
				if !ok {
					if processed.Load() >= total {
						return
					}
					runtime.Gosched()
					continue
				}
				h.SetRecipients(task, 1)
				h.RecordOutcome(task, OutcomeEnqueued, 1, nil)
				if !h.Complete(task) {
					t.Errorf("Complete seq=%d failed", task.Seq())
				}
				if processed.Add(1) == total {
					return
				}
			}
		}()
	}
	workWG.Wait()
	st := h.Stats()
	if processed.Load() != total || st.ActiveTasks != 0 || st.ActiveSpaces != 0 ||
		st.Enqueued != total || st.Completed != total {
		t.Fatalf("concurrent final processed=%d stats=%+v", processed.Load(), st)
	}
	if err := h.Reset(); err != nil {
		t.Fatalf("Reset after concurrent run = %v", err)
	}
}

func TestHubConcurrentCancelComplete(t *testing.T) {
	for iter := 0; iter < 40; iter++ {
		h := NewHub[int](Config{})
		task, err := h.Submit(iter, 4)
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var cancelTrue, completeTrue atomic.Int32
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if i%2 == 0 {
					if h.Cancel(task) {
						cancelTrue.Add(1)
					}
				} else if h.Complete(task) {
					completeTrue.Add(1)
				}
				h.RecordOutcome(task, OutcomeSkipped, int64(i), nil)
				_ = task.Started()
				_ = task.Finished()
				_, _ = task.Result()
				_ = h.Stats()
			}(i)
		}
		wg.Wait()
		if !task.Finished() {
			t.Fatalf("iter %d task not finished", iter)
		}
		if cancelTrue.Load()+completeTrue.Load() != 1 {
			t.Fatalf("iter %d cancel=%d complete=%d, want exactly one winner",
				iter, cancelTrue.Load(), completeTrue.Load())
		}
	}
}

func TestConcurrentStatsAndAuthAccounting(t *testing.T) {
	h := NewHub[int](Config{AuthWorkers: 8, QueueSize: 16})
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(_ int) {
			defer wg.Done()
			for j := 0; j < 32; j++ {
				if h.TryAcquireAuthSlot() {
					h.AddAuthResidual()
					h.ReleaseAuthResidual()
					h.ReleaseAuthSlot()
				} else {
					h.RecordAuthTimeout()
				}
				h.RecordAuthRejected()
				_ = h.Stats()
			}
		}(i)
	}
	wg.Wait()
	st := h.Stats()
	if st.AuthActive != 0 || st.AuthResidual != 0 {
		t.Fatalf("concurrent auth accounting leaked: %+v", st)
	}
}

func BenchmarkHubSubmitCancel(b *testing.B) {
	h := NewHub[int](Config{QueueSize: 4096, MaxSpaces: 64})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		task, err := h.Submit(i%64, 64)
		if err != nil {
			b.Fatal(err)
		}
		if !h.Cancel(task) {
			b.Fatal("Cancel failed")
		}
	}
}

func BenchmarkHubNextRecordComplete(b *testing.B) {
	h := NewHub[int](Config{QueueSize: 4096, MaxSpaces: 64})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		task, err := h.Submit(i%64, 64)
		if err != nil {
			b.Fatal(err)
		}
		if _, ok := h.Next(i % 64); !ok {
			b.Fatal("Next failed")
		}
		h.SetRecipients(task, 1)
		h.RecordOutcome(task, OutcomeEnqueued, int64(i), nil)
		if !h.Complete(task) {
			b.Fatal("Complete failed")
		}
	}
}

func BenchmarkHubStats(b *testing.B) {
	h := NewHub[int](Config{QueueSize: 64, MaxSpaces: 8})
	if _, err := h.Submit(1, 32); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = h.Stats()
	}
}

func TestHubExtensionMethods(t *testing.T) {
	var nilHub *Hub[string]
	if nilHub.Tasks() != nil || nilHub.TasksForSpace("s") != nil || nilHub.HasPending("s") {
		t.Fatal("nil hub extension queries mismatch")
	}
	var nilTask *Task[string]
	if nilTask.Value() != nil {
		t.Fatal("nil task Value should be nil")
	}
	nilHub.RecordRejectedSubmit()
	if got := nilHub.Stats(); got != (Stats{}) {
		t.Fatalf("nil RecordRejectedSubmit stats = %+v", got)
	}

	h := NewHub[string](Config{QueueSize: 8, MaxSpaces: 4})
	if h.HasPending("s") {
		t.Fatal("empty hub should have no pending")
	}
	if h.Tasks() == nil || len(h.Tasks()) != 0 || h.TasksForSpace("s") == nil || len(h.TasksForSpace("s")) != 0 {
		t.Fatal("empty hub task snapshots should be non-nil empty")
	}
	prev := h.Config()
	// SubmitWithValue binds value; second space entry ordering by seq.
	first, err := h.SubmitWithValue("s", 2, "first")
	if err != nil {
		t.Fatal(err)
	}
	if first.Value() != "first" || first.PayloadBytes() != 2 {
		t.Fatalf("SubmitWithValue value=%v bytes=%d", first.Value(), first.PayloadBytes())
	}
	second, err := h.SubmitWithValue("s", 3, 42)
	if err != nil {
		t.Fatal(err)
	}
	other, err := h.SubmitWithValue("o", 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if other.Value() != nil {
		t.Fatalf("nil value stored = %v", other.Value())
	}
	all := h.Tasks()
	if len(all) != 3 || all[0] != first || all[1] != second || all[2] != other {
		t.Fatalf("Tasks order = %v", all)
	}
	spaceTasks := h.TasksForSpace("s")
	if len(spaceTasks) != 2 || spaceTasks[0] != first || spaceTasks[1] != second {
		t.Fatalf("TasksForSpace = %v", spaceTasks)
	}
	if !h.HasPending("s") {
		t.Fatal("s should have pending")
	}
	// Once active, pending schedule check is false until Complete clears active.
	if got, ok := h.Next("s"); !ok || got != first {
		t.Fatalf("Next s = %v/%v", got, ok)
	}
	if h.HasPending("s") {
		t.Fatal("HasPending should be false while active")
	}
	if _, ok := h.Next("s"); ok {
		t.Fatal("second Next while active should fail")
	}

	// DeleteSpaceWithResult returns finalized pending + active and removes coordinator.
	finalized, active := h.DeleteSpaceWithResult("s")
	if len(finalized) != 1 || finalized[0] != second || active != first {
		t.Fatalf("DeleteSpaceWithResult finalized=%v active=%v", finalized, active)
	}
	if !second.Finished() || first.Finished() {
		t.Fatalf("delete finalization mismatch second=%v first=%v", second.Finished(), first.Finished())
	}
	if finalized2, active2 := h.DeleteSpaceWithResult("missing"); finalized2 != nil || active2 != nil {
		t.Fatal("DeleteSpaceWithResult missing should be nil")
	}
	if fd, ad := (*Hub[string])(nil).DeleteSpaceWithResult("s"); fd != nil || ad != nil {
		t.Fatal("nil DeleteSpaceWithResult should be nil")
	}

	// DrainWithResult returns remaining started + finalized pending.
	third, err := h.SubmitWithValue("r", 1, "third")
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := h.Next("r"); !ok || got != third {
		t.Fatalf("Next r = %v/%v", got, ok)
	}
	fourth, err := h.SubmitWithValue("r2", 1, "fourth")
	if err != nil {
		t.Fatal(err)
	}
	remaining, finalizedDrain := h.DrainWithResult()
	if len(remaining) < 2 || len(finalizedDrain) < 1 {
		// remaining includes active first + third + active other; finalized includes fourth.
		t.Fatalf("DrainWithResult remaining=%d finalized=%d", len(remaining), len(finalizedDrain))
	}
	foundFourth := false
	for _, ft := range finalizedDrain {
		if ft == fourth {
			foundFourth = true
		}
	}
	if !foundFourth || !fourth.Finished() {
		t.Fatal("fourth should finalize on Drain")
	}
	if r2, f2 := (*Hub[string])(nil).DrainWithResult(); r2 != nil || f2 != nil {
		t.Fatal("nil DrainWithResult should be nil")
	}
	// Rejected submit counter.
	before := h.Stats().Rejected
	h.RecordRejectedSubmit()
	if got := h.Stats().Rejected; got != before+1 {
		t.Fatalf("RecordRejectedSubmit rejected=%d want %d", got, before+1)
	}
	_ = prev
}

func TestHubMarkTaskAborted(t *testing.T) {
	var nilHub *Hub[int]
	if nilHub.MarkTaskAborted(nil, OutcomeDeleted) {
		t.Fatal("nil MarkTaskAborted should be false")
	}
	h := NewHub[int](Config{QueueSize: 4})
	task, _ := h.Submit(1, 1)
	if h.MarkTaskAborted(task, OutcomeEnqueued) {
		t.Fatal("non-abort outcome should be false")
	}
	if !h.MarkTaskAborted(task, OutcomeDeleted) || !h.MarkTaskAborted(task, OutcomeCanceled) || !h.MarkTaskAborted(task, OutcomeAuthUnsupported) {
		t.Fatal("abort markings should succeed before finish")
	}
	other := NewHub[int](Config{})
	if other.MarkTaskAborted(task, OutcomeCanceled) || h.MarkTaskAborted(nil, OutcomeCanceled) {
		t.Fatal("wrong hub/task MarkTaskAborted should be false")
	}
	h.Complete(task)
	if h.MarkTaskAborted(task, OutcomeCanceled) {
		t.Fatal("finished task MarkTaskAborted should be false")
	}
	if st := h.Stats(); st.Deleted != 1 {
		t.Fatalf("abort stats = %+v", st)
	}
}
