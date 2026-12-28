package ws

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestFixP02BroadcastErrorsSortedAndBounded(t *testing.T) {
	var empty broadcastErrors
	if got := empty.result(false); got != nil {
		t.Fatalf("empty result = %v", got)
	}

	var agg broadcastErrors
	agg.addSendError(&Client{ID: 30}, errors.New("c"))
	agg.addSendError(&Client{ID: 10}, errors.New("a"))
	agg.addSendError(&Client{ID: 20}, errors.New("b"))
	got := agg.result(false)
	if len(got) != 3 {
		t.Fatalf("result len = %d, want 3", len(got))
	}
	for i, wantID := range []int64{10, 20, 30} {
		var rec *BroadcastRecipientError
		if !errors.As(got[i], &rec) || rec.ClientID() != wantID {
			t.Fatalf("sample %d = %#v, want client %d", i, got[i], wantID)
		}
	}

	const total = maxBroadcastErrorSamples + 5
	var bounded broadcastErrors
	for i := 0; i < total; i++ {
		bounded.addSendError(&Client{ID: int64(1000 - i)}, fmt.Errorf("boom-%d", i))
	}
	res := bounded.result(true)
	if len(res) != maxBroadcastErrorSamples+2 {
		t.Fatalf("bounded len = %d, want %d", len(res), maxBroadcastErrorSamples+2)
	}
	for i := 0; i < maxBroadcastErrorSamples; i++ {
		var rec *BroadcastRecipientError
		wantID := int64(1000 - maxBroadcastErrorSamples + 1 + i)
		if !errors.As(res[i], &rec) || rec.ClientID() != wantID {
			t.Fatalf("bounded sample %d = %#v, want client %d", i, res[i], wantID)
		}
	}
	if summary := res[maxBroadcastErrorSamples]; !strings.Contains(summary.Error(), "5 more recipient errors omitted") {
		t.Fatalf("summary = %v", summary)
	}
	if tail := res[maxBroadcastErrorSamples+1]; !errors.Is(tail, ErrSpaceDeleted) {
		t.Fatalf("deleted tail = %v", tail)
	}
}

func TestFixP02SortBroadcastRecipientErrors(t *testing.T) {
	task := &broadcastTask{maxSamples: 16}
	task.addOutcomeLocked(asyncSendFailed, 9, nil)
	task.addOutcomeLocked(asyncSendFailed, 2, nil)
	task.addOutcomeLocked(asyncSendCanceled, 7, nil)
	task.addOutcomeLocked(asyncSendDeleted, 1, nil)
	if len(task.samples) != 4 {
		t.Fatalf("samples = %d, want 4", len(task.samples))
	}
	sortBroadcastRecipientErrorsByClientID(task.samples)
	for i, want := range []int64{1, 2, 7, 9} {
		if task.samples[i] == nil || task.samples[i].ClientID() != want {
			t.Fatalf("sample %d = %#v, want %d", i, task.samples[i], want)
		}
	}

	// 超过内联小缓冲后仍受上限约束并累计计数。
	limited := &broadcastTask{maxSamples: 2}
	for _, id := range []int64{5, 4, 3} {
		limited.addOutcomeLocked(asyncSendFailed, id, nil)
	}
	if limited.result.Failed != 3 || len(limited.samples) != 2 {
		t.Fatalf("limited failed=%d samples=%d", limited.result.Failed, len(limited.samples))
	}
}

func TestFixP02DispatchBufferPartitionAndReuse(t *testing.T) {
	buf := acquireBroadcastDispatchBuf()
	defer releaseBroadcastDispatchBuf(buf)

	members := make([]spaceMember, 0, 40)
	for i := 1; i <= 40; i++ {
		members = append(members, spaceMember{id: int64(i), token: uint64(i)})
	}
	if got := buf.partitionBatches(nil, nil, 0); len(got) != 0 {
		t.Fatalf("zero workers empty members batches = %d", len(got))
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("zero workers with members should panic")
			}
		}()
		_ = buf.partitionBatches(nil, members[:1], 0)
	}()

	batches := buf.partitionBatches(nil, members, 4)
	if len(batches) == 0 || len(batches) > 4 {
		t.Fatalf("batches = %d", len(batches))
	}
	seen := make(map[int64]bool, len(members))
	for i := range batches {
		b := &batches[i]
		wantShard := spaceBroadcastShardForClient(b.members[0].id, 4)
		if b.shard != wantShard {
			t.Fatalf("batch shard = %d, want %d", b.shard, wantShard)
		}
		for _, m := range b.members {
			if seen[m.id] {
				t.Fatalf("duplicate member %d", m.id)
			}
			seen[m.id] = true
			if shard := spaceBroadcastShardForClient(m.id, 4); shard != b.shard {
				t.Fatalf("member %d shard = %d, batch shard = %d", m.id, shard, b.shard)
			}
		}
	}
	if len(seen) != len(members) {
		t.Fatalf("partitioned members = %d, want %d", len(seen), len(members))
	}

	// worker 分片数超过内联数组上限时回退堆分配路径。
	if large := buf.partitionBatches(nil, members[:1], maxBroadcastShards+1); len(large) != 1 {
		t.Fatalf("large worker shards batches = %d, want 1", len(large))
	}

	// 复用同一缓冲再次分片：不残留上一次成员，容量引用保持不变（未扩容时）。
	firstPtr := &buf.shardMembers[0]
	small := members[:10]
	reused := buf.partitionBatches(nil, small, 2)
	if len(buf.shardMembers) != len(small) || &buf.shardMembers[0] != firstPtr {
		t.Fatalf("shardMembers not reused: len=%d", len(buf.shardMembers))
	}
	reusedSeen := make(map[int64]bool, len(small))
	for i := range reused {
		for _, m := range reused[i].members {
			if reusedSeen[m.id] || m.id > 10 {
				t.Fatalf("stale/duplicate member %d", m.id)
			}
			reusedSeen[m.id] = true
		}
	}
	if len(reusedSeen) != len(small) {
		t.Fatalf("reused members = %d, want %d", len(reusedSeen), len(small))
	}
}
