package concurrentmap

import (
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"weak"
)

type matrixStructKey struct {
	A int
	B string
}

var matrixShardCounts = []int{1, 2, 8, 16, 64}

func matrixSameValue[V any](a, b V) bool {
	return sameMapValue(a, b)
}

// assertMapMatrixState 校验分片 Map 与单分片 Map 的可观测状态一致：
// Len、String（含排序格式）、快照内容无重复且与单分片一致、Range 遍历一致。
func assertMapMatrixState[K comparable, V any](t *testing.T, label string, single, sharded *Map[K, V]) {
	t.Helper()

	if got, want := sharded.Len(), single.Len(); got != want {
		t.Fatalf("%s: sharded Len=%d, single Len=%d", label, got, want)
	}
	if got, want := sharded.String(), single.String(); got != want {
		t.Fatalf("%s: sharded String=%q, single String=%q", label, got, want)
	}

	singleSnap := single.SnapshotInto(nil)
	shardedSnap := sharded.SnapshotInto(nil)
	if len(shardedSnap) != len(singleSnap) {
		t.Fatalf("%s: sharded snapshot len=%d, single snapshot len=%d", label, len(shardedSnap), len(singleSnap))
	}
	if len(shardedSnap) != sharded.Len() {
		t.Fatalf("%s: sharded snapshot len=%d, Len=%d", label, len(shardedSnap), sharded.Len())
	}

	shardedByKey := make(map[K]V, len(shardedSnap))
	for _, e := range shardedSnap {
		if _, dup := shardedByKey[e.Key]; dup {
			t.Fatalf("%s: duplicate key %v in sharded snapshot", label, e.Key)
		}
		shardedByKey[e.Key] = e.Value
	}
	for _, e := range singleSnap {
		got, ok := shardedByKey[e.Key]
		if !ok {
			t.Fatalf("%s: sharded snapshot missing key %v", label, e.Key)
		}
		if !matrixSameValue(got, e.Value) {
			t.Fatalf("%s: sharded snapshot key %v value=%v, single value=%v", label, e.Key, got, e.Value)
		}
		delete(shardedByKey, e.Key)
	}
	if len(shardedByKey) != 0 {
		t.Fatalf("%s: sharded snapshot has %d extra keys", label, len(shardedByKey))
	}

	visited := make(map[K]struct{}, len(shardedSnap))
	sharded.Range(func(k K, v V) bool {
		if _, dup := visited[k]; dup {
			t.Errorf("%s: duplicate key %v during Range", label, k)
			return true
		}
		visited[k] = struct{}{}
		sv, ok := single.Get(k)
		if !ok || !matrixSameValue(sv, v) {
			t.Errorf("%s: Range key %v value=%v, single=%v,%v", label, k, v, sv, ok)
		}
		return true
	})
	if len(visited) != len(shardedSnap) {
		t.Fatalf("%s: Range visited %d keys, snapshot had %d", label, len(visited), len(shardedSnap))
	}

	rangeInto := sharded.RangeInto(nil, nil)
	if len(rangeInto) != len(shardedSnap) {
		t.Fatalf("%s: RangeInto(nil fn) len=%d, snapshot len=%d", label, len(rangeInto), len(shardedSnap))
	}
}

func runShardedMatrixSemantics[K comparable, V any](t *testing.T, shards int, keys []K, vals []V) {
	t.Helper()
	if len(keys) < 6 {
		t.Fatalf("matrix requires at least 6 keys, got %d", len(keys))
	}
	if len(vals) < 4 {
		t.Fatalf("matrix requires at least 4 values, got %d", len(vals))
	}

	t.Run(fmt.Sprintf("shards=%d", shards), func(t *testing.T) {
		single := NewMap[K, V]()
		sharded := NewShardedMap[K, V](shards)
		if got, want := sharded.ShardCount(), normalizeShardCount(shards); got != want {
			t.Fatalf("ShardCount=%d, want %d", got, want)
		}

		k0, k1, k2, k3, k4, k5 := keys[0], keys[1], keys[2], keys[3], keys[4], keys[5]
		v0, v1, v2, v3 := vals[0], vals[1], vals[2], vals[3]
		var zeroK K
		var zeroV V

		assertMapMatrixState(t, "initial", single, sharded)
		if got := sharded.SnapshotInto(nil); got == nil || len(got) != 0 {
			t.Fatalf("empty sharded SnapshotInto = %#v, want non-nil empty", got)
		}
		if got := sharded.RangeInto(nil, func(K, V) bool { return true }); got == nil || len(got) != 0 {
			t.Fatalf("empty sharded RangeInto = %#v, want non-nil empty", got)
		}

		// Insert：新 key 返回 true，重复 key 返回 false 且不覆盖。
		if got := sharded.Insert(k0, v0); !got {
			t.Fatal("sharded Insert new should return true")
		}
		if got := single.Insert(k0, v0); !got {
			t.Fatal("single Insert new should return true")
		}
		assertMapMatrixState(t, "insert new", single, sharded)
		if gotS, gotD := single.Insert(k0, v1), sharded.Insert(k0, v1); gotS || gotD {
			t.Fatalf("duplicate Insert returned single=%v sharded=%v, want false", gotS, gotD)
		}
		assertMapMatrixState(t, "insert duplicate", single, sharded)

		// Set：覆盖与新增。
		single.Set(k0, v1)
		sharded.Set(k0, v1)
		single.Set(k1, v0)
		sharded.Set(k1, v0)
		single.Set(k2, v1)
		sharded.Set(k2, v1)
		if v, ok := sharded.Get(k0); !ok || !matrixSameValue(v, v1) {
			t.Fatalf("Get after Set = %v,%v, want %v,true", v, ok, v1)
		}
		if v, ok := sharded.Get(k5); ok || !matrixSameValue(v, zeroV) {
			t.Fatalf("missing Get = %v,%v, want zero,false", v, ok)
		}
		if sv, sok := single.Get(k5); sok || !matrixSameValue(sv, zeroV) {
			t.Fatalf("single missing Get = %v,%v", sv, sok)
		}
		assertMapMatrixState(t, "set/get", single, sharded)

		// GetOrInsert：命中返回现有值，未命中插入新值。
		sv, sok := single.GetOrInsert(k1, v3)
		dv, dok := sharded.GetOrInsert(k1, v3)
		if sok != dok || !matrixSameValue(sv, dv) || !matrixSameValue(dv, v0) {
			t.Fatalf("GetOrInsert existing single=%v,%v sharded=%v,%v", sv, sok, dv, dok)
		}
		sv, sok = single.GetOrInsert(k3, v2)
		dv, dok = sharded.GetOrInsert(k3, v2)
		if sok != dok || !matrixSameValue(sv, dv) || !matrixSameValue(dv, v2) {
			t.Fatalf("GetOrInsert new single=%v,%v sharded=%v,%v", sv, sok, dv, dok)
		}
		assertMapMatrixState(t, "get-or-insert", single, sharded)

		single.Insert(k4, v3)
		sharded.Insert(k4, v3)

		// CompareAndDelete：缺失、不匹配、匹配、重复删除。
		if single.CompareAndDelete(k5, v0) != sharded.CompareAndDelete(k5, v0) {
			t.Fatal("CompareAndDelete missing mismatch")
		}
		if single.CompareAndDelete(k0, v0) != sharded.CompareAndDelete(k0, v0) {
			t.Fatal("CompareAndDelete value mismatch")
		}
		svDel, dvDel := single.CompareAndDelete(k0, v1), sharded.CompareAndDelete(k0, v1)
		if !svDel || !dvDel {
			t.Fatalf("CompareAndDelete matching key single=%v sharded=%v, want true", svDel, dvDel)
		}
		svDel, dvDel = single.CompareAndDelete(k0, v1), sharded.CompareAndDelete(k0, v1)
		if svDel || dvDel {
			t.Fatalf("CompareAndDelete repeated single=%v sharded=%v, want false", svDel, dvDel)
		}
		assertMapMatrixState(t, "compare-and-delete", single, sharded)

		// Del：存在、重复、缺失。
		svDel, dvDel = single.Del(k1), sharded.Del(k1)
		if !svDel || !dvDel {
			t.Fatalf("Del existing single=%v sharded=%v, want true", svDel, dvDel)
		}
		svDel, dvDel = single.Del(k1), sharded.Del(k1)
		if svDel || dvDel {
			t.Fatalf("Del deleted single=%v sharded=%v, want false", svDel, dvDel)
		}
		svDel, dvDel = single.Del(k5), sharded.Del(k5)
		if svDel || dvDel {
			t.Fatalf("Del never-inserted single=%v sharded=%v, want false", svDel, dvDel)
		}
		assertMapMatrixState(t, "del", single, sharded)

		// 零值 value 与删除后重插。
		single.Set(k2, zeroV)
		sharded.Set(k2, zeroV)
		if v, ok := sharded.Get(k2); !ok || !matrixSameValue(v, zeroV) {
			t.Fatalf("Get stored zero = %v,%v", v, ok)
		}
		svDel, dvDel = single.CompareAndDelete(k2, zeroV), sharded.CompareAndDelete(k2, zeroV)
		if !svDel || !dvDel {
			t.Fatalf("CompareAndDelete stored zero single=%v sharded=%v", svDel, dvDel)
		}
		sIns, dIns := single.Insert(k2, v0), sharded.Insert(k2, v0)
		if !sIns || !dIns {
			t.Fatalf("Insert after delete single=%v sharded=%v, want true", sIns, dIns)
		}
		sIns, dIns = single.Insert(k0, v2), sharded.Insert(k0, v2)
		if !sIns || !dIns {
			t.Fatalf("reinsert deleted key single=%v sharded=%v, want true", sIns, dIns)
		}
		assertMapMatrixState(t, "zero/reinsert", single, sharded)

		// 缩小到 2 个条目，便于验证复用缓冲清理旧 len 范围。
		svDel, dvDel = single.Del(k0), sharded.Del(k0)
		if !svDel || !dvDel {
			t.Fatal("Del k0 failed")
		}
		svDel, dvDel = single.Del(k4), sharded.Del(k4)
		if !svDel || !dvDel {
			t.Fatal("Del k4 failed")
		}
		assertMapMatrixState(t, "shrunk", single, sharded)
		if got := sharded.Len(); got != 2 {
			t.Fatalf("shrunk Len=%d, want 2", got)
		}

		// SnapshotInto 缓冲复用与旧引用清理。
		makeStale := func() []MapEntry[K, V] {
			return []MapEntry[K, V]{
				{Key: k0, Value: v0},
				{Key: k1, Value: v1},
				{Key: k4, Value: v2},
				{Key: k5, Value: v3},
			}
		}
		singleStale := makeStale()
		shardedStale := makeStale()
		singleOut := single.SnapshotInto(singleStale)
		shardedOut := sharded.SnapshotInto(shardedStale)
		if len(singleOut) != 2 || len(shardedOut) != 2 {
			t.Fatalf("snapshot reuse len single=%d sharded=%d", len(singleOut), len(shardedOut))
		}
		if &singleOut[0] != &singleStale[0] {
			t.Fatal("single SnapshotInto did not reuse buffer")
		}
		if &shardedOut[0] != &shardedStale[0] {
			t.Fatal("sharded SnapshotInto did not reuse buffer")
		}
		for i := 2; i < len(shardedStale); i++ {
			if shardedStale[i].Key != zeroK || !matrixSameValue(shardedStale[i].Value, zeroV) {
				t.Fatalf("sharded stale entry not cleared at %d: %#v", i, shardedStale[i])
			}
		}
		if expanded := sharded.SnapshotInto(make([]MapEntry[K, V], 0, 1)); len(expanded) != 2 || cap(expanded) < 2 {
			t.Fatalf("expanded snapshot len=%d cap=%d", len(expanded), cap(expanded))
		}
		assertMapMatrixState(t, "snapshot reuse", single, sharded)

		// RangeInto/Range：nil fn、提前结束。
		nilFnSnap := sharded.RangeInto(shardedOut, nil)
		if len(nilFnSnap) != 2 {
			t.Fatalf("RangeInto nil fn len=%d, want 2", len(nilFnSnap))
		}
		visited := 0
		early := sharded.RangeInto(nil, func(K, V) bool {
			visited++
			return false
		})
		if visited != 1 || len(early) != 2 {
			t.Fatalf("RangeInto early stop visited=%d len=%d", visited, len(early))
		}
		rangeVisited := 0
		sharded.Range(func(K, V) bool {
			rangeVisited++
			return rangeVisited < 2
		})
		if rangeVisited != 2 {
			t.Fatalf("Range early stop visited=%d, want 2", rangeVisited)
		}

		// SnapshotTransform：转换结果与单分片一致、复用/清理、扩容。
		convert := func(k K, v V) string { return fmt.Sprintf("%v:%v", k, v) }
		singleConvStale := []string{"old0", "old1", "old2"}
		shardedConvStale := []string{"old0", "old1", "old2"}
		singleConv := SnapshotTransform(single, singleConvStale, convert)
		shardedConv := SnapshotTransform(sharded, shardedConvStale, convert)
		if len(singleConv) != 2 || len(shardedConv) != 2 {
			t.Fatalf("SnapshotTransform len single=%d sharded=%d", len(singleConv), len(shardedConv))
		}
		if &shardedConv[0] != &shardedConvStale[0] {
			t.Fatal("sharded SnapshotTransform did not reuse caller buffer")
		}
		if shardedConvStale[2] != "" {
			t.Fatalf("sharded SnapshotTransform retained stale value %q", shardedConvStale[2])
		}
		sortedSingle := slices.Clone(singleConv)
		sortedSharded := slices.Clone(shardedConv)
		slices.Sort(sortedSingle)
		slices.Sort(sortedSharded)
		if !slices.Equal(sortedSingle, sortedSharded) {
			t.Fatalf("SnapshotTransform mismatch single=%v sharded=%v", sortedSingle, sortedSharded)
		}
		expandedConv := SnapshotTransform(sharded, make([]string, 0, 1), convert)
		if len(expandedConv) != 2 || cap(expandedConv) < 2 {
			t.Fatalf("SnapshotTransform expansion len=%d cap=%d", len(expandedConv), cap(expandedConv))
		}

		// 回调在锁外执行并允许修改 Map（与遍历顺序无关的 Set）。
		sharded.RangeInto(nil, func(k K, _ V) bool {
			sharded.Set(k, v0)
			return true
		})
		single.RangeInto(nil, func(k K, _ V) bool {
			single.Set(k, v0)
			return true
		})
		assertMapMatrixState(t, "reentrant range set", single, sharded)

		// String 输出与插入顺序无关，且与单分片格式一致。
		ordA := NewShardedMap[K, V](shards)
		ordB := NewShardedMap[K, V](shards)
		base := NewMap[K, V]()
		for i := 0; i < 4; i++ {
			ordA.Set(keys[i], vals[i%len(vals)])
			base.Set(keys[i], vals[i%len(vals)])
		}
		for i := 3; i >= 0; i-- {
			ordB.Set(keys[i], vals[i%len(vals)])
		}
		if ordA.String() != ordB.String() {
			t.Fatalf("sharded String depends on insertion order: %q vs %q", ordA.String(), ordB.String())
		}
		if ordA.String() != base.String() {
			t.Fatalf("sharded String=%q, single String=%q", ordA.String(), base.String())
		}
	})
}

func TestShardedMapMatrixSemanticsKeyTypes(t *testing.T) {
	ptrA := &matrixStructKey{A: 1, B: "p"}
	ptrB := &matrixStructKey{A: 2, B: "q"}
	anyPtrA := &matrixStructKey{A: 3, B: "r"}
	anyPtrB := &matrixStructKey{A: 4, B: "s"}

	type keyCase struct {
		name string
		run  func(t *testing.T, shards int)
	}
	keysInt := []int{-2, -1, 0, 1, 2, 3, 5, 42}
	keysString := []string{"", "a", "b", "c", "long-key-value", "x", "zz"}
	keysStruct := []matrixStructKey{
		{A: 1, B: "a"}, {A: 2, B: "b"}, {A: 1, B: "b"},
		{A: 0, B: ""}, {A: -1, B: "z"}, {A: 3, B: "c"},
		{A: 4, B: "d"}, {A: 5, B: "e"},
	}
	keysPtr := []*matrixStructKey{
		ptrA, ptrB,
		{A: 5, B: "p"}, {A: 6, B: "q"},
		{A: 7, B: "r"}, {A: 8, B: "s"},
		{A: 9, B: "t"}, {A: 10, B: "u"},
	}
	keysAny := []any{
		int(1), int(-1), "a", "",
		matrixStructKey{A: 1, B: "a"}, matrixStructKey{A: 2, B: "b"},
		anyPtrA, anyPtrB,
	}
	vals := []string{"v0", "v1", "v2", "v3"}

	cases := []keyCase{
		{"int", func(t *testing.T, shards int) {
			runShardedMatrixSemantics(t, shards, keysInt, vals)
		}},
		{"string", func(t *testing.T, shards int) {
			runShardedMatrixSemantics(t, shards, keysString, vals)
		}},
		{"struct", func(t *testing.T, shards int) {
			runShardedMatrixSemantics(t, shards, keysStruct, vals)
		}},
		{"pointer", func(t *testing.T, shards int) {
			runShardedMatrixSemantics(t, shards, keysPtr, vals)
		}},
		{"any", func(t *testing.T, shards int) {
			runShardedMatrixSemantics(t, shards, keysAny, vals)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, shards := range matrixShardCounts {
				tc.run(t, shards)
			}
		})
	}
}

func runNilZeroMatrix[K comparable, V any](t *testing.T, keys []K, vals []V) {
	t.Helper()
	if len(keys) < 3 || len(vals) < 3 {
		t.Fatalf("nil/zero matrix requires 3 keys and 3 values")
	}
	var zeroK K
	var zeroV V

	var nilMap *Map[K, V]
	if nilMap.ShardCount() != 0 {
		t.Fatalf("nil ShardCount=%d, want 0", nilMap.ShardCount())
	}
	if nilMap.Insert(keys[0], vals[0]) {
		t.Fatal("nil Insert should be false")
	}
	nilMap.Set(keys[0], vals[0])
	if v, ok := nilMap.Get(keys[0]); ok || !matrixSameValue(v, zeroV) {
		t.Fatalf("nil Get=%v,%v", v, ok)
	}
	if v, loaded := nilMap.GetOrInsert(keys[0], vals[0]); loaded || !matrixSameValue(v, zeroV) {
		t.Fatalf("nil GetOrInsert=%v,%v", v, loaded)
	}
	if nilMap.Del(keys[0]) {
		t.Fatal("nil Del should be false")
	}
	if nilMap.CompareAndDelete(keys[0], vals[0]) {
		t.Fatal("nil CompareAndDelete should be false")
	}
	if nilMap.Len() != 0 {
		t.Fatalf("nil Len=%d, want 0", nilMap.Len())
	}
	if nilMap.String() != "{}" {
		t.Fatalf("nil String=%q, want {}", nilMap.String())
	}
	called := false
	nilMap.Range(func(K, V) bool {
		called = true
		return true
	})
	if called {
		t.Fatal("nil Range should not call callback")
	}
	nilStale := []MapEntry[K, V]{
		{Key: keys[0], Value: vals[0]},
		{Key: keys[1], Value: vals[1]},
	}
	if got := nilMap.SnapshotInto(nilStale); len(got) != 0 {
		t.Fatalf("nil SnapshotInto len=%d, want 0", len(got))
	}
	for i := range nilStale {
		if nilStale[i].Key != zeroK || !matrixSameValue(nilStale[i].Value, zeroV) {
			t.Fatalf("nil SnapshotInto retained stale entry %d: %#v", i, nilStale[i])
		}
	}
	nilRangeStale := []MapEntry[K, V]{{Key: keys[0], Value: vals[0]}}
	called = false
	if got := nilMap.RangeInto(nilRangeStale, func(K, V) bool {
		called = true
		return true
	}); len(got) != 0 || called {
		t.Fatalf("nil RangeInto len=%d called=%v", len(got), called)
	}
	if nilRangeStale[0].Key != zeroK || !matrixSameValue(nilRangeStale[0].Value, zeroV) {
		t.Fatalf("nil RangeInto retained stale entry: %#v", nilRangeStale[0])
	}
	nilConvStale := []string{"old0", "old1"}
	if got := SnapshotTransform[K, V, string](nilMap, nilConvStale, func(K, V) string { return "x" }); len(got) != 0 {
		t.Fatalf("nil SnapshotTransform len=%d, want 0", len(got))
	}
	if nilConvStale[0] != "" || nilConvStale[1] != "" {
		t.Fatalf("nil SnapshotTransform retained stale entries: %#v", nilConvStale)
	}

	var zeroMap Map[K, V]
	if zeroMap.ShardCount() != 1 {
		t.Fatalf("zero ShardCount=%d, want 1", zeroMap.ShardCount())
	}
	if zeroMap.Len() != 0 || zeroMap.String() != "map[]" {
		t.Fatalf("zero Len=%d String=%q", zeroMap.Len(), zeroMap.String())
	}
	if !zeroMap.Insert(keys[0], vals[0]) || zeroMap.Insert(keys[0], vals[1]) {
		t.Fatal("zero Insert semantics mismatch")
	}
	zeroMap.Set(keys[1], vals[1])
	if v, ok := zeroMap.Get(keys[0]); !ok || !matrixSameValue(v, vals[0]) {
		t.Fatalf("zero Get=%v,%v", v, ok)
	}
	if v, loaded := zeroMap.GetOrInsert(keys[1], vals[2]); !loaded || !matrixSameValue(v, vals[1]) {
		t.Fatalf("zero GetOrInsert existing=%v,%v", v, loaded)
	}
	if v, loaded := zeroMap.GetOrInsert(keys[2], vals[2]); loaded || !matrixSameValue(v, vals[2]) {
		t.Fatalf("zero GetOrInsert new=%v,%v", v, loaded)
	}
	if !zeroMap.CompareAndDelete(keys[0], vals[0]) {
		t.Fatal("zero CompareAndDelete failed")
	}
	if !zeroMap.Del(keys[1]) {
		t.Fatal("zero Del failed")
	}
	if zeroMap.Len() != 1 {
		t.Fatalf("zero Len=%d, want 1", zeroMap.Len())
	}
	if got := zeroMap.SnapshotInto(nil); got == nil || len(got) != 1 {
		t.Fatalf("zero SnapshotInto=%#v, want non-nil len 1", got)
	}
	zeroStale := []MapEntry[K, V]{
		{Key: keys[0], Value: vals[0]},
		{Key: keys[1], Value: vals[1]},
	}
	zeroOut := zeroMap.SnapshotInto(zeroStale)
	if len(zeroOut) != 1 || &zeroOut[0] != &zeroStale[0] {
		t.Fatalf("zero SnapshotInto reuse len=%d", len(zeroOut))
	}
	if zeroStale[1].Key != zeroK || !matrixSameValue(zeroStale[1].Value, zeroV) {
		t.Fatalf("zero SnapshotInto retained stale entry: %#v", zeroStale[1])
	}
	if got := zeroMap.RangeInto(nil, nil); len(got) != 1 {
		t.Fatalf("zero RangeInto len=%d, want 1", len(got))
	}
	if !zeroMap.Del(keys[2]) || zeroMap.Len() != 0 {
		t.Fatal("zero final Del failed")
	}
}

func TestShardedMapMatrixNilAndZero(t *testing.T) {
	ptrA := &matrixStructKey{A: 1}
	ptrB := &matrixStructKey{A: 2}
	keysInt := []int{1, 2, 3}
	keysString := []string{"a", "b", "c"}
	keysStruct := []matrixStructKey{{A: 1}, {A: 2}, {A: 3}}
	keysPtr := []*matrixStructKey{ptrA, ptrB, {A: 3}}
	keysAny := []any{int(1), "a", matrixStructKey{A: 1}}
	vals := []string{"v0", "v1", "v2"}

	t.Run("int", func(t *testing.T) {
		runNilZeroMatrix(t, keysInt, vals)
	})
	t.Run("string", func(t *testing.T) {
		runNilZeroMatrix(t, keysString, vals)
	})
	t.Run("struct", func(t *testing.T) {
		runNilZeroMatrix(t, keysStruct, vals)
	})
	t.Run("pointer", func(t *testing.T) {
		runNilZeroMatrix(t, keysPtr, vals)
	})
	t.Run("any", func(t *testing.T) {
		runNilZeroMatrix(t, keysAny, vals)
	})
}

func TestShardedMapMatrixCompareAndDeleteAnyValues(t *testing.T) {
	type anyBox struct{ Value any }
	for _, shards := range matrixShardCounts {
		t.Run(fmt.Sprintf("shards=%d", shards), func(t *testing.T) {
			m := NewShardedMap[int, any](shards)
			if m.CompareAndDelete(1, 1) {
				t.Fatal("missing key should not delete")
			}
			m.Set(1, int(42))
			if m.CompareAndDelete(1, "42") || m.CompareAndDelete(1, int64(42)) {
				t.Fatal("different dynamic types should not match")
			}
			if !m.CompareAndDelete(1, 42) {
				t.Fatal("equal comparable dynamic value should match")
			}
			if _, ok := m.Get(1); ok {
				t.Fatal("matched key still present")
			}

			m.Set(2, []int{1, 2})
			if m.CompareAndDelete(2, []int{1, 2}) {
				t.Fatal("incomparable slice should not match")
			}
			if _, ok := m.Get(2); !ok {
				t.Fatal("incomparable slice match deleted key")
			}
			m.Set(3, map[string]int{"a": 1})
			if m.CompareAndDelete(3, map[string]int{"a": 1}) {
				t.Fatal("incomparable map should not match")
			}
			m.Set(4, func() {})
			if m.CompareAndDelete(4, func() {}) {
				t.Fatal("incomparable func should not match")
			}

			m.Set(5, nil)
			if m.CompareAndDelete(5, 1) {
				t.Fatal("nil stored value matched non-nil expected")
			}
			if !m.CompareAndDelete(5, nil) {
				t.Fatal("nil stored value should match nil expected")
			}
			m.Set(6, "x")
			if m.CompareAndDelete(6, nil) {
				t.Fatal("non-nil stored value matched nil expected")
			}
			if !m.CompareAndDelete(6, "x") {
				t.Fatal("equal string value should match")
			}

			bm := NewShardedMap[int, anyBox](shards)
			bm.Set(1, anyBox{Value: []int{1, 2}})
			if bm.CompareAndDelete(1, anyBox{Value: []int{1, 2}}) {
				t.Fatal("nested incomparable value should not match")
			}
			if _, ok := bm.Get(1); !ok {
				t.Fatal("nested incomparable mismatch deleted key")
			}
			bm.Set(2, anyBox{Value: 7})
			if !bm.CompareAndDelete(2, anyBox{Value: 7}) {
				t.Fatal("comparable nested box should match")
			}
			if _, ok := bm.Get(2); ok {
				t.Fatal("matched nested box still present")
			}
		})
	}
}

func TestShardedMapMatrixConcurrentSnapshotConsistency(t *testing.T) {
	const (
		keys      = 32
		goroutine = 4
		rounds    = 60
	)
	for _, shards := range matrixShardCounts {
		t.Run(fmt.Sprintf("shards=%d", shards), func(t *testing.T) {
			m := NewShardedMap[int, int](shards)
			for i := 0; i < keys; i++ {
				m.Set(i, i)
			}
			var wg sync.WaitGroup
			for g := 0; g < goroutine; g++ {
				wg.Add(1)
				go func(base int) {
					defer wg.Done()
					var buf []MapEntry[int, int]
					for r := 0; r < rounds; r++ {
						k := (base*7 + r) % keys
						m.Set(k, r)
						m.GetOrInsert(k, r)
						_, _ = m.Get(k)
						_ = m.Len()
						if r%2 == 0 {
							m.CompareAndDelete(k, r)
						} else if m.Del(k) {
							m.Set(k, r)
						}

						buf = m.SnapshotInto(buf)
						seen := make(map[int]struct{}, len(buf))
						for _, e := range buf {
							if _, dup := seen[e.Key]; dup {
								t.Errorf("duplicate key %d in sharded snapshot", e.Key)
								return
							}
							seen[e.Key] = struct{}{}
						}
						rangeSnap := m.RangeInto(nil, func(k, v int) bool {
							return v >= 0
						})
						rangeSeen := make(map[int]struct{}, len(rangeSnap))
						for _, e := range rangeSnap {
							if _, dup := rangeSeen[e.Key]; dup {
								t.Errorf("duplicate key %d in sharded RangeInto snapshot", e.Key)
								return
							}
							rangeSeen[e.Key] = struct{}{}
						}
						if len(rangeSeen) > keys {
							t.Errorf("RangeInto snapshot len=%d exceeds key space %d", len(rangeSeen), keys)
							return
						}
					}
				}(g)
			}
			wg.Wait()
			snap := m.SnapshotInto(nil)
			if got, want := m.Len(), len(snap); got != want {
				t.Fatalf("final Len=%d, snapshot len=%d", got, want)
			}
		})
	}
}

func shardedSnapshotContainsValue[K comparable, V any](buf []MapEntry[K, V], key K, value V) bool {
	for _, e := range buf {
		if e.Key == key && matrixSameValue(e.Value, value) {
			return true
		}
	}
	return false
}

func TestShardedMapMatrixSnapshotOldReferenceGCReclaimable(t *testing.T) {
	type shardGCValue struct{ payload [512]byte }
	for _, shards := range []int{2, 8, 16, 64} {
		t.Run(fmt.Sprintf("shards=%d", shards), func(t *testing.T) {
			m := NewShardedMap[int, *shardGCValue](shards)
			v := &shardGCValue{}
			w := weak.Make(v)
			for k := 0; k < 8; k++ {
				m.Set(k, v)
			}
			buf := m.SnapshotInto(make([]MapEntry[int, *shardGCValue], 0, 8))
			if len(buf) != 8 {
				t.Fatalf("snapshot len=%d, want 8", len(buf))
			}
			for k := 0; k < 8; k++ {
				if !shardedSnapshotContainsValue(buf, k, v) {
					t.Fatalf("snapshot missing key %d value", k)
				}
			}
			for k := 0; k < 8; k++ {
				if !m.Del(k) {
					t.Fatalf("Del(%d) failed", k)
				}
			}
			// 复用同一 buf 快照空 Map，必须清除旧 len 可见范围内的全部旧引用。
			buf = m.SnapshotInto(buf)
			if len(buf) != 0 {
				t.Fatalf("empty snapshot len=%d, want 0", len(buf))
			}
			v = nil
			for i := 0; i < 20 && w.Value() != nil; i++ {
				runtime.GC()
				runtime.Gosched()
			}
			if w.Value() != nil {
				t.Fatal("sharded snapshot buffer retained old value after reuse cleanup")
			}
			runtime.KeepAlive(buf)
			runtime.KeepAlive(m)
		})
	}
}
