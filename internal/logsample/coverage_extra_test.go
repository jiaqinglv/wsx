package logsample

import (
	"log/slog"
	"testing"
	"time"
)

func TestCoverageSecurityRecordBoolAttr(t *testing.T) {
	r := slog.NewRecord(time.Time{}, slog.LevelInfo, "plain", 0)
	r.AddAttrs(slog.Bool("security", true))
	if !isSecurityRecord(r) {
		t.Fatal("security=true attr should mark record as security record")
	}
	r2 := slog.NewRecord(time.Time{}, slog.LevelInfo, "plain", 0)
	r2.AddAttrs(slog.Bool("security", false))
	if isSecurityRecord(r2) {
		t.Fatal("security=false attr should not mark record as security record")
	}
}

// TestAllowSlowRecheckExistingKey 确定性覆盖 allowSlow 在获取全部分片锁后
// 重检到键已被其他 goroutine 插入的分支（并发 Handle 新键时的竞争路径），
// 避免仅依赖并发调度导致逐包 100% 覆盖率门禁偶发缺失。
func TestAllowSlowRecheckExistingKey(t *testing.T) {
	cfg := normalize(Config{
		First:  1,
		Period: time.Hour,
		Clock:  benchFixedClock{},
	})
	key := recordKey{level: slog.LevelInfo, message: "recheck"}
	s := &sampleState{}
	if !s.allowSlow(key, cfg, time.Unix(1700000000, 0), false) {
		t.Fatal("first allowSlow for new key should forward")
	}
	if s.allowSlow(key, cfg, time.Time{}, true) {
		t.Fatal("second allowSlow should recheck existing key and drop")
	}
	st := s.shards[sampleShardIndex(key)].entries[key]
	if st == nil || st.count != 1 {
		t.Fatalf("rechecked key state = %+v, want count=1", st)
	}
}
