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
