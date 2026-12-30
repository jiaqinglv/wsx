// Package goleakutil centralizes goroutine leak verification for tests.
//
// It wraps go.uber.org/goleak with a narrow baseline of known background
// workers (idle ants workers and the clientstate report queue worker) and
// can dump goroutine/heap pprof files when a leak check fails. Callers should
// use VerifyNone explicitly in targeted Stop/Close/broadcast/reconnect/pool
// lifecycle tests instead of installing a global TestMain check.
package goleakutil

import (
	"os"
	"path/filepath"
	"runtime/pprof"

	"go.uber.org/goleak"
)

// PProfDirEnv is the environment variable that enables failure-time pprof
// dumps. When set, VerifyNone writes goroutine.pprof and heap.pprof to that
// directory before reporting a leak to the test.
const PProfDirEnv = "WS_PPROF_DIR"

// baselineTopFunctions lists the only background goroutines ignored by
// default:
//   - idle ants worker goroutines (kept alive by ants' pool until expiry or
//     Release, and harmless after a pool has been closed)
//   - the clientstate report queue worker, which may be restarted for late
//     error delivery and is not tied to connection lifecycle
//
// Everything else, including connect session workers and pool purge
// goroutines, must exit and is intentionally not ignored.
var baselineTopFunctions = []string{
	"github.com/panjf2000/ants/v2.(*goWorker).run.func1",
	"github.com/panjf2000/ants/v2.(*goWorkerWithFunc).run.func1",
	"github.com/jiaqinglv/wsx/internal/clientstate.(*ReportQueue[...]).loop",
}

// BaselineOptions returns a fresh slice containing the shared leak-check
// ignore options. The slice is owned by the caller and may be appended to.
func BaselineOptions() []goleak.Option {
	opts := make([]goleak.Option, 0, len(baselineTopFunctions))
	for _, fn := range baselineTopFunctions {
		opts = append(opts, goleak.IgnoreTopFunction(fn))
	}
	return opts
}

// VerifyNone checks that no unexpected goroutines are running after the
// current test work has finished. It applies the shared baseline options plus
// any caller-provided extra options. On failure it dumps goroutine/heap pprof
// files when PProfDirEnv is set, then reports the leak through t.
func VerifyNone(t goleak.TestingT, extra ...goleak.Option) {
	opts := BaselineOptions()
	opts = append(opts, extra...)
	goleak.VerifyNone(&errorIntercept{TestingT: t, dumpDir: os.Getenv(PProfDirEnv)}, opts...)
}

// errorIntercept 包装 TestingT 以捕获 goleak 的失败输出。
type errorIntercept struct {
	goleak.TestingT
	dumpDir string
	dumped  bool
}

// Helper 透传测试 Helper 标记，避免泄漏校验失败定位到包装层。
func (w *errorIntercept) Helper() {
	if h, ok := w.TestingT.(interface{ Helper() }); ok {
		h.Helper()
	}
}

// Error 在首次失败时导出 pprof 后透传测试错误输出。
func (w *errorIntercept) Error(args ...interface{}) {
	if !w.dumped {
		w.dumped = true
		DumpProfiles(w.dumpDir)
	}
	w.TestingT.Error(args...)
}

// DumpProfiles writes goroutine and heap pprof profiles into dir. It is a
// no-op for an empty dir and best-effort when individual writes fail.
func DumpProfiles(dir string) {
	if dir == "" {
		return
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return
	}
	for _, name := range []string{"goroutine", "heap"} {
		f, err := os.Create(filepath.Join(dir, name+".pprof"))
		if err != nil {
			continue
		}
		_ = pprof.Lookup(name).WriteTo(f, 0)
		_ = f.Close()
	}
}
