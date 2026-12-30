package goleakutil_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiaqinglv/wsx/internal/goleakutil"
)

func TestGoleakBaselineOptions(t *testing.T) {
	opts := goleakutil.BaselineOptions()
	if len(opts) == 0 {
		t.Fatal("BaselineOptions returned no options")
	}
	if len(opts) != len(goleakutil.BaselineOptions()) {
		t.Fatal("BaselineOptions length is not stable")
	}
}

func TestGoleakVerifyNoneClean(t *testing.T) {
	goleakutil.VerifyNone(t)
}

type fakeTestingT struct {
	errors []string
}

func (f *fakeTestingT) Error(args ...interface{}) {
	parts := make([]string, 0, len(args))
	for _, arg := range args {
		parts = append(parts, strings.TrimSpace(argString(arg)))
	}
	f.errors = append(f.errors, strings.Join(parts, " "))
}

func argString(arg interface{}) string {
	if err, ok := arg.(error); ok {
		return err.Error()
	}
	if s, ok := arg.(string); ok {
		return s
	}
	return "non-string error argument"
}

func TestGoleakVerifyNoneDetectsLeakAndDumpsProfiles(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(goleakutil.PProfDirEnv, dir)

	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		close(started)
		<-release
	}()
	<-started

	fake := &fakeTestingT{}
	goleakutil.VerifyNone(fake)
	close(release)
	<-done

	if len(fake.errors) == 0 {
		t.Fatal("VerifyNone did not report the intentional goroutine leak")
	}
	for _, name := range []string{"goroutine.pprof", "heap.pprof"} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("expected pprof dump %s: %v", name, err)
		}
		if info.Size() == 0 {
			t.Fatalf("pprof dump %s is empty", name)
		}
	}
}

func TestGoleakDumpProfilesEmptyDir(_ *testing.T) {
	goleakutil.DumpProfiles("")
}

func TestGoleakDumpProfilesMkdirError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	goleakutil.DumpProfiles(path)
}

func TestGoleakDumpProfilesCreateError(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "goroutine.pprof"), 0o755); err != nil {
		t.Fatal(err)
	}
	goleakutil.DumpProfiles(dir)
	info, err := os.Stat(filepath.Join(dir, "heap.pprof"))
	if err != nil {
		t.Fatalf("expected heap.pprof: %v", err)
	}
	if info.Size() == 0 {
		t.Fatal("heap.pprof is empty")
	}
}
