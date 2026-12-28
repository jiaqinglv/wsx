package ws

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestSupportConfigStrictJSON(t *testing.T) {
	dir := t.TempDir()

	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	if _, err := LoadConfig(write("unknown.json", `{"addr":"127.0.0.1:0","typo_field":1}`)); err == nil {
		t.Fatal("LoadConfig should reject unknown field")
	}
	if _, err := LoadConfig(write("trailing-object.json", `{"addr":"127.0.0.1:0"}{"addr":"x"}`)); err == nil {
		t.Fatal("LoadConfig should reject trailing JSON object")
	}
	if _, err := LoadConfig(write("trailing-token.json", `{"addr":"127.0.0.1:0"} 123`)); err == nil {
		t.Fatal("LoadConfig should reject trailing JSON token")
	}
	if _, err := LoadConfig(write("trailing-garbage.json", `{"addr":"127.0.0.1:0"} garbage`)); err == nil {
		t.Fatal("LoadConfig should reject trailing garbage")
	}
	if _, err := LoadConfig(write("empty.json", ``)); err == nil {
		t.Fatal("LoadConfig should reject empty file")
	}
	if _, err := LoadConfig(write("negative-auth-timeout.json", `{"addr":"x","auth_timeout_seconds":-1}`)); err == nil {
		t.Fatal("LoadConfig should reject negative auth_timeout_seconds")
	}
	if _, err := LoadConfig(write("invalid-server-id.json", `{"addr":"x","id":1024}`)); err == nil {
		t.Fatal("LoadConfig should reject out-of-range id")
	}

	loaded, err := LoadConfig(write("valid-new-fields.json", `{
		"addr":"127.0.0.1:0",
		"id":1023,
		"default_accept_auth":true,
		"auth_timeout_seconds":15,
		"max_connections":5,
		"max_queued_bytes":1024
	}`))
	if err != nil {
		t.Fatalf("LoadConfig valid new fields: %v", err)
	}
	if !loaded.DefaultAcceptAuth || loaded.AuthTimeoutSeconds != 15 ||
		loaded.MaxConnections != 5 || loaded.MaxQueuedBytes != 1024 || loaded.ServerID != 1023 {
		t.Fatalf("unexpected loaded config: %+v", loaded)
	}
}

func TestSupportErrorSentinels(t *testing.T) {
	sentinels := []error{
		ErrAlreadyAuthenticated,
		ErrQueuedBytesExceeded,
		ErrConnectionLimit,
	}
	for _, sentinel := range sentinels {
		if sentinel == nil || sentinel.Error() == "" {
			t.Fatalf("sentinel error should be non-empty: %v", sentinel)
		}
		wrapped := NewError(ErrorCategoryServer, 1, "wrapped", sentinel)
		if !errors.Is(wrapped, sentinel) {
			t.Fatalf("errors.Is failed for %v", sentinel)
		}
	}
}

func TestSupportRouterNewAndNilHandler(t *testing.T) {
	r := NewBinaryRouter()
	if r.Len() != 0 || r.Snapshot() == nil {
		t.Fatal("NewBinaryRouter should initialize events map")
	}
	if err := r.Emit(1, nil, nil); !errors.Is(err, ErrEventNotFound) {
		t.Fatalf("empty router Emit err = %v, want ErrEventNotFound", err)
	}
	r.Use(1, func(c *Client, message *[]byte) error { return nil })
	if err := r.Emit(1, nil, nil); err != nil {
		t.Fatalf("registered handler Emit: %v", err)
	}
	if got, ok := r.Get(1); !ok || got == nil {
		t.Fatal("Get should return registered handler")
	}
	visited := 0
	r.Range(func(uint32, BinaryFn) bool { visited++; return true })
	if visited != 1 {
		t.Fatalf("Range visited=%d, want 1", visited)
	}
	r.Use(1, nil)
	if err := r.Emit(1, nil, nil); !errors.Is(err, ErrEventNotFound) {
		t.Fatalf("nil handler should be removed, Emit err = %v", err)
	}

	// nil event on zero-value router should also be safe.
	zero := &BinaryRouter{}
	zero.Use(2, nil)
	if zero.table != nil {
		t.Fatal("nil handler should not initialize router table")
	}
	if len(zero.Snapshot()) != 0 {
		t.Fatalf("zero router snapshot should be empty")
	}
}

func TestSupportTransportConcurrentOperation(t *testing.T) {
	tr := newTransport("", "initial", nil, nil, nil, "")
	ctx := NewServerContext(context.Background(), tr)

	const workers = 8
	const iterations = 100
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				SetOperation(ctx, "op")
				if got := tr.Operation(); got != "op" && got != "initial" {
					t.Errorf("unexpected operation %q", got)
				}
			}
		}()
	}
	wg.Wait()
	if got := tr.Operation(); got != "op" {
		t.Fatalf("final operation = %q, want op", got)
	}
}
