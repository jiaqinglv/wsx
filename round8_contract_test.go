package ws_test

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"strings"
	"testing"

	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
	"github.com/jiaqinglv/wsx/internal/pkg/pool"
)

// readContractReadme locates README.md relative to this source file so the
// contract checks do not depend on the test working directory.
func readContractReadme(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed to locate contract test source file")
	}
	path := filepath.Join(filepath.Dir(file), "README.md")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read README.md at %s: %v", path, err)
	}
	return string(data)
}

// containsDocumentedField reports whether token is referenced either as a
// backticked identifier or as a Markdown config table cell (| token |).
func containsDocumentedField(doc, token string) bool {
	return strings.Contains(doc, "`"+token+"`") || strings.Contains(doc, "| "+token+" |")
}

// containsIdentifier reports whether token occurs as a standalone identifier
// (so "Size" does not match inside "ErrorNotifyQueueSize").
func containsIdentifier(doc, token string) bool {
	pattern := `(^|[^A-Za-z0-9_])` + regexp.QuoteMeta(token) + `($|[^A-Za-z0-9_])`
	return regexp.MustCompile(pattern).MatchString(doc)
}

// readContractSection extracts the markdown section under heading, stopping at
// the next heading of level heading's level or higher.
func readContractSection(t *testing.T, doc, heading string) string {
	t.Helper()
	start := strings.Index(doc, heading)
	if start < 0 {
		t.Fatalf("README.md missing section heading %q", heading)
	}
	section := doc[start+len(heading):]
	for _, sep := range []string{"\n#### ", "\n### ", "\n## "} {
		if idx := strings.Index(section, sep); idx >= 0 {
			section = section[:idx]
		}
	}
	return section
}

func TestRound8ContractWSConfigDocumentedInREADME(t *testing.T) {
	doc := readContractReadme(t)
	section := readContractSection(t, doc, "### 配置参数说明")

	typ := reflect.TypeOf(ws.WSConfig{})
	seen := make(map[string]string, typ.NumField())
	var problems []string
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if field.PkgPath != "" {
			continue // unexported implementation field
		}
		tag := field.Tag.Get("json")
		name, _, _ := strings.Cut(tag, ",")
		if name == "" || name == "-" {
			problems = append(problems, fmt.Sprintf("%s: missing or ignored json tag %q", field.Name, tag))
			continue
		}
		if prev, dup := seen[name]; dup {
			problems = append(problems, fmt.Sprintf("%s: duplicate json tag %q (also used by %s)", field.Name, name, prev))
			continue
		}
		seen[name] = field.Name
		if !containsDocumentedField(section, name) {
			problems = append(problems, fmt.Sprintf("%s: field json %q not documented in README config section (expected `%s` or | %s |)", field.Name, name, name, name))
		}
	}
	if len(problems) > 0 {
		t.Fatalf("WSConfig/README contract violations:\n  %s", strings.Join(problems, "\n  "))
	}
}

func TestRound8ContractStatsDocumentedInREADME(t *testing.T) {
	doc := readContractReadme(t)
	types := []struct {
		name string
		typ  reflect.Type
	}{
		{name: "ServerStats", typ: reflect.TypeOf(ws.ServerStats{})},
		{name: "ClientStats", typ: reflect.TypeOf(ws.ClientStats{})},
		{name: "SendQueueStats", typ: reflect.TypeOf(connect.SendQueueStats{})},
	}
	for _, tt := range types {
		t.Run(tt.name, func(t *testing.T) {
			var missing []string
			for i := 0; i < tt.typ.NumField(); i++ {
				field := tt.typ.Field(i)
				if field.PkgPath != "" {
					continue
				}
				if !containsDocumentedField(doc, field.Name) {
					missing = append(missing, field.Name)
				}
			}
			if len(missing) > 0 {
				t.Fatalf("%s exported fields missing from README.md (expected `Field` mention): %s",
					tt.name, strings.Join(missing, ", "))
			}
		})
	}
}

// poolStatsJSONContract explicitly lists the frozen pool.Stats fields and
// their JSON tags so accidental field/tag drift is caught by the contract test.
var poolStatsJSONContract = map[string]string{
	"Cap":               "cap",
	"Active":            "active",
	"Waiting":           "waiting",
	"RetryWaiting":      "retry_waiting",
	"Running":           "running",
	"OverloadRetry":     "overload_retry",
	"OverloadReject":    "overload_reject",
	"Release":           "release",
	"Closed":            "closed",
	"AdmitWaitCount":    "admit_wait_count",
	"AdmitWaitNanos":    "admit_wait_nanos",
	"AdmitWaitMaxNanos": "admit_wait_max_nanos",
	"RetryWaitCount":    "retry_wait_count",
	"RetryWaitNanos":    "retry_wait_nanos",
	"RetryWaitMaxNanos": "retry_wait_max_nanos",
	"AdmitWaitCanceled": "admit_wait_canceled",
	"AdmitWaitTimeout":  "admit_wait_timeout",
	"AdmitWaitClosed":   "admit_wait_closed",
	"RetryWaitCanceled": "retry_wait_canceled",
	"RetryWaitTimeout":  "retry_wait_timeout",
	"RetryWaitClosed":   "retry_wait_closed",
	"SelfCallDetected":  "self_call_detected",
	"LockAcquireCount":  "lock_acquire_count",
	"LockWaitCount":     "lock_wait_count",
	"LockWaitNanos":     "lock_wait_nanos",
	"LockWaitMaxNanos":  "lock_wait_max_nanos",
}

func TestRound8ContractPoolStatsJSONAndReadme(t *testing.T) {
	doc := readContractReadme(t)
	typ := reflect.TypeOf(pool.Stats{})

	var problems []string
	seen := make(map[string]string, typ.NumField())
	found := make(map[string]bool, typ.NumField())
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if field.PkgPath != "" {
			continue // unexported implementation field
		}
		found[field.Name] = true
		wantJSON, ok := poolStatsJSONContract[field.Name]
		if !ok {
			problems = append(problems, fmt.Sprintf("%s: exported field not in explicit pool.Stats contract whitelist", field.Name))
			continue
		}
		tag := field.Tag.Get("json")
		name, _, _ := strings.Cut(tag, ",")
		if name != wantJSON {
			problems = append(problems, fmt.Sprintf("%s: json tag name %q, want %q", field.Name, name, wantJSON))
		}
		if prev, dup := seen[name]; dup && name != "" {
			problems = append(problems, fmt.Sprintf("%s: duplicate json tag %q (also used by %s)", field.Name, name, prev))
		}
		seen[name] = field.Name
		if !containsDocumentedField(doc, field.Name) && !containsDocumentedField(doc, name) {
			problems = append(problems, fmt.Sprintf("%s: field not documented in README.md (expected `%s` or | %s |)", field.Name, field.Name, name))
		}
	}
	for name := range poolStatsJSONContract {
		if !found[name] {
			problems = append(problems, fmt.Sprintf("missing frozen pool.Stats field %s", name))
		}
	}
	if len(problems) > 0 {
		t.Fatalf("pool.Stats JSON/README contract violations:\n  %s", strings.Join(problems, "\n  "))
	}
}

// sendQueueConfigJSONContract explicitly lists the frozen SendQueueConfig
// fields and their JSON tags. "-" marks the explicit non-JSON callback
// whitelist entry (OnAsyncSendError is not serialized but must still be
// documented in README).
var sendQueueConfigJSONContract = map[string]string{
	"Enabled":              "enabled",
	"Size":                 "size",
	"MaxQueuedBytes":       "max_queued_bytes",
	"WriteTimeout":         "write_timeout",
	"CloseDrainTimeout":    "close_drain_timeout",
	"FullPolicy":           "full_policy",
	"WaitTimeout":          "wait_timeout",
	"ErrorNotifyQueueSize": "error_notify_queue_size",
	"MaxWaiters":           "max_waiters",
	"MaxWaiterBytes":       "max_waiter_bytes",
	"OnAsyncSendError":     "-",
}

var sendQueueConfigNonJSONWhitelist = map[string]bool{
	"OnAsyncSendError": true,
}

func TestRound8ContractSendQueueConfigJSONAndReadme(t *testing.T) {
	doc := readContractReadme(t)
	section := readContractSection(t, doc, "#### connect 可选异步发送队列（SendQueueConfig，默认关闭）")
	typ := reflect.TypeOf(connect.SendQueueConfig{})

	var problems []string
	seen := make(map[string]string, typ.NumField())
	found := make(map[string]bool, typ.NumField())
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if field.PkgPath != "" {
			continue // unexported implementation field
		}
		found[field.Name] = true
		wantJSON, ok := sendQueueConfigJSONContract[field.Name]
		if !ok {
			problems = append(problems, fmt.Sprintf("%s: exported field not in explicit SendQueueConfig contract whitelist", field.Name))
			continue
		}
		tag := field.Tag.Get("json")
		name, _, _ := strings.Cut(tag, ",")
		if wantJSON == "-" {
			if !sendQueueConfigNonJSONWhitelist[field.Name] {
				problems = append(problems, fmt.Sprintf("%s: non-JSON field is not explicitly whitelisted", field.Name))
			} else if name != "-" {
				problems = append(problems, fmt.Sprintf("%s: json tag = %q, want \"-\" for non-JSON callback", field.Name, tag))
			}
		} else {
			if name != wantJSON {
				problems = append(problems, fmt.Sprintf("%s: json tag name %q, want %q", field.Name, name, wantJSON))
			}
			if prev, dup := seen[name]; dup && name != "" {
				problems = append(problems, fmt.Sprintf("%s: duplicate json tag %q (also used by %s)", field.Name, name, prev))
			}
			seen[name] = field.Name
		}
		documented := containsIdentifier(section, field.Name)
		if wantJSON != "-" {
			documented = documented || containsDocumentedField(section, wantJSON)
		}
		if !documented {
			problems = append(problems, fmt.Sprintf("%s: not documented in README SendQueueConfig section (expected identifier `%s`%s)", field.Name, field.Name, jsonDocHint(wantJSON)))
		}
	}
	for name := range sendQueueConfigJSONContract {
		if !found[name] {
			problems = append(problems, fmt.Sprintf("missing frozen SendQueueConfig field %s", name))
		}
	}
	if len(problems) > 0 {
		t.Fatalf("SendQueueConfig JSON/README contract violations:\n  %s", strings.Join(problems, "\n  "))
	}
}

func jsonDocHint(wantJSON string) string {
	if wantJSON == "-" {
		return ""
	}
	return fmt.Sprintf(" or `%s` / | %s |", wantJSON, wantJSON)
}
