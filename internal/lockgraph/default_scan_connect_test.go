package lockgraph

import "testing"

func TestDefaultScanConfigIncludesConnect(t *testing.T) {
	cfg := DefaultScanConfig(".")
	for _, dir := range cfg.RecursiveDirs {
		if dir == "connect" {
			return
		}
	}
	t.Fatalf("DefaultScanConfig RecursiveDirs = %v, want connect included", cfg.RecursiveDirs)
}
