package config

import (
	"errors"
	"testing"

	"github.com/jiaqinglv/wsx/internal/apierror"
)

func TestCoverageValidateRemainingBounds(t *testing.T) {
	cases := []struct {
		name string
		cfg  *WSConfig
		code int32
	}{
		{"upgrades-negative", &WSConfig{Addr: "x", MaxConcurrentUpgrades: -1}, apierror.ConfigErrorCodeOnConnectLimit},
		{"upgrades-high", &WSConfig{Addr: "x", MaxConcurrentUpgrades: 4097}, apierror.ConfigErrorCodeOnConnectLimit},
		{"writer-workers", &WSConfig{Addr: "x", WriterPoolWorkers: 65}, apierror.ConfigErrorCodeWriterPoolWorkers},
		{"writer-batch", &WSConfig{Addr: "x", WriterPoolBatchSize: 1025}, apierror.ConfigErrorCodeWriterPoolBatchSize},
		{"writer-overflow-high", &WSConfig{Addr: "x", WriterPoolOverflowWorkers: 33}, apierror.ConfigErrorCodeWriterPoolOverflowWorkers},
		{"writer-overflow-low", &WSConfig{Addr: "x", WriterPoolOverflowWorkers: -2}, apierror.ConfigErrorCodeWriterPoolOverflowWorkers},
	}
	for _, tc := range cases {
		err := tc.cfg.Validate()
		if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) {
			t.Errorf("%s: err=%v want ErrConfigInvalid", tc.name, err)
			continue
		}
		var werr *apierror.Error
		if !errors.As(err, &werr) || werr.Code != tc.code {
			t.Errorf("%s: err=%+v want code %d", tc.name, werr, tc.code)
		}
	}
}
