package config

import (
	"errors"
	"math"
	"testing"

	"github.com/jiaqinglv/wsx/internal/apierror"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

func TestF2ConfigMaxMessageSizeLimits(t *testing.T) {
	maxAllowed := int64(protocol.MaxFrameSize)
	cfg := &WSConfig{Addr: "127.0.0.1:0", ProtocolVersion: "auto", MaxMessageSize: maxAllowed}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("max_message_size == MaxFrameSize should validate: %v", err)
	}
	for _, version := range []string{"", "v1", "v2", "auto"} {
		over := &WSConfig{Addr: "x", ProtocolVersion: version, MaxMessageSize: maxAllowed + 1}
		err := over.Validate()
		var werr *apierror.Error
		if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) || !errors.As(err, &werr) ||
			werr.Code != apierror.ConfigErrorCodeMaxMessageSize {
			t.Fatalf("protocol %q oversize max err=%v", version, err)
		}
	}
	for _, version := range []string{"", "auto", "v2"} {
		for _, size := range []int64{4, 5, 6, 7} {
			small := &WSConfig{Addr: "x", ProtocolVersion: version, MaxMessageSize: size}
			err := small.Validate()
			var werr *apierror.Error
			if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) || !errors.As(err, &werr) ||
				werr.Code != apierror.ConfigErrorCodeMaxMessageSize {
				t.Fatalf("protocol %q size %d err=%v", version, size, err)
			}
		}
	}
	if err := (&WSConfig{Addr: "x", ProtocolVersion: "v1", MaxMessageSize: 4}).Validate(); err != nil {
		t.Fatalf("v1 size 4 should validate: %v", err)
	}
}

func TestF2ConfigDurationOverflowBounds(t *testing.T) {
	huge := math.MaxInt
	cases := []struct {
		name string
		cfg  *WSConfig
		code int32
	}{
		{"idle_timeout", &WSConfig{Addr: "x", IdleTimeout: huge}, apierror.ConfigErrorCodeIdleTimeout},
		{"write_timeout_seconds", &WSConfig{Addr: "x", WriteTimeoutSeconds: huge}, apierror.ConfigErrorCodeWriteTimeout},
		{"heartbeat_sleep_time", &WSConfig{Addr: "x", HeartbeatSleepTime: huge}, apierror.ConfigErrorCodeHeartbeatSleep},
		{"heartbeat_time_seconds", &WSConfig{Addr: "x", HeartbeatTimeSeconds: huge}, apierror.ConfigErrorCodeHeartbeatTime},
		{"auth_timeout_seconds", &WSConfig{Addr: "x", AuthTimeoutSeconds: huge}, apierror.ConfigErrorCodeAuthTimeout},
		{"connect_timeout_seconds", &WSConfig{Addr: "x", ConnectTimeoutSeconds: huge}, apierror.ConfigErrorCodeConnectTimeout},
		{"log_sample_period_seconds", &WSConfig{Addr: "x", LogSamplePeriodSeconds: huge}, apierror.ConfigErrorCodeLogSamplePeriod},
		{"tls_reload_interval_seconds", &WSConfig{Addr: "x", TLSReloadIntervalSeconds: huge}, apierror.ConfigErrorCodeTLS},
	}
	for _, tc := range cases {
		err := tc.cfg.Validate()
		var werr *apierror.Error
		if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) || !errors.As(err, &werr) || werr.Code != tc.code {
			t.Fatalf("%s err=%+v want code %d", tc.name, werr, tc.code)
		}
	}
}

func TestF2ConfigStableErrorCodes(t *testing.T) {
	cases := []struct {
		name string
		cfg  *WSConfig
		code int32
	}{
		{"space_manager_mode", &WSConfig{Addr: "x", SpaceManagerMode: "bad"}, apierror.ConfigErrorCodeSpaceManagerMode},
		{"log_sample_first", &WSConfig{Addr: "x", LogSampleFirst: -1}, apierror.ConfigErrorCodeLogSampleFirst},
		{"log_sample_thereafter", &WSConfig{Addr: "x", LogSampleThereafter: -1}, apierror.ConfigErrorCodeLogSampleThereafter},
		{"log_sample_period_seconds", &WSConfig{Addr: "x", LogSamplePeriodSeconds: -1}, apierror.ConfigErrorCodeLogSamplePeriod},
		{"log_sample_max_keys", &WSConfig{Addr: "x", LogSampleMaxKeys: -1}, apierror.ConfigErrorCodeLogSampleMaxKeys},
	}
	for _, tc := range cases {
		err := tc.cfg.Validate()
		var werr *apierror.Error
		if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) || !errors.As(err, &werr) || werr.Code != tc.code {
			t.Fatalf("%s err=%+v want code %d", tc.name, werr, tc.code)
		}
	}
}

func TestF2TrustedProxyIPv4MappedPrefixBits(t *testing.T) {
	for _, bad := range []string{"::ffff:192.0.2.0/64", "::ffff:192.0.2.0/95"} {
		if _, err := ParseTrustedProxyPrefixes([]string{bad}); err == nil {
			t.Fatalf("IPv4-mapped prefix %q should be rejected", bad)
		}
	}
	prefixes, err := ParseTrustedProxyPrefixes([]string{"::ffff:192.0.2.0/120"})
	if err != nil || len(prefixes) != 1 || prefixes[0].String() != "192.0.2.0/24" {
		t.Fatalf("IPv4-mapped /120 prefixes=%v err=%v", prefixes, err)
	}
}
