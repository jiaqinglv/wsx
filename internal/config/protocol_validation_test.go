package config

import (
	"errors"
	"strings"
	"testing"

	"github.com/jiaqinglv/wsx/internal/apierror"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

func TestValidateProtocolConfigShared(t *testing.T) {
	rootOpts := ProtocolConfigOptions{}
	connectOpts := ProtocolConfigOptions{AllowNonPositiveMaxMessageSize: true}

	// 根包契约：负数非法，0 表示默认（合法），1..3 非法。
	if err := ValidateProtocolConfig("auto", -1, rootOpts); err == nil || !errors.Is(err, apierror.ErrConfigInvalid) {
		t.Fatalf("root negative max err=%v", err)
	} else {
		var werr *apierror.Error
		if !errors.As(err, &werr) || werr.Category != apierror.ErrorCategoryConfig ||
			werr.Code != apierror.ConfigErrorCodeMaxMessageSize || !strings.Contains(werr.Error(), "max message size") {
			t.Fatalf("root negative max err=%+v", werr)
		}
	}
	if err := ValidateProtocolConfig("auto", 0, rootOpts); err != nil {
		t.Fatalf("root zero max should validate: %v", err)
	}
	for _, size := range []int64{1, 2, 3} {
		if err := ValidateProtocolConfig("v1", size, rootOpts); err == nil {
			t.Fatalf("root size %d should fail", size)
		}
	}

	// connect 契约：<=0 归一为默认 4MB，0/负数合法。
	for _, size := range []int64{-1, 0, protocol.MaxFrameSize} {
		if err := ValidateProtocolConfig("auto", size, connectOpts); err != nil {
			t.Fatalf("connect size %d should validate: %v", size, err)
		}
	}

	// auto/v2 最小帧长 8，显式 v1 最小 4。
	for _, version := range []string{"", "auto", "v2"} {
		for _, size := range []int64{4, 5, 6, 7} {
			err := ValidateProtocolConfig(version, size, connectOpts)
			if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) {
				t.Fatalf("version %q size %d err=%v", version, size, err)
			}
			var werr *apierror.Error
			if !errors.As(err, &werr) || werr.Code != apierror.ConfigErrorCodeMaxMessageSize {
				t.Fatalf("version %q size %d err=%+v", version, size, werr)
			}
		}
		if err := ValidateProtocolConfig(version, 8, connectOpts); err != nil {
			t.Fatalf("version %q size 8 should validate: %v", version, err)
		}
	}
	if err := ValidateProtocolConfig("v1", 4, rootOpts); err != nil {
		t.Fatalf("v1 size 4 should validate: %v", err)
	}

	// 超过协议最大帧上限两端均拒绝。
	for _, opts := range []ProtocolConfigOptions{rootOpts, connectOpts} {
		for _, version := range []string{"", "v1", "v2", "auto"} {
			err := ValidateProtocolConfig(version, int64(protocol.MaxFrameSize)+1, opts)
			if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) {
				t.Fatalf("version %q oversize err=%v", version, err)
			}
			var werr *apierror.Error
			if !errors.As(err, &werr) || werr.Code != apierror.ConfigErrorCodeMaxMessageSize {
				t.Fatalf("version %q oversize err=%+v", version, werr)
			}
		}
	}

	// 非法协议版本统一错误码/文案。
	err := ValidateProtocolConfig("v3", 8, rootOpts)
	var werr *apierror.Error
	if err == nil || !errors.Is(err, apierror.ErrConfigInvalid) || !errors.As(err, &werr) ||
		werr.Code != ConfigErrorCodeProtocolVersion || !strings.Contains(werr.Error(), "protocol_version") {
		t.Fatalf("bad protocol err=%+v", werr)
	}

	// 共享常量保持既有边界。
	if DefaultMaxMessageSize != 4*1024*1024 || MinMessageFrameSize != 4 || MinV2MessageFrameSize != 8 {
		t.Fatalf("shared constants changed: %d/%d/%d", DefaultMaxMessageSize, MinMessageFrameSize, MinV2MessageFrameSize)
	}
}
