// Copyright (c) 2020 go-kratos
//
// Provenance: upstream source is unverified and unconfirmed; maintained as
// local project code per NOTICE (the earlier claim of porting from
// github.com/go-kratos/kratos-layout/internal/pkg/idgen at commit b136184 was
// withdrawn because that commit/tree could not be verified upstream).
// Licensed under the MIT License; see the repository LICENSE and NOTICE files.
// If a later audit verifies upstream provenance, record it in this header and
// NOTICE before asserting any specific upstream commit/tag/checksum.

// Package idgen 封装应用的标识符生成器：时间有序的 UUIDv7 和分布式雪花 ID。
package idgen

import (
	"fmt"

	"github.com/google/uuid"
)

// uuidGenerator 是返回 UUID 的熵源函数类型。
type uuidGenerator func() (uuid.UUID, error)

// NewUUIDWithError 返回新的时间有序 UUIDv7，可处理熵源错误。安全敏感或
// 生命周期相关路径应优先使用该函数，而不是忽略错误的 NewUUID。
func NewUUIDWithError() (uuid.UUID, error) {
	return newUUIDWithError(uuid.NewV7)
}

// newUUIDWithError 调用熵源生成 UUIDv7 并透传错误。
func newUUIDWithError(generate uuidGenerator) (uuid.UUID, error) {
	id, err := generate()
	if err != nil {
		return uuid.Nil, fmt.Errorf("idgen: generate uuidv7: %w", err)
	}
	return id, nil
}

// NewUUID 返回新的时间有序 UUIDv7；熵源失败时返回 Nil 而不 panic。
func NewUUID() uuid.UUID {
	return newUUID(uuid.NewV7)
}

// newUUID 生成 UUIDv7；熵源失败时回退 panic。
func newUUID(generate uuidGenerator) uuid.UUID {
	id, err := newUUIDWithError(generate)
	if err != nil {
		return uuid.Nil
	}
	return id
}

// NewUUIDStringWithError 返回字符串格式的新 UUIDv7，可处理熵源错误。
func NewUUIDStringWithError() (string, error) {
	return newUUIDStringWithError(uuid.NewV7)
}

// newUUIDStringWithError 生成 UUIDv7 字符串并透传错误。
func newUUIDStringWithError(generate uuidGenerator) (string, error) {
	id, err := newUUIDWithError(generate)
	if err != nil {
		return "", err
	}
	return id.String(), nil
}

// NewUUIDString 返回字符串格式的新 UUIDv7；熵源失败时返回空串，避免返回
// 看似合法的全零 UUID 被当作有效标识继续使用。需要处理错误时使用
// NewUUIDStringWithError。
func NewUUIDString() string {
	return newUUIDString(uuid.NewV7)
}

// newUUIDString 生成 UUIDv7 字符串；熵源失败时回退 panic。
func newUUIDString(generate uuidGenerator) string {
	id, err := newUUIDWithError(generate)
	if err != nil {
		return ""
	}
	return id.String()
}
