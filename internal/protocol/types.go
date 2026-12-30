package protocol

import "errors"

// 消息编解码共享哨兵错误；根包 error.go 通过变量别名保留公开 ErrInvalidMessage/ErrMessageTooLarge。
var (
	ErrInvalidMessage     = errors.New("invalid message")
	ErrMessageTooLarge    = errors.New("message too large")
	ErrUnsupportedVersion = errors.New("unsupported protocol version")
)

// ClientType 是客户端类型（根包 client.go 通过类型/常量别名保留公开 API）。
type ClientType int32

const (
	_ = iota
	// CLIENT_TYPE_UNKONE 客户端类型未知（v1 兼容默认值）。
	CLIENT_TYPE_UNKONE ClientType = iota //nolint:revive // 保持公开 API 常量名称兼容
	// PC_WEB PC Web 客户端。
	PC_WEB ClientType = iota //nolint:revive // 保持公开 API 常量名称兼容
	// PHONE 手机客户端。
	PHONE ClientType = iota
	// DEVICE 设备客户端。
	DEVICE ClientType = iota
)
