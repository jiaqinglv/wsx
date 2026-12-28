package protocol

import "errors"

// 消息编解码共享哨兵错误；根包 error.go 通过变量别名保留公开 ErrInvalidMessage/ErrMessageTooLarge。
var (
	ErrInvalidMessage     = errors.New("invalid message")
	ErrMessageTooLarge    = errors.New("message too large")
	ErrUnsupportedVersion = errors.New("unsupported protocol version")
)

// 客户端类型（根包 client.go 通过类型/常量别名保留公开 API）。
type ClientType int32

const (
	_                             = iota
	CLIENT_TYPE_UNKONE ClientType = iota
	PC_WEB             ClientType = iota
	PHONE              ClientType = iota
	DEVICE             ClientType = iota
)
