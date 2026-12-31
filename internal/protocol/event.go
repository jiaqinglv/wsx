// Package protocol 负责事件消息解析/校验、消息帧编解码与客户端认证消息解析。
// 根包通过类型/常量/函数别名保持公开协议 API 兼容。
package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

// EventMessage 表示完整事件消息。
//
// Data 在 JSON 编解码中使用标准库 []byte 约定：JSON 字段中为 base64 字符串
// （encoding/json 自动编码/解码），回调中以解码后的原始字节切片传递给业务层。
// MessageID 为线路兼容保留字段：ParseEventMessage 会严格解析并保留该字段，
// 但 OnSystemMessage/OnTextMessage 回调签名仅传递 EventName 与 Data，不传递 MessageID；
// 需要完整 EventMessage（含 MessageID）时业务可在 Data 内自行携带。
type EventMessage struct {
	// EventName 事件名。
	EventName string `json:"event_name"`
	// MessageID 消息 ID。
	MessageID string `json:"message_id"`
	// Data 事件负载字节。
	Data []byte `json:"data"`
}

// ParseEventMessage 严格解析入站 EventMessage JSON：
// 拒绝空输入、未知字段、尾随多余内容、非法 base64（由 encoding/json 校验）与非法事件名。
// 根包与 connect 共用同一套事件解析与校验规则。
func ParseEventMessage(data []byte) (*EventMessage, error) {
	return parseEventMessage(data)
}

// ValidateEventName 校验事件名基本合法性（非空、非空白、UTF-8、长度上限、无控制字符）。
func ValidateEventName(name string) error {
	return validateEventName(name)
}

// ClientEvent 是客户端事件回调函数类型。
type ClientEvent func(message *[]byte) error

// ClientEvents 事件名到客户端事件回调的映射。
type ClientEvents map[string]*ClientEvent

// MaxEventNameLength 事件名最大字节长度。
const MaxEventNameLength = 256

// parseEventMessage 严格解析入站 EventMessage JSON：
// 拒绝未知字段、尾随多余内容、非法 base64（由 encoding/json 校验）等。
func parseEventMessage(data []byte) (*EventMessage, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("%w: event message is empty", ErrInvalidMessage)
	}
	if !utf8.Valid(data) {
		return nil, fmt.Errorf("%w: event message is not valid utf-8", ErrInvalidMessage)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	event := new(EventMessage)
	if err := dec.Decode(event); err != nil {
		return nil, fmt.Errorf("%w: parse event message: %v", ErrInvalidMessage, err)
	}
	// 单次 Decode 后先校验尾部是否仅含 JSON 空白；仅当存在非空白尾随内容时
	// 再执行一次 Decode 以完整保留原有尾随 JSON/语法错误分类与消息。
	if off := dec.InputOffset(); off < int64(len(data)) {
		trailing := data[off:]
		i := 0
		for i < len(trailing) && (trailing[i] == ' ' || trailing[i] == '\t' || trailing[i] == '\r' || trailing[i] == '\n') {
			i++
		}
		if i < len(trailing) {
			var extra any
			switch err := dec.Decode(&extra); {
			case err == nil:
				return nil, fmt.Errorf("%w: unexpected trailing JSON data", ErrInvalidMessage)
			case err != io.EOF:
				return nil, fmt.Errorf("%w: parse event message trailing: %v", ErrInvalidMessage, err)
			}
		}
	}
	if err := validateEventName(event.EventName); err != nil {
		return nil, err
	}
	return event, nil
}

// validateEventName 校验事件名基本合法性（非空、非空白、UTF-8、长度上限、无控制字符）。
func validateEventName(name string) error {
	if name == "" {
		return fmt.Errorf("%w: event name is empty", ErrInvalidMessage)
	}
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("%w: event name is blank", ErrInvalidMessage)
	}
	if len(name) > MaxEventNameLength {
		return fmt.Errorf("%w: event name too long", ErrInvalidMessage)
	}
	if !utf8.ValidString(name) {
		return fmt.Errorf("%w: event name is not valid utf-8", ErrInvalidMessage)
	}
	// After UTF-8 validation, control runes (ASCII <0x20 or 0x7f) appear only
	// as single bytes, so a byte scan is equivalent to scanning runes.
	for i := 0; i < len(name); i++ {
		if c := name[i]; c < 0x20 || c == 0x7f {
			return fmt.Errorf("%w: event name contains control characters", ErrInvalidMessage)
		}
	}
	return nil
}

// EventNameAllowed 根据可选白名单判断事件是否允许（白名单为空表示不限制）。
// 白名单项按去除首尾空白后的名称匹配，根包与 connect 共用该规则。
func EventNameAllowed(whitelist []string, name string) bool {
	if len(whitelist) == 0 {
		return true
	}
	for _, allowed := range whitelist {
		if strings.TrimSpace(allowed) == name {
			return true
		}
	}
	return false
}
