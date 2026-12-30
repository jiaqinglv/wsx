// event.go 是事件消息公开 API 适配层：EventMessage/ClientEvent/解析校验委托给 internal/protocol。

package ws

import "github.com/jiaqinglv/wsx/internal/protocol"

// EventMessage 是事件消息结构；编解码实现位于 internal/protocol。
type EventMessage = protocol.EventMessage

// ClientEvent 客户端事件回调类型。
type ClientEvent = protocol.ClientEvent

// ClientEvents 客户端事件表类型。
type ClientEvents = protocol.ClientEvents

// ParseEventMessage 严格解析入站 EventMessage JSON。
func ParseEventMessage(data []byte) (*EventMessage, error) {
	return protocol.ParseEventMessage(data)
}

// ValidateEventName 校验事件名基本合法性。
func ValidateEventName(name string) error {
	return protocol.ValidateEventName(name)
}

// EventNameAllowed 根据可选白名单判断事件是否允许（白名单为空表示不限制）。
func EventNameAllowed(whitelist []string, name string) bool {
	return protocol.EventNameAllowed(whitelist, name)
}

// eventNameAllowed 根据配置中的可选白名单判断事件是否允许。
func eventNameAllowed(cfg *WSConfig, name string) bool {
	if cfg == nil {
		return true
	}
	return EventNameAllowed(cfg.EventNameWhitelist, name)
}
