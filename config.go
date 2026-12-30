// config.go 是配置公开 API 适配层：WSConfig 类型别名、LoadConfig 与可信代理解析委托给 internal/config。

package ws

import (
	"net/netip"

	"github.com/jiaqinglv/wsx/internal/config"
)

// WSConfig websocket 配置，实现位于 internal/config。
type WSConfig = config.WSConfig //nolint:revive // 保持公开类型名 WSConfig 兼容

// LoadConfig 加载配置，严格解析 JSON（拒绝未知字段与多余内容）。
func LoadConfig(name string) (*WSConfig, error) {
	return config.LoadConfig(name)
}

// parseTrustedProxyPrefixes 委托 internal/config 解析可信代理 IP/CIDR 列表。
func parseTrustedProxyPrefixes(entries []string) ([]netip.Prefix, error) {
	return config.ParseTrustedProxyPrefixes(entries)
}
