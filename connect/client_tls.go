package connect

import (
	"crypto/tls"
	"net/http"

	"github.com/gorilla/websocket"
)

// cloneTLSConfig 克隆 TLS 配置；tls.Config.Clone 不保证复制 Certificates 切片，
// 这里显式复制以隔离调用方后续修改。
func cloneTLSConfig(cfg *tls.Config) *tls.Config {
	if cfg == nil {
		return nil
	}
	cloned := cfg.Clone()
	cloned.Certificates = append([]tls.Certificate(nil), cfg.Certificates...)
	return cloned
}

// cloneHandshakeHeader 返回握手请求头的独立副本；空/未配置返回 nil。
func cloneHandshakeHeader(header http.Header) http.Header {
	if len(header) == 0 {
		return nil
	}
	return header.Clone()
}

// effectiveTLSClientConfig 返回此次拨号实际生效的 TLS 配置：
// 显式 ClientConfig.TLSClientConfig 优先于 Dialer.TLSClientConfig；
// 未指定 Dialer 时与 cloneDialerForConfig 一致回退到 websocket.DefaultDialer。
func effectiveTLSClientConfig(conf *ClientConfig) *tls.Config {
	if conf != nil {
		if conf.TLSClientConfig != nil {
			return conf.TLSClientConfig
		}
		if conf.Dialer != nil {
			return conf.Dialer.TLSClientConfig
		}
	}
	if websocket.DefaultDialer != nil {
		return websocket.DefaultDialer.TLSClientConfig
	}
	return nil
}

// cloneDialerForConfig 返回每次拨号使用的拨号器副本，并克隆 TLS 配置与子协议切片，
// 避免修改调用方提供的 Dialer、websocket.DefaultDialer 或与其并发共享可变状态。
// 优先级：显式 ClientConfig.TLSClientConfig 覆盖 Dialer.TLSClientConfig。
func cloneDialerForConfig(conf *ClientConfig) *websocket.Dialer {
	var dialer websocket.Dialer
	if conf != nil && conf.Dialer != nil {
		dialer = *conf.Dialer
	} else {
		dialer = *websocket.DefaultDialer
	}
	if dialer.Subprotocols != nil {
		dialer.Subprotocols = append([]string(nil), dialer.Subprotocols...)
	}
	baseTLS := dialer.TLSClientConfig
	if conf != nil && conf.TLSClientConfig != nil {
		baseTLS = conf.TLSClientConfig
	}
	dialer.TLSClientConfig = cloneTLSConfig(baseTLS)
	return &dialer
}
