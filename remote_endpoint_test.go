package ws

import (
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func TestClientRemoteAddrAccessors(t *testing.T) {
	cases := []struct {
		name     string
		addr     string
		wantIP   string
		wantPort string
		wantHP   string
	}{
		{name: "empty", addr: "", wantIP: "", wantPort: "", wantHP: ""},
		{name: "garbage", addr: "not-an-ip", wantIP: "", wantPort: "", wantHP: ""},
		{name: "garbage with port", addr: "not-an-ip:8080", wantIP: "", wantPort: "", wantHP: ""},
		{name: "bare ipv4", addr: "203.0.113.5", wantIP: "203.0.113.5", wantPort: "", wantHP: ""},
		{name: "ipv4 port", addr: "203.0.113.5:8080", wantIP: "203.0.113.5", wantPort: "8080", wantHP: "203.0.113.5:8080"},
		{name: "empty port", addr: "203.0.113.5:", wantIP: "203.0.113.5", wantPort: "", wantHP: ""},
		{name: "non numeric port", addr: "203.0.113.5:abc", wantIP: "203.0.113.5", wantPort: "", wantHP: ""},
		{name: "port overflow", addr: "203.0.113.5:70000", wantIP: "203.0.113.5", wantPort: "", wantHP: ""},
		{name: "port zero", addr: "203.0.113.5:0", wantIP: "203.0.113.5", wantPort: "0", wantHP: "203.0.113.5:0"},
		{name: "bare ipv6", addr: "2001:db8::1", wantIP: "2001:db8::1", wantPort: "", wantHP: ""},
		{name: "bracketed ipv6", addr: "[2001:db8::1]", wantIP: "2001:db8::1", wantPort: "", wantHP: ""},
		{name: "ipv6 port", addr: "[2001:db8::1]:443", wantIP: "2001:db8::1", wantPort: "443", wantHP: "[2001:db8::1]:443"},
		{name: "ipv4 mapped", addr: "::ffff:198.51.100.7", wantIP: "198.51.100.7", wantPort: "", wantHP: ""},
		{name: "ipv4 mapped port", addr: "[::ffff:198.51.100.7]:9000", wantIP: "198.51.100.7", wantPort: "9000", wantHP: "198.51.100.7:9000"},
		{name: "unclosed bracket", addr: "[::1", wantIP: "", wantPort: "", wantHP: ""},
		{name: "stray bracket", addr: "192.0.2.1]", wantIP: "", wantPort: "", wantHP: ""},
		{name: "missing host", addr: ":8080", wantIP: "", wantPort: "", wantHP: ""},
		{name: "empty brackets", addr: "[]", wantIP: "", wantPort: "", wantHP: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &Client{RemoteAddr: tc.addr, RealRemoteAddr: tc.addr}
			if got := c.RemoteIP(); got != tc.wantIP {
				t.Fatalf("RemoteIP(%q) = %q, want %q", tc.addr, got, tc.wantIP)
			}
			if got := c.RealRemoteIP(); got != tc.wantIP {
				t.Fatalf("RealRemoteIP(%q) = %q, want %q", tc.addr, got, tc.wantIP)
			}
			if got := c.RemotePort(); got != tc.wantPort {
				t.Fatalf("RemotePort(%q) = %q, want %q", tc.addr, got, tc.wantPort)
			}
			if got := c.RealRemotePort(); got != tc.wantPort {
				t.Fatalf("RealRemotePort(%q) = %q, want %q", tc.addr, got, tc.wantPort)
			}
			if got := c.RemoteHostPort(); got != tc.wantHP {
				t.Fatalf("RemoteHostPort(%q) = %q, want %q", tc.addr, got, tc.wantHP)
			}
			// 旧字段值/格式保持不变。
			if c.RemoteAddr != tc.addr || c.RealRemoteAddr != tc.addr {
				t.Fatalf("legacy addr mutated: %q/%q", c.RemoteAddr, c.RealRemoteAddr)
			}
		})
	}

	// 有效地址与真实地址分离读取。
	mixed := &Client{RemoteAddr: "203.0.113.5:8080", RealRemoteAddr: "[2001:db8::1]:443"}
	if mixed.RemoteIP() != "203.0.113.5" || mixed.RemotePort() != "8080" || mixed.RemoteHostPort() != "203.0.113.5:8080" {
		t.Fatalf("mixed effective mismatch: %q %q %q", mixed.RemoteIP(), mixed.RemotePort(), mixed.RemoteHostPort())
	}
	if mixed.RealRemoteIP() != "2001:db8::1" || mixed.RealRemotePort() != "443" {
		t.Fatalf("mixed real mismatch: %q %q", mixed.RealRemoteIP(), mixed.RealRemotePort())
	}

	// 零值 Client 与 nil Client 均 nil 安全。
	var zero Client
	if zero.RemoteIP() != "" || zero.RemotePort() != "" || zero.RemoteHostPort() != "" ||
		zero.RealRemoteIP() != "" || zero.RealRemotePort() != "" {
		t.Fatal("zero Client accessors should be empty")
	}
	var nilClient *Client
	if nilClient.RemoteIP() != "" || nilClient.RemotePort() != "" || nilClient.RemoteHostPort() != "" ||
		nilClient.RealRemoteIP() != "" || nilClient.RealRemotePort() != "" {
		t.Fatal("nil Client accessors should be empty")
	}
}

func TestEndpointForRequest(t *testing.T) {
	// nil Server / 未配置与 Endpoint 返回同类配置 nil 错误。
	var nilSrv *Server
	if u, err := nilSrv.EndpointForRequest(&http.Request{Host: "example.com"}); err == nil || u != nil {
		t.Fatalf("nil server = %v, %v", u, err)
	} else {
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Category != ErrorCategoryConfig || apiErr.Code != ConfigErrorCodeNil {
			t.Fatalf("nil server error = %#v", err)
		}
		if !errors.Is(err, ErrConfigInvalid) {
			t.Fatalf("nil server error should wrap ErrConfigInvalid: %v", err)
		}
	}
	emptyCfg := &Server{}
	if u, err := emptyCfg.EndpointForRequest(&http.Request{Host: "example.com"}); err == nil || u != nil {
		t.Fatalf("nil config = %v, %v", u, err)
	} else {
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Category != ErrorCategoryConfig || apiErr.Code != ConfigErrorCodeNil {
			t.Fatalf("nil config error = %#v", err)
		}
	}

	srv := &Server{config: &WSConfig{Addr: "127.0.0.1:9000"}}

	// plain 请求。
	req := &http.Request{
		Host:       "example.com:8080",
		RemoteAddr: "198.51.100.7:1234",
		URL:        &url.URL{Path: "/ws", RawQuery: "x=1", Fragment: "frag"},
	}
	u, err := srv.EndpointForRequest(req)
	if err != nil || u.String() != "ws://example.com:8080" || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		t.Fatalf("plain endpoint = %v, err=%v", u, err)
	}

	// 直接 TLS 请求感知。
	tlsReq := &http.Request{Host: "example.com", TLS: &tls.ConnectionState{}}
	u, err = srv.EndpointForRequest(tlsReq)
	if err != nil || u.String() != "wss://example.com" {
		t.Fatalf("tls endpoint = %v, err=%v", u, err)
	}

	// 配置 TLS（无请求上下文时 Endpoint 本身返回 wss）。
	tlsSrv := &Server{config: &WSConfig{Addr: "example.com:443", TLSCertFile: "cert.pem", TLSKeyFile: "key.pem"}}
	u, err = tlsSrv.EndpointForRequest(&http.Request{Host: "example.com"})
	if err != nil || u.String() != "wss://example.com" {
		t.Fatalf("configured tls endpoint = %v, err=%v", u, err)
	}

	// nil 请求 / 空 Host 回退 Endpoint()。
	if u, err = srv.EndpointForRequest(nil); err != nil || u.String() != "ws://127.0.0.1:9000" {
		t.Fatalf("nil request fallback = %v, err=%v", u, err)
	}
	if u, err = srv.EndpointForRequest(&http.Request{}); err != nil || u.String() != "ws://127.0.0.1:9000" {
		t.Fatalf("empty host fallback = %v, err=%v", u, err)
	}

	// 可信代理 XFP 采信 wss；非可信直连忽略 XFP。
	proxySrv := &Server{config: &WSConfig{Addr: "127.0.0.1:9000", TrustProxy: true}}
	trusted := &http.Request{
		Host:       "public.example",
		RemoteAddr: "127.0.0.1:1234",
		Header:     http.Header{"X-Forwarded-Proto": []string{"https"}},
	}
	if u, err = proxySrv.EndpointForRequest(trusted); err != nil || u.String() != "wss://public.example" {
		t.Fatalf("trusted xfp endpoint = %v, err=%v", u, err)
	}
	untrusted := &http.Request{
		Host:       "public.example",
		RemoteAddr: "8.8.8.8:1234",
		Header:     http.Header{"X-Forwarded-Proto": []string{"https"}},
	}
	if u, err = proxySrv.EndpointForRequest(untrusted); err != nil || u.String() != "ws://public.example" {
		t.Fatalf("untrusted xfp endpoint = %v, err=%v", u, err)
	}

	// IPv4 / IPv6 Host 处理。
	ipv4Req := &http.Request{Host: "192.0.2.10:8080"}
	if u, err = srv.EndpointForRequest(ipv4Req); err != nil || u.Host != "192.0.2.10:8080" {
		t.Fatalf("ipv4 host endpoint = %v, err=%v", u, err)
	}
	ipv6Req := &http.Request{Host: "[2001:db8::1]:8080"}
	if u, err = srv.EndpointForRequest(ipv6Req); err != nil || u.Host != "[2001:db8::1]:8080" {
		t.Fatalf("ipv6 host endpoint = %v, err=%v", u, err)
	}
	if u, err = srv.EndpointForRequest(&http.Request{Host: "[2001:db8::1]"}); err != nil || u.Host != "[2001:db8::1]" {
		t.Fatalf("bracketed ipv6 endpoint = %v, err=%v", u, err)
	}
	if u, err = srv.EndpointForRequest(&http.Request{Host: "2001:db8::1"}); err != nil || u.Host != "[2001:db8::1]" {
		t.Fatalf("bare ipv6 endpoint = %v, err=%v", u, err)
	}

	// 非法 Host 解析失败返回与配置 nil 可区分的参数错误。
	if u, err = srv.EndpointForRequest(&http.Request{Host: "bad host"}); err == nil || u != nil {
		t.Fatalf("invalid host endpoint = %v, err=%v", u, err)
	} else {
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Category != ErrorCategoryServer || apiErr.Code != ErrorCodeInvalidArgument {
			t.Fatalf("invalid host error = %#v", err)
		}
		if errors.Is(err, ErrConfigInvalid) {
			t.Fatalf("invalid host error should not be config nil: %v", err)
		}
	}
}

func TestResolveRemoteAddrCanonicalization(t *testing.T) {
	// v2 规范：真实/未改写对端统一为规范化 host:port（IPv4-mapped -> IPv4，IPv6 压缩）。
	mapped := httptest.NewRequest(http.MethodGet, "/", nil)
	mapped.RemoteAddr = "[::ffff:198.51.100.7]:9000"
	if eff, realAddr := resolveRemoteAddr(mapped, &WSConfig{TrustProxy: true}); eff != "198.51.100.7:9000" || realAddr != "198.51.100.7:9000" {
		t.Fatalf("mapped direct canonical = %q/%q", eff, realAddr)
	}
	ipv6 := httptest.NewRequest(http.MethodGet, "/", nil)
	ipv6.RemoteAddr = "[2001:0db8:0000:0000:0000:0000:0000:0001]:443"
	if eff, realAddr := resolveRemoteAddr(ipv6, nil); eff != "[2001:db8::1]:443" || realAddr != "[2001:db8::1]:443" {
		t.Fatalf("ipv6 direct canonical = %q/%q", eff, realAddr)
	}
	// XFF 命中有效地址为规范化裸 IP，真实对端仍为规范化 host:port。
	xff2 := httptest.NewRequest(http.MethodGet, "/", nil)
	xff2.RemoteAddr = "127.0.0.1:12345"
	xff2.Header.Set("X-Forwarded-For", "::ffff:198.51.100.9")
	if eff, realAddr := resolveRemoteAddr(xff2, &WSConfig{TrustProxy: true}); eff != "198.51.100.9" || realAddr != "127.0.0.1:12345" {
		t.Fatalf("xff canonical eff=%q real=%q", eff, realAddr)
	}
	// 非法输入保持原值（用于诊断，不伪造地址）。
	bad := &http.Request{RemoteAddr: "not-an-ip"}
	if eff, realAddr := resolveRemoteAddr(bad, &WSConfig{TrustProxy: true}); eff != "not-an-ip" || realAddr != "not-an-ip" {
		t.Fatalf("invalid preserved = %q/%q", eff, realAddr)
	}
}
