package test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
)

func TestRootServerSYSMessageWithConnectClient(t *testing.T) {
	conf := &ws.WSConfig{
		Addr:                 "127.0.0.1:0",
		ServerID:             2,
		GoRoutineSize:        4,
		GoRoutineBlockSize:   16,
		IdleTimeout:          10,
		EnableHeartbeat:      false,
		AuthTimeoutSeconds:   5,
		HeartbeatSleepTime:   100,
		HeartbeatTimeSeconds: 5,
	}
	authCh := make(chan *ws.Client, 1)
	sysCh := make(chan receivedEvent, 1)
	srv, err := ws.NewServer(context.Background(), conf, testLogger(), func(s *ws.Server) {
		s.OnAuth = func(c *ws.Client, data *[]byte) error {
			if data == nil {
				return errors.New("empty auth data")
			}
			auth, err := ws.ParseClientAuthMessage(*data)
			if err != nil {
				return err
			}
			if auth.Token != "connect-token" {
				return errors.New("invalid token")
			}
			c.SetAuth(true)
			authCh <- c
			return nil
		}
		s.OnSystemMessage = func(c *ws.Client, name string, message *[]byte) error {
			sysCh <- receivedEvent{clientID: c.ID, name: name, data: string(*message)}
			return nil
		}
	}, func(_ *http.Request, _ *ws.Client) error { return nil })
	if err != nil {
		t.Fatalf("创建服务器失败: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Stop(stopCtx)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("启动服务器失败: %v", err)
	}

	client, err := connect.NewWebSocketClient(&connect.ClientConfig{
		ID:            201,
		Name:          "connect-client",
		ConnectUrl:    "ws://" + srv.Addr() + "/",
		HeartbeatTime: time.Second,
		Logger:        testLogger(),
	}, nil)
	if err != nil {
		t.Fatalf("创建 connect 客户端失败: %v", err)
	}
	eventCh := make(chan receivedEvent, 1)
	client.On("server-event", func(data *[]byte) error {
		eventCh <- receivedEvent{name: "server-event", data: string(*data)}
		return nil
	})
	authPayload, err := json.Marshal(ws.ClientAuthMessage{
		ClientType: ws.PHONE,
		ID:         201,
		Timestamp:  time.Now().Unix(),
		Token:      "connect-token",
	})
	if err != nil {
		t.Fatalf("序列化认证消息失败: %v", err)
	}
	if err := client.SendAuthData(&authPayload); err != nil {
		t.Fatalf("发送认证帧失败: %v", err)
	}
	if err := client.Start(); err != nil {
		t.Fatalf("启动 connect 客户端失败: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	rootClient := waitChannel(t, authCh, "根包认证回调")
	if err := rootClient.SendData(ws.SYS_MESSAGE, ws.EventMessage{
		EventName: "server-event",
		MessageID: "m1",
		Data:      []byte("hello-connect"),
	}); err != nil {
		t.Fatalf("根包发送 SYS_MESSAGE 失败: %v", err)
	}
	got := waitChannel(t, eventCh, "connect 事件回调")
	if got.name != "server-event" || got.data != "hello-connect" {
		t.Fatalf("connect 收到事件 = %+v", got)
	}

	if err := client.SendData(ws.SYS_MESSAGE, ws.EventMessage{
		EventName: "client-event",
		Data:      []byte("from-connect"),
	}); err != nil {
		t.Fatalf("connect 发送 SYS_MESSAGE 失败: %v", err)
	}
	gotSys := waitChannel(t, sysCh, "根包系统消息回调")
	if gotSys.clientID != rootClient.ID || gotSys.name != "client-event" || gotSys.data != "from-connect" {
		t.Fatalf("根包收到系统消息 = %+v", gotSys)
	}
}

func TestServerAuthTimeoutIntegration(t *testing.T) {
	conf := &ws.WSConfig{
		Addr:                 "127.0.0.1:0",
		ServerID:             3,
		GoRoutineSize:        4,
		GoRoutineBlockSize:   16,
		IdleTimeout:          10,
		EnableHeartbeat:      false,
		AuthTimeoutSeconds:   1,
		HeartbeatSleepTime:   100,
		HeartbeatTimeSeconds: 5,
	}
	connectedCh := make(chan *ws.Client, 1)
	closedCh := make(chan int64, 4)
	srv, err := ws.NewServer(context.Background(), conf, testLogger(), func(s *ws.Server) {
		s.OnAuth = func(c *ws.Client, data *[]byte) error {
			c.SetAuth(true)
			return nil
		}
		s.OnClosed = func(c *ws.Client) error {
			closedCh <- c.ID
			return nil
		}
	}, func(_ *http.Request, c *ws.Client) error {
		connectedCh <- c
		return nil
	})
	if err != nil {
		t.Fatalf("创建服务器失败: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Stop(stopCtx)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("启动服务器失败: %v", err)
	}

	start := time.Now()
	conn := dialServer(t, srv)
	client := waitChannel(t, connectedCh, "连接回调")
	if got := waitChannel(t, closedCh, "认证超时关闭"); got != client.ID {
		t.Fatalf("认证超时关闭客户端 ID = %d, want %d", got, client.ID)
	}
	if elapsed := time.Since(start); elapsed < 500*time.Millisecond {
		t.Fatalf("连接在认证超时前被关闭: %v", elapsed)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("关闭超时连接失败: %v", err)
	}
}

func TestServerSlowConsumerIsolationIntegration(t *testing.T) {
	payloadData := strings.Repeat("x", 256*1024)
	conf := &ws.WSConfig{
		Addr:                 "127.0.0.1:0",
		ServerID:             4,
		GoRoutineSize:        4,
		GoRoutineBlockSize:   16,
		IdleTimeout:          10,
		SendQueueSize:        1,
		MaxQueuedBytes:       4 * 1024 * 1024,
		WriteTimeoutSeconds:  30,
		SlowConsumerMaxDrops: 1,
		EnableHeartbeat:      false,
		AuthTimeoutSeconds:   3,
		HeartbeatSleepTime:   100,
		HeartbeatTimeSeconds: 5,
	}
	authCh := make(chan *ws.Client, 4)
	errorCh := make(chan ws.EventError, 8)
	closedCh := make(chan int64, 4)
	srv, err := ws.NewServer(context.Background(), conf, testLogger(), func(s *ws.Server) {
		s.OnAuth = func(c *ws.Client, data *[]byte) error {
			c.SetAuth(true)
			authCh <- c
			return nil
		}
		s.OnClosed = func(c *ws.Client) error {
			closedCh <- c.ID
			return nil
		}
	}, func(_ *http.Request, c *ws.Client) error {
		c.OnError = func(lever ws.EventError, _ error) {
			errorCh <- lever
		}
		return nil
	})
	if err != nil {
		t.Fatalf("创建服务器失败: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Stop(stopCtx)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("启动服务器失败: %v", err)
	}

	// 慢消费者：服务端持续向不读取的对端写入，直到写协程阻塞且发送队列真正满。
	slowConn := dialServer(t, srv)
	sendAuth(t, slowConn, 301, "token")
	slow := waitChannel(t, authCh, "慢消费者认证回调")
	flood := ws.EventMessage{EventName: "flood", Data: []byte(payloadData)}
	var sendErr error
	for i := 0; i < 256; i++ {
		sendErr = slow.SendData(ws.SYS_MESSAGE, flood)
		if sendErr != nil {
			break
		}
	}
	if !errors.Is(sendErr, ws.ErrSendQueueFull) {
		t.Fatalf("SendData() error = %v, want ErrSendQueueFull", sendErr)
	}
	if got := waitChannel(t, errorCh, "慢消费者错误事件"); got != ws.QUEUE_FULL_ERROR {
		t.Fatalf("慢消费者错误类型 = %v, want QUEUE_FULL_ERROR", got)
	}
	if got := waitChannel(t, closedCh, "慢消费者关闭回调"); got != slow.ID {
		t.Fatalf("慢消费者关闭客户端 ID = %d, want %d", got, slow.ID)
	}
	if err := slowConn.Close(); err != nil {
		t.Fatalf("关闭慢连接失败: %v", err)
	}

	// 健康连接在慢消费者被隔离后仍可认证并正常收发。
	healthyConn := dialServer(t, srv)
	sendAuth(t, healthyConn, 302, "token")
	healthy := waitChannel(t, authCh, "健康连接认证回调")
	if healthy.ID == slow.ID {
		t.Fatalf("健康连接复用了慢消费者 ID %d", healthy.ID)
	}
	if err := healthy.SendData(ws.SYS_MESSAGE, ws.EventMessage{
		EventName: "healthy",
		Data:      []byte("still-alive"),
	}); err != nil {
		t.Fatalf("健康连接 SendData 失败: %v", err)
	}
	frame, err := readFrame(t, healthyConn)
	if err != nil {
		t.Fatalf("健康连接读取帧失败: %v", err)
	}
	body, err := ws.ParseEventMessage(*frame.Data)
	if err != nil {
		t.Fatalf("解析健康连接帧失败: %v", err)
	}
	if body.EventName != "healthy" || string(body.Data) != "still-alive" {
		t.Fatalf("健康连接收到事件 = %+v", body)
	}
	if healthy.GetStatus() != ws.CONNECTED {
		t.Fatalf("健康连接状态 = %v, want CONNECTED", healthy.GetStatus())
	}
	if err := healthyConn.Close(); err != nil {
		t.Fatalf("关闭健康连接失败: %v", err)
	}
}

func TestServerTLSIntegration(t *testing.T) {
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	certPEM := writeSelfSignedCert(t, certFile, keyFile)
	certPool := x509.NewCertPool()
	if !certPool.AppendCertsFromPEM(certPEM) {
		t.Fatal("加载测试证书失败")
	}

	conf := &ws.WSConfig{
		Addr:                 "127.0.0.1:0",
		ServerID:             5,
		GoRoutineSize:        4,
		GoRoutineBlockSize:   16,
		IdleTimeout:          10,
		EnableHeartbeat:      false,
		AuthTimeoutSeconds:   3,
		HeartbeatSleepTime:   100,
		HeartbeatTimeSeconds: 5,
		TLSCertFile:          certFile,
		TLSKeyFile:           keyFile,
	}
	authCh := make(chan *ws.Client, 1)
	srv, err := ws.NewServer(context.Background(), conf, testLogger(), func(s *ws.Server) {
		s.OnAuth = func(c *ws.Client, data *[]byte) error {
			if data == nil {
				return errors.New("empty auth data")
			}
			auth, err := ws.ParseClientAuthMessage(*data)
			if err != nil {
				return err
			}
			if auth.Token != "tls-token" {
				return errors.New("invalid token")
			}
			c.SetAuth(true)
			authCh <- c
			return nil
		}
	}, func(_ *http.Request, _ *ws.Client) error { return nil })
	if err != nil {
		t.Fatalf("创建 TLS 服务器失败: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Stop(stopCtx)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("启动 TLS 服务器失败: %v", err)
	}

	dialer := websocket.Dialer{
		HandshakeTimeout: 2 * time.Second,
		TLSClientConfig:  &tls.Config{RootCAs: certPool},
	}
	conn, resp, err := dialer.Dial("wss://"+srv.Addr()+"/", nil)
	if err != nil {
		if resp != nil {
			t.Fatalf("TLS 连接服务器失败 (status=%s): %v", resp.Status, err)
		}
		t.Fatalf("TLS 连接服务器失败: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	payload, err := json.Marshal(ws.ClientAuthMessage{
		ClientType: ws.PHONE,
		ID:         401,
		Timestamp:  time.Now().Unix(),
		Token:      "tls-token",
	})
	if err != nil {
		t.Fatalf("序列化认证消息失败: %v", err)
	}
	frame, err := ws.NewClientAuthMessage(payload)
	if err != nil {
		t.Fatalf("构造认证帧失败: %v", err)
	}
	if err := conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("设置写截止时间失败: %v", err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, *frame.Message); err != nil {
		t.Fatalf("发送认证帧失败: %v", err)
	}
	client := waitChannel(t, authCh, "TLS 认证回调")
	if err := client.SendData(ws.SYS_MESSAGE, ws.EventMessage{
		EventName: "tls-event",
		Data:      []byte("secure"),
	}); err != nil {
		t.Fatalf("TLS 发送事件失败: %v", err)
	}
	gotFrame, err := readFrame(t, conn)
	if err != nil {
		t.Fatalf("TLS 读取帧失败: %v", err)
	}
	if gotFrame.Type != ws.SYS_MESSAGE {
		t.Fatalf("TLS 帧类型 = %v, want SYS_MESSAGE", gotFrame.Type)
	}
	event, err := ws.ParseEventMessage(*gotFrame.Data)
	if err != nil {
		t.Fatalf("TLS 解析事件失败: %v", err)
	}
	if event.EventName != "tls-event" || string(event.Data) != "secure" {
		t.Fatalf("TLS 事件 = %+v", event)
	}
}

func writeSelfSignedCert(t *testing.T, certFile, keyFile string) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("生成私钥失败: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		BasicConstraintsValid: true,
		IsCA:                  true,
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment |
			x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:    []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("创建证书失败: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("编码私钥失败: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatalf("写入证书失败: %v", err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatalf("写入私钥失败: %v", err)
	}
	return certPEM
}
