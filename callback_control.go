// callback_control.go 实现 B17b 根包回调边界（opt-in）：
// OnHandshake 与入站消息回调共享 callbackcontrol.Controller 的超时/有界并发/统计，
// 单连接入站回调通过 Sequencer 保持顺序与背压；默认关闭时完全不创建 Controller/Sequencer。

package ws

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/jiaqinglv/wsx/internal/callbackcontrol"
)

const (
	defaultCallbackTimeout        = 10 * time.Second
	defaultCallbackMaxConcurrency = 64
)

// callbackControlEnabled 判断 Server 是否启用回调控制（默认关闭）。
func (ws *Server) callbackControlEnabled() bool {
	if ws == nil {
		return false
	}
	cfg := ws.configSnapshot()
	return cfg != nil && cfg.CallbackControlEnabled
}

// callbackTimeoutDuration 返回回调执行超时，未配置时回退默认 10 秒。
func (ws *Server) callbackTimeoutDuration() time.Duration {
	if cfg := ws.configSnapshot(); cfg != nil && cfg.CallbackTimeoutSeconds > 0 {
		return time.Duration(cfg.CallbackTimeoutSeconds) * time.Second
	}
	return defaultCallbackTimeout
}

// callbackMaxConcurrency 返回共享 Controller 容量，未配置时回退默认 64。
func callbackMaxConcurrency(cfg *WSConfig) int {
	if cfg != nil && cfg.CallbackMaxConcurrency > 0 {
		return cfg.CallbackMaxConcurrency
	}
	return defaultCallbackMaxConcurrency
}

// callbackController 惰性创建并返回共享 Controller；未启用时返回 nil 且不创建对象。
// 已创建后通过 atomic.Pointer 无锁读取，仅首次初始化/关闭标记需要互斥。
func (ws *Server) callbackController() *callbackcontrol.Controller {
	if ws == nil {
		return nil
	}
	cfg := ws.configSnapshot()
	if cfg == nil || !cfg.CallbackControlEnabled {
		return nil
	}
	if ctrl := ws.callbackCtrl.Load(); ctrl != nil {
		return ctrl
	}
	ws.callbackControlMu.Lock()
	defer ws.callbackControlMu.Unlock()
	if ctrl := ws.callbackCtrl.Load(); ctrl != nil {
		return ctrl
	}
	ctrl, _ := callbackcontrol.New(callbackMaxConcurrency(cfg))
	if ws.callbackCtrlClosed {
		ctrl.Close()
	}
	ws.callbackCtrl.Store(ctrl)
	return ctrl
}

// closeCallbackController 幂等关闭共享 Controller，使后续回调被拒绝且不阻塞已运行回调。
func (ws *Server) closeCallbackController() {
	if !ws.callbackControlEnabled() {
		return
	}
	ws.callbackControlMu.Lock()
	ws.callbackCtrlClosed = true
	ctrl := ws.callbackCtrl.Load()
	ws.callbackControlMu.Unlock()
	if ctrl != nil {
		ctrl.Close()
	}
}

// invokeOnHandshake 执行 OnHandshake。回调在隔离的请求克隆与独立 ReplyHeader 副本上运行：
// 仅在回调成功返回后合并 operation/reply header；超时/panic/错误均返回错误并丢弃独立副本，
// 避免残留回调继续写共享 Transport/Request 产生数据竞争。默认关闭控制时同步执行且
// panic 同样 fail-closed 返回错误。
func (ws *Server) invokeOnHandshake(req *http.Request, tr *Transport) error {
	if ws == nil || ws.OnHandshake == nil {
		return nil
	}
	if tr == nil {
		return errors.New("handshake transport is nil")
	}
	// 回调运行在独立 Transport 与克隆的请求/响应头上，成功后才合并回真实 Transport。
	responseSnapshot := tr.ReplyHeaderHTTP()
	var reqHeader http.Header
	if req != nil {
		reqHeader = req.Header.Clone()
	}
	cbTr := newTransport(
		tr.Endpoint(),
		tr.Operation(),
		reqHeader,
		responseSnapshot,
		nil,
		tr.PathTemplate(),
	)
	// runCallback 复用回调副本并捕获 panic；cbTr 在回调期间刷新当前请求引用。
	runCallback := func(ctx context.Context, gid uint64) error {
		cbReq := req
		if req != nil {
			cbReq = req.Clone(ctx)
			cbReq = cbReq.WithContext(NewServerContext(ctx, cbTr))
			cbTr.SetRequest(cbReq)
		}
		cbErr, panicErr := ws.runServerCallbackErrWithGID("Server.OnHandshake", gid, func() error {
			ws.OnHandshake(cbReq, cbTr.ReplyHeader())
			return nil
		})
		if panicErr != nil {
			return panicErr
		}
		return cbErr
	}
	mergeResult := func() {
		tr.SetOperation(cbTr.Operation())
		tr.ReplaceReplyHeader(cbTr.ReplyHeaderHTTP())
	}

	// 未启用回调控制时保持同步执行；超时/panic/错误均丢弃副本并失败关闭。
	ctrl := ws.callbackController()
	if ctrl == nil {
		ctx := context.Background()
		if req != nil {
			ctx = req.Context()
		}
		if err := runCallback(ctx, currentGoroutineID()); err != nil {
			safeLogError(ws.loggerOrDefault(), "on handshake callback failed", "error", err)
			return err
		}
		mergeResult()
		return nil
	}

	timeout := ws.callbackTimeoutDuration()
	baseCtx := context.Background()
	if req != nil {
		baseCtx = req.Context()
	}
	// 启用控制后经有界并发执行器运行；超时/拒绝直接返回，不合并回调对副本的副作用。
	ctx, cancel := context.WithTimeout(baseCtx, timeout)
	defer cancel()
	resultCh := make(chan error, 1)
	if err := ctrl.DoWithGID(baseCtx, timeout, func(gid uint64) {
		resultCh <- runCallback(ctx, gid)
	}); err != nil {
		safeLogError(ws.loggerOrDefault(), "on handshake callback failed", "error", err)
		return err
	}
	cbErr := <-resultCh
	if cbErr != nil {
		safeLogError(ws.loggerOrDefault(), "on handshake callback failed", "error", cbErr)
		return cbErr
	}
	mergeResult()
	return nil
}

// callbackSequencer 返回当前连接的入站回调 Sequencer；未启用回调控制时返回 nil。
func (c *Client) callbackSequencer() *callbackcontrol.Sequencer {
	if c == nil || c.WSServer == nil {
		return nil
	}
	ctrl := c.WSServer.callbackController()
	if ctrl == nil {
		return nil
	}
	if seq := c.callbackSeqPtr.Load(); seq != nil {
		return seq
	}
	c.callbackControlMu.Lock()
	defer c.callbackControlMu.Unlock()
	seq := c.callbackSeqPtr.Load()
	if seq == nil {
		c.callbackSeq = callbackcontrol.NewSequencer(ctrl)
		if c.callbackSeqClosed {
			c.callbackSeq.Close()
		}
		c.callbackSeqPtr.Store(c.callbackSeq)
		seq = c.callbackSeq
	}
	return seq
}

// closeCallbackSequencer 在连接关闭时关闭 Sequencer，拒绝后续/排队回调并中断准入等待。
func (c *Client) closeCallbackSequencer() {
	if c == nil {
		return
	}
	if c.WSServer == nil || !c.WSServer.callbackControlEnabled() {
		return
	}
	c.callbackControlMu.Lock()
	c.callbackSeqClosed = true
	seq := c.callbackSeq
	c.callbackControlMu.Unlock()
	if seq != nil {
		seq.Close()
	}
}

// reportCallbackOutcome 保持既有回调 panic/错误统一上报 CALLBACK_ERROR 的语义。
func (c *Client) reportCallbackOutcome(cbErr, panicErr error) {
	if panicErr != nil {
		cbErr = panicErr
	}
	if cbErr != nil {
		c.reportError(CALLBACK_ERROR, cbErr)
	}
}

// runInboundCallback 执行入站消息回调；默认关闭时走原同步路径，
// 启用后通过 per-client Sequencer 串行并共享 Controller 限流/超时/统计。
func (c *Client) runInboundCallback(where string, gid uint64, fn func() error) {
	if c == nil || c.WSServer == nil {
		return
	}
	s := c.WSServer
	seq := c.callbackSequencer()
	if seq == nil {
		cbErr, panicErr := s.runServerCallbackErrWithGID(where, gid, fn)
		c.reportCallbackOutcome(cbErr, panicErr)
		return
	}
	timeout := s.callbackTimeoutDuration()
	if err := seq.DoWithGID(context.Background(), timeout, func(execGID uint64) {
		cbErr, panicErr := s.runServerCallbackErrWithGID(where, execGID, fn)
		c.reportCallbackOutcome(cbErr, panicErr)
	}); err != nil {
		c.reportError(CALLBACK_ERROR, fmt.Errorf("%s callback: %w", where, err))
	}
}
