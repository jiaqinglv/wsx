package ws

import "context"

// callbackContextKey 是回调上下文令牌的私有 context key 类型，避免与其他包/调用方
// 注入的 context value 冲突。
type callbackContextKey struct{}

// callbackContextToken 绑定创建它的 Server、活跃回调 goroutine ID 与该次回调调用的 scope ID。
// 令牌不注册到任何全局表，只随 context 树传播；是否有效通过在所属 Server 的
// callbackGoroutines 中实时查询 goroutine ID + scope ID 决定，因此回调返回后自动失效，
// 即使 goroutine ID 之后被新的回调复用，旧令牌也不会复活。
type callbackContextToken struct {
	server  *Server
	gid     uint64
	scopeID uint64
}

// activeFor 判断令牌是否属于 s 且其绑定的回调 goroutine/调用仍处于活跃回调执行期。
func (t *callbackContextToken) activeFor(s *Server) bool {
	return t != nil && s != nil && t.server == s && t.gid != 0 && t.scopeID != 0 &&
		s.callbackGoroutines.hasScopeID(t.gid, t.scopeID)
}

// CallbackContext 返回携带显式回调作用域令牌的派生 context，供回调内启动的子 goroutine
// 调用 Server.Stop(ctx) 时被识别为回调内重入并返回 ErrStopFromCallback；不引入
// goroutine-local 魔法，未通过本 API 传递 context 的子 goroutine 无法被识别，仍受
// StopTimeout/ctx 截止时间约束。
//
// 语义：
//   - 仅当在“当前 goroutine 正在执行该 Server 的已跟踪用户回调”（callbackGoroutines/
//     inUserCallback 语义，覆盖 OnConnect/OnBinaryMessage/OnEventMessage/OnClosed 等）
//     中调用时，返回 parent 的派生 context（保留 parent 的取消/截止时间/值，令牌作为
//     context value 被 WithCancel/WithValue/WithTimeout 等派生 context 继承）；
//   - 不在该 Server 的回调中、或在另一个 Server 的回调中调用时，原样返回 parent（不附加令牌）；
//   - nil Server：原样返回 parent；
//   - parent 为 nil：仅在活跃回调内按 context.Background() 处理以承载令牌；否则原样返回 nil。
//   - 令牌绑定调用时的回调 goroutine 与该次回调调用：回调返回后令牌立即失效（即使子 goroutine
//     仍持有该 context，或同一 goroutine ID 之后被新的回调复用），之后用该 ctx 调用 Stop
//     按普通外部调用处理；令牌也不会影响其他 Server 的 Stop。
func (ws *Server) CallbackContext(parent context.Context) context.Context {
	if ws == nil {
		return parent
	}
	gid := currentGoroutineID()
	scopeID := ws.callbackGoroutines.activeScopeID(gid)
	if scopeID == 0 {
		return parent
	}
	if parent == nil {
		parent = context.Background()
	}
	return context.WithValue(parent, callbackContextKey{}, &callbackContextToken{
		server:  ws,
		gid:     gid,
		scopeID: scopeID,
	})
}

// hasActiveCallbackContext 判断 ctx 是否携带属于当前 Server 且仍活跃的回调令牌。
// nil Server/ctx、普通 ctx、跨 Server 令牌、回调返回后逃逸的令牌均返回 false；
// 纯查询，不修改状态也不启动 goroutine。
func (ws *Server) hasActiveCallbackContext(ctx context.Context) bool {
	if ws == nil || ctx == nil {
		return false
	}
	token, _ := ctx.Value(callbackContextKey{}).(*callbackContextToken)
	return token.activeFor(ws)
}
