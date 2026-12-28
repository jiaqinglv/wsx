package ws

import (
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/clientstate"
)

// testClientConnState 构造与旧 Client 字面量语义一致的 ConnState 测试 owner。
func testClientConnState(status ClientStatus, isAuth, hasConn bool, name string, hb ...time.Time) *clientstate.ConnState {
	var cs clientstate.ConnState
	cs.SetConn(hasConn)
	cs.SetName(name)
	if isAuth {
		cs.SetAuth(true)
	}
	target := connStatusFromClient(status)
	if target != clientstate.ConnNoConn {
		cs.SetStatus(target)
	}
	if len(hb) > 0 {
		cs.SetHeartbeatTime(hb[0])
	}
	return &cs
}

// testSetClientStatus 兼容旧测试直接写状态字段的语义（在 ConnState owner 上迁移）。
func testSetClientStatus(c *Client, status ClientStatus) {
	if c == nil {
		return
	}
	c.connState.ForceStatus(connStatusFromClient(status))
}

// testSetClientAuth 兼容旧测试直接写 IsAuth 字段的语义。
func testSetClientAuth(c *Client, auth bool) {
	if c == nil {
		return
	}
	c.connState.SetAuth(auth)
}

// testSetClientHeartbeat 兼容旧测试直接写 HeartbeatTime 字段的语义。
func testSetClientHeartbeat(c *Client, hb time.Time) {
	if c == nil {
		return
	}
	c.connState.SetHeartbeatTime(hb)
}

// testSetClientConn 兼容旧测试直接写 Conn 字段的语义（同时同步存在标志）。
func testSetClientConn(c *Client, conn *websocket.Conn) {
	if c == nil {
		return
	}
	if c.rwMutex != nil && c.rwMutex.TryLock() {
		c.conn = conn
		c.rwMutex.Unlock()
	} else {
		c.conn = conn
	}
	c.connState.SetConn(conn != nil)
}

// testBumpClientAuthEpoch 兼容旧测试直接递增 authEpoch 的语义（通过 SetAuth 触发代次推进）。
func testBumpClientAuthEpoch(c *Client) uint64 {
	if c == nil {
		return 0
	}
	c.connState.SetAuth(c.connState.IsAuth())
	return c.connState.AuthEpoch()
}

// testSetClientConnectTime 同步兼容投影与 Identity owner 的连接时间。
func testSetClientConnectTime(c *Client, t time.Time) {
	if c == nil {
		return
	}
	c.ConnectTime = t
	c.setIdentityFields(func(f *clientstate.IdentityFields) { f.ConnectTime = t })
}
