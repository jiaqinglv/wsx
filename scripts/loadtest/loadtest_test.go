package main

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	ws "github.com/jiaqinglv/wsx"
)

func TestParseStages(t *testing.T) {
	got, err := parseStages("100, 300,1000,2000,5000")
	if err != nil {
		t.Fatalf("parseStages valid error: %v", err)
	}
	want := []int{100, 300, 1000, 2000, 5000}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("parseStages = %v, want %v", got, want)
	}
	bad := []string{"", "  ", "1,,2", "1,a", "0", "-1", "10,10", "10,5"}
	for _, raw := range bad {
		if _, err := parseStages(raw); err == nil {
			t.Errorf("parseStages(%q) expected error", raw)
		}
	}
}

func TestResolveConfigPathAndProfile(t *testing.T) {
	cases := []struct {
		profile string
		path    string
		want    string
	}{
		{"security", "", "example/config.security.json"},
		{"performance", "", "example/config.performance.json"},
		{"security", "custom.json", "custom.json"},
	}
	for _, tc := range cases {
		got, err := resolveConfigPath(tc.profile, tc.path)
		if err != nil {
			t.Fatalf("resolveConfigPath(%q,%q): %v", tc.profile, tc.path, err)
		}
		if got != tc.want {
			t.Errorf("resolveConfigPath(%q,%q) = %q, want %q", tc.profile, tc.path, got, tc.want)
		}
	}
	if _, err := resolveConfigPath("unknown", ""); err == nil {
		t.Error("unknown profile should fail")
	}
	if err := validateMode("load"); err != nil {
		t.Errorf("load mode should be valid: %v", err)
	}
	if err := validateMode("ramp"); err != nil {
		t.Errorf("ramp mode should be valid: %v", err)
	}
	if err := validateMode("bogus"); err == nil {
		t.Error("bogus mode should fail")
	}
}

func TestDialTarget(t *testing.T) {
	cases := []struct {
		addr    string
		tls     bool
		host    string
		connURL string
	}{
		{"0.0.0.0:8080", false, "127.0.0.1:8080", "ws://127.0.0.1:8080/"},
		{"0.0.0.0:8443", true, "127.0.0.1:8443", "wss://127.0.0.1:8443/"},
		{"127.0.0.1:9000", false, "127.0.0.1:9000", "ws://127.0.0.1:9000/"},
		{":8081", true, "127.0.0.1:8081", "wss://127.0.0.1:8081/"},
	}
	for _, tc := range cases {
		host, rawURL, err := dialTarget(tc.addr, tc.tls)
		if err != nil {
			t.Fatalf("dialTarget(%q): %v", tc.addr, err)
		}
		if host != tc.host || rawURL != tc.connURL {
			t.Errorf("dialTarget(%q,%v) = (%q,%q), want (%q,%q)", tc.addr, tc.tls, host, rawURL, tc.host, tc.connURL)
		}
	}
	if _, _, err := dialTarget("no-port", false); err == nil {
		t.Error("invalid addr should fail")
	}
}

func TestEchoPayloadLengthAndParse(t *testing.T) {
	payload := makeEchoPayload(1001, 42)
	if len(payload) != echoPayloadLen {
		t.Fatalf("echo payload length = %d, want %d", len(payload), echoPayloadLen)
	}
	var p echoPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		t.Fatalf("unmarshal echo payload: %v", err)
	}
	if p.ID != 1001 || p.Seq != 42 || p.TS <= 0 {
		t.Fatalf("unexpected payload fields: %+v", p)
	}
	if time.Since(time.Unix(0, p.TS)) < 0 {
		t.Error("payload timestamp should not be in the future")
	}
	if got := makeEchoPayload(99, 1234567); len(got) != echoPayloadLen {
		t.Errorf("larger ids payload length = %d, want %d", len(got), echoPayloadLen)
	}
	for _, size := range []int{0, 64, 1024, 65536} {
		got := makeEchoPayloadWithSize(7, 9, size)
		if size >= len(`{"id":7,"seq":9,"ts":0,"pad":""}`) && len(got) != size {
			t.Errorf("echo payload size %d = %d, want %d", size, len(got), size)
		}
		var p echoPayload
		if err := json.Unmarshal(got, &p); err != nil {
			t.Fatalf("unmarshal sized echo payload %d: %v", size, err)
		}
		if p.ID != 7 || p.Seq != 9 {
			t.Errorf("sized echo payload %d fields = %+v", size, p)
		}
	}
	for _, size := range []int{0, 64, 1024, 65536} {
		bp := makeBroadcastPayload(123, time.Now().UnixNano(), size)
		raw, err := json.Marshal(bp)
		if err != nil {
			t.Fatalf("marshal broadcast payload %d: %v", size, err)
		}
		if size >= 1024 && len(raw) != size {
			t.Errorf("broadcast payload size %d = %d, want %d", size, len(raw), size)
		}
		if size == echoPayloadLen && len(raw) > echoPayloadLen {
			t.Errorf("default broadcast payload = %d, want <= %d", len(raw), echoPayloadLen)
		}
		var parsed broadcastPayload
		if err := json.Unmarshal(raw, &parsed); err != nil {
			t.Fatalf("unmarshal broadcast payload %d: %v", size, err)
		}
		if parsed.Kind != "broadcast" || parsed.Seq != 123 {
			t.Errorf("broadcast payload %d fields = %+v", size, parsed)
		}
	}
}

func TestPercentileAndPct(t *testing.T) {
	vals := make([]int64, 100)
	for i := range vals {
		vals[i] = int64(i + 1)
	}
	if got := percentile(vals, 50); got != 50 {
		t.Errorf("p50 = %d, want 50", got)
	}
	if got := percentile(vals, 95); got != 95 {
		t.Errorf("p95 = %d, want 95", got)
	}
	if got := percentile(vals, 99); got != 99 {
		t.Errorf("p99 = %d, want 99", got)
	}
	if got := percentile(nil, 50); got != 0 {
		t.Errorf("empty percentile = %d, want 0", got)
	}
	if got := pct(0, 0); got != 100 {
		t.Errorf("pct(0,0) = %v, want 100", got)
	}
	if got := pct(9, 10); got != 90 {
		t.Errorf("pct(9,10) = %v, want 90", got)
	}
	if got := pct(11, 10); got != 100 {
		t.Errorf("pct(11,10) = %v, want 100", got)
	}
}

func TestParseConfigValidation(t *testing.T) {
	cfg, err := parseConfig([]string{"-profile", "performance", "-mode", "load", "-clients", "8", "-duration", "2s", "-rate", "200"})
	if err != nil {
		t.Fatalf("parseConfig valid: %v", err)
	}
	if cfg.configPath != "example/config.performance.json" || cfg.clients != 8 {
		t.Fatalf("unexpected config: %+v", cfg)
	}
	if cfg.dialRate != 0 {
		t.Fatalf("default dialRate = %d, want 0", cfg.dialRate)
	}
	if cfg.broadcastSettleTimeout != 10*time.Second {
		t.Fatalf("default broadcastSettleTimeout = %v, want 10s", cfg.broadcastSettleTimeout)
	}
	if cfg.echoPayloadSize != echoPayloadLen || cfg.broadcastPayloadSize != echoPayloadLen || cfg.slowEchoPayloadSize != 0 {
		t.Fatalf("default payload sizes = (%d,%d,%d), want (64,64,0)", cfg.echoPayloadSize, cfg.broadcastPayloadSize, cfg.slowEchoPayloadSize)
	}
	if cfg.writeModel != "" || cfg.writeWorkers != 0 {
		t.Fatalf("default write overrides = (%q,%d), want (\"\",0)", cfg.writeModel, cfg.writeWorkers)
	}
	poolCfg, err := parseConfig([]string{"-profile", "performance", "-mode", "load", "-clients", "8", "-duration", "2s", "-rate", "200", "-write-model", "pool", "-write-workers", "8"})
	if err != nil {
		t.Fatalf("parseConfig write pool: %v", err)
	}
	if poolCfg.writeModel != "pool" || poolCfg.writeWorkers != 8 {
		t.Fatalf("write overrides = (%q,%d), want (pool,8)", poolCfg.writeModel, poolCfg.writeWorkers)
	}
	perconnCfg, err := parseConfig([]string{"-role", "client", "-server-url", "ws://127.0.0.1:18080/", "-profile", "performance", "-mode", "load", "-clients", "4", "-duration", "1s", "-rate", "10", "-write-model", "perconn", "-write-workers", "64"})
	if err != nil {
		t.Fatalf("parseConfig client write overrides: %v", err)
	}
	if perconnCfg.writeModel != "perconn" || perconnCfg.writeWorkers != 64 {
		t.Fatalf("client write overrides = (%q,%d), want (perconn,64)", perconnCfg.writeModel, perconnCfg.writeWorkers)
	}
	rateCfg, err := parseConfig([]string{"-profile", "performance", "-mode", "load", "-clients", "8", "-duration", "2s", "-rate", "200", "-dial-rate", "100"})
	if err != nil {
		t.Fatalf("parseConfig dial-rate: %v", err)
	}
	if rateCfg.dialRate != 100 {
		t.Fatalf("dialRate = %d, want 100", rateCfg.dialRate)
	}
	payloadCfg, err := parseConfig([]string{"-profile", "performance", "-mode", "ramp", "-stages", "10", "-hold", "1s", "-echo-payload-size", "128", "-broadcast-payload-size", "1048576", "-slow-echo-payload-size", "65536"})
	if err != nil {
		t.Fatalf("parseConfig payload sizes: %v", err)
	}
	if payloadCfg.echoPayloadSize != 128 || payloadCfg.broadcastPayloadSize != maxPayloadSize || payloadCfg.slowEchoPayloadSize != 65536 {
		t.Fatalf("payload sizes = (%d,%d,%d)", payloadCfg.echoPayloadSize, payloadCfg.broadcastPayloadSize, payloadCfg.slowEchoPayloadSize)
	}
	rampCfg, err := parseConfig([]string{"-profile", "security", "-mode", "ramp", "-stages", "10,20", "-hold", "1s"})
	if err != nil {
		t.Fatalf("parseConfig ramp: %v", err)
	}
	if !reflect.DeepEqual(rampCfg.stages, []int{10, 20}) {
		t.Fatalf("stages = %v", rampCfg.stages)
	}
	srcCfg, err := parseConfig([]string{"-role", "client", "-profile", "performance", "-server-url", "ws://127.0.0.1:18080/", "-mode", "ramp", "-stages", "10", "-hold", "1s", "-source-ips", "127.0.0.1, 127.0.0.2", "-max-goroutines", "300000"})
	if err != nil {
		t.Fatalf("parseConfig source-ips: %v", err)
	}
	if len(srcCfg.sourceIPs) != 2 || srcCfg.sourceIPs[0].String() != "127.0.0.1" || srcCfg.sourceIPs[1].String() != "127.0.0.2" || srcCfg.maxGoroutines != 300000 {
		t.Fatalf("unexpected source config: %+v", srcCfg)
	}
	badArgs := [][]string{
		{"-mode", "bogus"},
		{"-profile", "nope"},
		{"-mode", "load", "-clients", "0"},
		{"-mode", "load", "-duration", "0s"},
		{"-mode", "load", "-rate", "0"},
		{"-mode", "ramp", "-stages", "20,10"},
		{"-mode", "ramp", "-hold", "0s"},
		{"-cert", "only-cert"},
		{"-broadcast-interval", "0s"},
		{"-broadcast-settle-timeout", "0s"},
		{"-broadcast-settle-timeout", "-1s"},
		{"-source-ips", "127.0.0.1,bad-ip"},
		{"-source-ips", "127.0.0.1,"},
		{"-max-goroutines", "0"},
		{"-role", "server", "-source-ips", "127.0.0.1"},
		{"-mode", "load", "-dial-rate", "-1"},
		{"-mode", "load", "-dial-rate", "abc"},
		{"-role", "server", "-dial-rate", "100"},
		{"-write-model", "bogus"},
		{"-write-workers", "-1"},
		{"-write-workers", "65"},
		{"-write-workers", "abc"},
		{"-echo-payload-size", "-1"},
		{"-echo-payload-size", "1048577"},
		{"-broadcast-payload-size", "-1"},
		{"-broadcast-payload-size", "1048577"},
		{"-slow-echo-payload-size", "-1"},
		{"-slow-echo-payload-size", "1048577"},
	}
	for _, args := range badArgs {
		if _, err := parseConfig(args); err == nil {
			t.Errorf("parseConfig(%v) expected error", args)
		}
	}
}

func TestRoleAndSplitConfigValidation(t *testing.T) {
	for _, role := range []string{"all", "server", "client"} {
		if err := validateRole(role); err != nil {
			t.Errorf("validateRole(%q) unexpected error: %v", role, err)
		}
	}
	if err := validateRole("bogus"); err == nil {
		t.Error("validateRole(bogus) should fail")
	}

	srv, err := parseConfig([]string{"-role", "server", "-profile", "performance", "-listen", "127.0.0.1:18080", "-stats-interval", "250ms", "-server-duration", "2s"})
	if err != nil {
		t.Fatalf("parseConfig server role: %v", err)
	}
	if srv.role != "server" || srv.listen != "127.0.0.1:18080" || srv.statsInterval != 250*time.Millisecond || srv.serverDuration != 2*time.Second {
		t.Fatalf("unexpected server config: %+v", srv)
	}

	cli, err := parseConfig([]string{"-role", "client", "-profile", "performance", "-server-url", "ws://127.0.0.1:18080/", "-mode", "load", "-clients", "4", "-duration", "1s", "-rate", "10"})
	if err != nil {
		t.Fatalf("parseConfig client role: %v", err)
	}
	if cli.role != "client" || cli.serverURL != "ws://127.0.0.1:18080/" || cli.clients != 4 {
		t.Fatalf("unexpected client config: %+v", cli)
	}

	cliRate, err := parseConfig([]string{"-role", "client", "-profile", "performance", "-server-url", "ws://127.0.0.1:18080/", "-mode", "load", "-clients", "4", "-duration", "1s", "-rate", "10", "-dial-rate", "25"})
	if err != nil {
		t.Fatalf("parseConfig client role dial-rate: %v", err)
	}
	if cliRate.dialRate != 25 {
		t.Fatalf("client dialRate = %d, want 25", cliRate.dialRate)
	}

	badArgs := [][]string{
		{"-role", "bogus"},
		{"-role", "server", "-server-url", "ws://127.0.0.1:1/"},
		{"-role", "client", "-listen", "127.0.0.1:1"},
		{"-role", "client", "-server-url", "http://127.0.0.1:1/"},
		{"-role", "client", "-server-url", "ws://"},
		{"-role", "server", "-stats-interval=-1s"},
		{"-role", "server", "-server-duration=-1s"},
		{"-profile", "performance", "-mode", "ramp", "-stages", "10", "-hold", "5s", "-broadcast-interval", "1ms"},
		{"-role", "server", "-listen", "bad"},
		{"-role", "server", "-mode", "bogus"},
	}
	for _, args := range badArgs {
		if _, err := parseConfig(args); err == nil {
			t.Errorf("parseConfig(%v) expected error", args)
		}
	}
}

func TestWritePoolOverrides(t *testing.T) {
	if err := validateWriteModel(""); err != nil {
		t.Errorf("empty write model should be valid: %v", err)
	}
	for _, model := range []string{"perconn", "pool"} {
		if err := validateWriteModel(model); err != nil {
			t.Errorf("validateWriteModel(%q): %v", model, err)
		}
	}
	if err := validateWriteModel("bogus"); err == nil {
		t.Error("bogus write model should fail")
	}

	wsCfg := &ws.WSConfig{Addr: "127.0.0.1:0", WriterPoolEnabled: true, WriterPoolWorkers: 6}
	applyWritePoolOverrides(&config{}, wsCfg)
	if !wsCfg.WriterPoolEnabled || wsCfg.WriterPoolWorkers != 6 {
		t.Fatalf("empty overrides mutated config: %+v", wsCfg)
	}
	applyWritePoolOverrides(&config{writeModel: "perconn"}, wsCfg)
	if wsCfg.WriterPoolEnabled || wsCfg.WriterPoolWorkers != 6 {
		t.Fatalf("perconn override mismatch: %+v", wsCfg)
	}
	applyWritePoolOverrides(&config{writeModel: "pool", writeWorkers: 12}, wsCfg)
	if !wsCfg.WriterPoolEnabled || wsCfg.WriterPoolWorkers != 12 {
		t.Fatalf("pool override mismatch: %+v", wsCfg)
	}
	if got := effectiveWriteModel(wsCfg); got != "pool" {
		t.Fatalf("effectiveWriteModel = %q, want pool", got)
	}
	if got := writePoolConfigFields(wsCfg); got != "write_model=pool write_pool_workers=12" {
		t.Fatalf("writePoolConfigFields = %q", got)
	}
	if got := effectiveWriteModel(nil); got != "perconn" {
		t.Fatalf("effectiveWriteModel(nil) = %q, want perconn", got)
	}
}

func TestResolveClientTarget(t *testing.T) {
	cases := []struct {
		serverURL string
		addr      string
		tls       bool
		target    string
		connURL   string
		authMode  string
	}{
		{"ws://127.0.0.1:18080/", "", false, "127.0.0.1:18080", "ws://127.0.0.1:18080/", "ws"},
		{"wss://localhost:18443/", "", false, "localhost:18443", "wss://localhost:18443/", "wss"},
		{"", "0.0.0.0:8080", false, "127.0.0.1:8080", "ws://127.0.0.1:8080/", "ws"},
		{"", "0.0.0.0:8443", true, "127.0.0.1:8443", "wss://127.0.0.1:8443/", "wss"},
	}
	for _, tc := range cases {
		target, connURL, mode, err := resolveClientTarget(tc.serverURL, tc.addr, tc.tls)
		if err != nil {
			t.Fatalf("resolveClientTarget(%q,%q,%v): %v", tc.serverURL, tc.addr, tc.tls, err)
		}
		if target != tc.target || connURL != tc.connURL || mode != tc.authMode {
			t.Errorf("resolveClientTarget(%q,%q,%v) = (%q,%q,%q), want (%q,%q,%q)",
				tc.serverURL, tc.addr, tc.tls, target, connURL, mode, tc.target, tc.connURL, tc.authMode)
		}
	}
	for _, raw := range []string{"http://127.0.0.1:1/", "ws://", "not-a-url"} {
		if _, _, _, err := resolveClientTarget(raw, "127.0.0.1:1", false); err == nil {
			t.Errorf("resolveClientTarget(%q) expected error", raw)
		}
	}
}

func TestBroadcastSeqWindow(t *testing.T) {
	var c counters
	c.beginBroadcastWindow()
	if got := c.broadcastRounds(); got != 0 {
		t.Fatalf("empty window rounds = %d, want 0", got)
	}
	if !c.observeBroadcastSeq(10) || !c.observeBroadcastSeq(11) {
		t.Fatal("new window seq should be accepted")
	}
	if got := c.broadcastRounds(); got != 2 {
		t.Fatalf("rounds = %d, want 2", got)
	}

	// 重置窗口后忽略上一窗最后序号及紧邻的下一序号，避免跨窗口半条广播造成误判。
	c.resetTraffic()
	c.beginBroadcastWindow()
	if c.observeBroadcastSeq(11) || c.observeBroadcastSeq(12) {
		t.Fatal("seq <= base should be ignored after window reset")
	}
	if !c.observeBroadcastSeq(13) || !c.observeBroadcastSeq(15) {
		t.Fatal("seq beyond base should be accepted")
	}
	if got := c.broadcastRounds(); got != 3 {
		t.Fatalf("rounds after gap = %d, want 3", got)
	}
}

func TestBroadcastSeqCutoff(t *testing.T) {
	var c counters
	c.beginBroadcastWindow()
	if !c.acceptBroadcastSeq(0) || !c.acceptBroadcastSeq(5) {
		t.Fatal("unfrozen window should accept seq")
	}
	c.observeBroadcastSeq(4)
	c.observeBroadcastSeq(5)
	if got := c.freezeBroadcastCutoff(); got != 5 {
		t.Fatalf("freeze cutoff = %d, want 5", got)
	}
	if !c.acceptBroadcastSeq(5) {
		t.Fatal("seq at cutoff should be accepted")
	}
	if c.acceptBroadcastSeq(6) {
		t.Fatal("seq beyond cutoff should be rejected")
	}
	if c.observeBroadcastSeq(6) {
		t.Fatal("seq beyond frozen cutoff should not enter window")
	}
	// 即使 maxWin 被并发推进，冻结后统计范围仍钳制在 cutoff。
	c.bcastMaxWin.Store(9)
	if got := c.broadcastRounds(); got != 2 {
		t.Fatalf("frozen rounds = %d, want 2 (clamped to cutoff 5)", got)
	}
	c.beginBroadcastWindow()
	if !c.acceptBroadcastSeq(6) {
		t.Fatal("new window should clear cutoff")
	}
	// 冻结时尚未收到任何广播：cutoff=0 但必须拒绝冻结后全部序号。
	var empty counters
	empty.beginBroadcastWindow()
	if got := empty.freezeBroadcastCutoff(); got != 0 {
		t.Fatalf("empty freeze cutoff = %d, want 0", got)
	}
	if empty.acceptBroadcastSeq(1) || empty.observeBroadcastSeq(1) {
		t.Fatal("post-freeze broadcast should be rejected when frozen at 0")
	}
	if recv, expected := empty.broadcastWindowStats(10); recv != 0 || expected != 0 {
		t.Fatalf("empty frozen stats = %d/%d, want 0/0", recv, expected)
	}
	// 在 accept 与 observe 之间发生冻结：observe 必须被拒，不能污染窗口/原始计数。
	var racy counters
	racy.beginBroadcastWindow()
	if !racy.acceptBroadcastSeq(5) {
		t.Fatal("pre-freeze accept should pass")
	}
	if got := racy.freezeBroadcastCutoff(); got != 0 {
		t.Fatalf("racy freeze cutoff = %d, want 0", got)
	}
	if racy.observeBroadcastSeq(5) {
		t.Fatal("observe after freeze must be rejected")
	}
	if recv, expected := racy.broadcastWindowStats(10); recv != 0 || expected != 0 {
		t.Fatalf("racy window stats = %d/%d, want 0/0", recv, expected)
	}
}

func TestBroadcastWindowReceiptStats(t *testing.T) {
	var c counters
	c.bcastMaxEver.Store(8) // base = 9；seq 10 为紧邻基准的起始边界半轮
	c.beginBroadcastWindow()
	for seq := uint64(10); seq <= 13; seq++ {
		if !c.observeBroadcastSeq(seq) {
			t.Fatalf("seq %d should be accepted", seq)
		}
	}
	// 起始半轮只有 3 个收件人，应被剔除；后续 11..13 完整。
	for i := 0; i < 3; i++ {
		c.recordBroadcastReceipt(10)
	}
	for seq := uint64(11); seq <= 13; seq++ {
		for i := 0; i < 5; i++ {
			c.recordBroadcastReceipt(seq)
		}
	}
	recv, expected := c.broadcastWindowStats(5)
	if recv != 15 || expected != 15 {
		t.Fatalf("window stats = %d/%d, want 15/15 (leading partial excluded)", recv, expected)
	}
	if !c.broadcastWindowDrained(5) {
		t.Fatal("window should be drained when all counted rounds complete")
	}
	// 中间轮缺 1 人：仍按完整轮期望统计，拉低完整率并被判定未排空。
	c.recordBroadcastReceipt(13) // 模拟重复/超额不应超过 fast
	c.bcastReceipts[12%uint64(len(c.bcastReceipts))].Store(12<<32 | 4)
	recv, expected = c.broadcastWindowStats(5)
	if recv != 14 || expected != 15 {
		t.Fatalf("partial middle round stats = %d/%d, want 14/15", recv, expected)
	}
	if c.broadcastWindowDrained(5) {
		t.Fatal("window with partial counted round should not be drained")
	}
	// 全部轮次都未收齐时回退为完整期望，避免静默 100%。
	var allPartial counters
	allPartial.beginBroadcastWindow()
	allPartial.observeBroadcastSeq(20)
	allPartial.observeBroadcastSeq(21)
	allPartial.recordBroadcastReceipt(20)
	allPartial.recordBroadcastReceipt(21)
	if recv, expected = allPartial.broadcastWindowStats(5); recv != 2 || expected != 10 {
		t.Fatalf("all-partial stats = %d/%d, want 2/10", recv, expected)
	}
}

func recordBroadcastRound(t *testing.T, c *counters, seq uint64, receipts int) {
	t.Helper()
	if !c.observeBroadcastSeq(seq) {
		t.Fatalf("seq %d should be accepted by window", seq)
	}
	for i := 0; i < receipts; i++ {
		c.recordBroadcastReceipt(seq)
	}
}

func TestBroadcastSettleExcludesPreHoldPartials(t *testing.T) {
	var c counters
	const fast = uint64(5)
	// 上一档 hold 结束后的冻结状态，爬坡期间新序号被冻结丢弃。
	c.bcastMaxEver.Store(40)
	c.bcastCutoff.Store(40)
	c.bcastFrozen.Store(true)
	startMax := c.startBroadcastSettle()
	if startMax != 40 {
		t.Fatalf("settle startMax = %d, want 40", startMax)
	}
	// 收敛期间多轮爬坡残留半轮，序号远超旧 base+2 边界。
	for _, p := range []struct {
		seq  uint64
		recv int
	}{{100, 4}, {101, 3}, {102, 4}} {
		recordBroadcastRound(t, &c, p.seq, p.recv)
	}
	if got := c.broadcastSettleCandidate(startMax, fast); got != 0 {
		t.Fatalf("partial pre-hold rounds should not settle, got seq %d", got)
	}
	recordBroadcastRound(t, &c, 103, int(fast))
	if got := c.broadcastSettleCandidate(startMax, fast); got != 103 {
		t.Fatalf("settle candidate = %d, want complete round 103", got)
	}
	c.resetTraffic()
	c.beginBroadcastWindowAfter(103)
	for _, seq := range []uint64{104, 105} {
		recordBroadcastRound(t, &c, seq, int(fast))
	}
	recv, expected := c.broadcastWindowStats(fast)
	if recv != 10 || expected != 10 {
		t.Fatalf("post-settle window stats = %d/%d, want 10/10", recv, expected)
	}
	if rounds := c.broadcastRounds(); rounds != 2 {
		t.Fatalf("post-settle rounds = %d, want 2", rounds)
	}
	if !c.broadcastWindowDrained(fast) {
		t.Fatal("post-settle window should be drained")
	}
	// 收敛前轮次的迟到帧不应再进入窗口。
	if c.observeBroadcastSeq(102) {
		t.Fatal("seq <= settled base should be ignored")
	}
	c.recordBroadcastReceipt(102)
	if recv, expected = c.broadcastWindowStats(fast); recv != 10 || expected != 10 {
		t.Fatalf("late pre-hold receipt changed stats: %d/%d", recv, expected)
	}
}

func TestBroadcastSettlePreservesMidWindowLoss(t *testing.T) {
	var c counters
	const fast = uint64(5)
	startMax := c.startBroadcastSettle()
	recordBroadcastRound(t, &c, 50, int(fast))
	if got := c.broadcastSettleCandidate(startMax, fast); got != 50 {
		t.Fatalf("settle candidate = %d, want 50", got)
	}
	c.resetTraffic()
	c.beginBroadcastWindowAfter(50)
	recordBroadcastRound(t, &c, 51, int(fast))
	recordBroadcastRound(t, &c, 52, int(fast)-1) // 窗口内真实缺失 1 个 fast 客户端
	recordBroadcastRound(t, &c, 53, int(fast))
	recv, expected := c.broadcastWindowStats(fast)
	if recv != 14 || expected != 15 {
		t.Fatalf("mid-window loss stats = %d/%d, want 14/15", recv, expected)
	}
	if c.broadcastWindowDrained(fast) {
		t.Fatal("mid-window missing round should not be drained")
	}
}

func TestBroadcastSettleCandidateRingReuseBound(t *testing.T) {
	var c counters
	const fast = uint64(5)
	startMax := uint64(1)
	for i := 0; i < int(fast); i++ {
		c.recordBroadcastReceipt(2) // 已超出收件环容量范围的旧完整轮
	}
	maxEver := startMax + bcastReceiptRingSize + 10
	c.bcastMaxEver.Store(maxEver)
	if got := c.broadcastSettleCandidate(startMax, fast); got != 0 {
		t.Fatalf("out-of-ring old complete seq should be ignored, got %d", got)
	}
	recent := maxEver - 5
	for i := 0; i < int(fast); i++ {
		c.recordBroadcastReceipt(recent)
	}
	if got := c.broadcastSettleCandidate(startMax, fast); got != recent {
		t.Fatalf("recent complete candidate = %d, want %d", got, recent)
	}
}

func TestWaitBroadcastSettleDynamicAndTimeout(t *testing.T) {
	allEnv := &env{ctx: context.Background(), role: "all", ctr: &counters{}}
	if seq, ok := allEnv.waitBroadcastSettle(5, 0); !ok || seq != 0 {
		t.Fatalf("non-client settle = (%d,%v), want (0,true)", seq, ok)
	}
	if seq, ok := allEnv.waitBroadcastSettle(0, time.Second); !ok || seq != 0 {
		t.Fatalf("zero-fast settle = (%d,%v), want (0,true)", seq, ok)
	}

	e := &env{ctx: context.Background(), role: "client", ctr: &counters{}}
	type settleResult struct {
		seq uint64
		ok  bool
	}
	resultCh := make(chan settleResult, 1)
	go func() {
		seq, ok := e.waitBroadcastSettle(5, 2*time.Second)
		resultCh <- settleResult{seq: seq, ok: ok}
	}()
	time.Sleep(30 * time.Millisecond)
	e.ctr.observeBroadcastSeq(10)
	for i := 0; i < 3; i++ {
		e.ctr.recordBroadcastReceipt(10)
	}
	time.Sleep(20 * time.Millisecond)
	e.ctr.observeBroadcastSeq(11)
	for i := 0; i < 5; i++ {
		e.ctr.recordBroadcastReceipt(11)
	}
	res := <-resultCh
	if !res.ok || res.seq != 11 {
		t.Fatalf("dynamic settle = (%d,%v), want (11,true)", res.seq, res.ok)
	}

	idle := &env{ctx: context.Background(), role: "client", ctr: &counters{}}
	start := time.Now()
	if seq, ok := idle.waitBroadcastSettle(5, 40*time.Millisecond); ok || seq != 0 {
		t.Fatalf("idle settle = (%d,%v), want (0,false)", seq, ok)
	}
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond {
		t.Fatalf("idle settle returned too early: %v", elapsed)
	}
}

func TestLatencyStoreSummaryAndReuse(t *testing.T) {
	var l latencyStore
	if got := l.summary(); got.calls != 0 || got.p50US != 0 || got.maxUS != 0 {
		t.Fatalf("empty summary = %+v, want zero", got)
	}
	for _, d := range []time.Duration{10 * time.Microsecond, 40 * time.Microsecond, 20 * time.Microsecond, 30 * time.Microsecond, 50 * time.Microsecond, -time.Microsecond} {
		l.add(d)
	}
	got := l.summary()
	if got.calls != 5 || got.p50US != 30 || got.p95US != 50 || got.p99US != 50 || got.maxUS != 50 {
		t.Fatalf("summary = %+v, want calls=5 p50=30 p95/p99/max=50", got)
	}
	l.reset()
	got = l.summary()
	if got.calls != 0 || got.maxUS != 0 {
		t.Fatalf("summary after reset = %+v, want zero", got)
	}
	l.add(70 * time.Microsecond)
	l.add(80 * time.Microsecond)
	got = l.summary()
	if got.calls != 2 || got.p50US != 70 || got.maxUS != 80 {
		t.Fatalf("summary after reuse = %+v, want calls=2 p50=70 max=80", got)
	}
}

func TestLatencyStoreHistogramOverflowAndClamp(t *testing.T) {
	var l latencyStore
	// 500ms 落在精确桶；2s 与 61s 走溢出桶，61s 触发末桶钳制。
	l.add(500 * time.Millisecond)
	l.add(2 * time.Second)
	l.add(61 * time.Second)
	s := l.summary()
	if s.calls != 3 || s.maxUS != 61_000_000 {
		t.Fatalf("overflow summary calls/max = %d/%d, want 3/61000000", s.calls, s.maxUS)
	}
	if s.p50US <= 0 || s.p50US >= 61_000_000 || s.p95US < 1_000_000 || s.p99US < 1_000_000 {
		t.Fatalf("overflow percentiles = %+v", s)
	}
	// 覆盖 rank 下限/上限钳制；百分位 0 与 >100 不 panic。
	calls, maxUS, exact, overflow := l.snapshot()
	if got := percentileFromHistogram(calls, maxUS, exact, overflow, 0); got <= 0 {
		t.Fatalf("p0 = %d", got)
	}
	if got := percentileFromHistogram(calls, maxUS, exact, overflow, 101); got <= 0 {
		t.Fatalf("p101 = %d", got)
	}
	if got := percentileFromHistogram(0, 999, nil, nil, 50); got != 0 {
		t.Fatalf("empty histogram percentile = %d, want 0", got)
	}

	// 构造异常状态（calls>0 但无桶计数）覆盖防御性 max 兜底。
	if got := percentileFromHistogram(3, 123, nil, nil, 50); got != 123 {
		t.Fatalf("forced fallback percentile = %d, want 123", got)
	}
}

func TestLatencyStoreShardsAndConcurrentStats(t *testing.T) {
	// 仅精确桶、仅溢出桶与空快照分别覆盖分片合并分支。
	var exactOnly latencyStore
	exactOnly.add(15 * time.Microsecond)
	calls, maxUS, exact, overflow := exactOnly.snapshot()
	if calls != 1 || maxUS != 15 || exact == nil || overflow != nil {
		t.Fatalf("exact-only snapshot = calls:%d max:%d exact:%v overflow:%v", calls, maxUS, exact != nil, overflow != nil)
	}
	var overflowOnly latencyStore
	overflowOnly.add(1500 * time.Millisecond)
	calls, maxUS, exact, overflow = overflowOnly.snapshot()
	if calls != 1 || maxUS != 1_500_000 || exact != nil || overflow == nil {
		t.Fatalf("overflow-only snapshot = calls:%d max:%d exact:%v overflow:%v", calls, maxUS, exact != nil, overflow != nil)
	}
	if calls, maxUS, exact, overflow := (&latencyStore{}).snapshot(); calls != 0 || maxUS != 0 || exact != nil || overflow != nil {
		t.Fatalf("empty snapshot = calls:%d max:%d exact:%v overflow:%v", calls, maxUS, exact != nil, overflow != nil)
	}

	// 多 goroutine 并发写入与读取：总数/最大值必须精确，分位值在桶精度内。
	var l latencyStore
	const workers = 8
	const perWorker = 250
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				l.add(time.Duration(10+i*10+id) * time.Microsecond)
				if i%50 == 0 {
					_, _, _ = l.percentiles()
					_ = l.summary()
				}
			}
		}(w)
	}
	wg.Wait()
	s := l.summary()
	if s.calls != workers*perWorker {
		t.Fatalf("concurrent summary calls = %d, want %d", s.calls, workers*perWorker)
	}
	if s.maxUS != int64(10+(perWorker-1)*10+(workers-1)) {
		t.Fatalf("concurrent summary maxUS = %d, want %d", s.maxUS, 10+(perWorker-1)*10+(workers-1))
	}
	if s.p50US < 0 || s.p50US > s.p95US || s.p95US > s.p99US || s.p99US > s.maxUS {
		t.Fatalf("concurrent percentiles out of order: %+v", s)
	}
	p50, p95, p99 := l.percentiles()
	if p50 != s.p50US || p95 != s.p95US || p99 != s.p99US {
		t.Fatalf("percentiles() = %d/%d/%d, summary = %d/%d/%d", p50, p95, p99, s.p50US, s.p95US, s.p99US)
	}

	// 并发 add/reset/summary 只验证竞态安全与状态合法，不依赖调度顺序断言计数。
	stop := make(chan struct{})
	var rw sync.WaitGroup
	for i := 0; i < 4; i++ {
		rw.Add(1)
		go func() {
			defer rw.Done()
			for {
				select {
				case <-stop:
					return
				default:
					l.add(25 * time.Microsecond)
					_ = l.summary()
					l.reset()
					_, _, _ = l.percentiles()
				}
			}
		}()
	}
	for i := 0; i < 32; i++ {
		l.add(time.Duration(i) * time.Microsecond)
		_, _, _ = l.percentiles()
		l.reset()
	}
	close(stop)
	rw.Wait()
	l.reset()
	if got := l.summary(); got.calls != 0 || got.maxUS != 0 {
		t.Fatalf("summary after concurrent reset = %+v, want zero", got)
	}
}

func TestSelectedStatsBroadcastFieldsLinesAndJSON(t *testing.T) {
	st := ws.ServerStats{
		Clients:                             7,
		Spaces:                              1,
		SpaceBroadcastQueueFull:             1,
		SpaceBroadcastCompleted:             2,
		SpaceBroadcastFailed:                3,
		SpaceBroadcastSyncCalls:             4,
		SpaceBroadcastSyncNanos:             5,
		SpaceBroadcastSyncMaxNanos:          6,
		SpaceBroadcastSyncSnapshotNanos:     7,
		SpaceBroadcastSyncSnapshotMaxNanos:  8,
		SpaceBroadcastSyncFanoutNanos:       9,
		SpaceBroadcastSyncFanoutMaxNanos:    10,
		SpaceBroadcastQueueWaitNanos:        11,
		SpaceBroadcastQueueWaitMaxNanos:     12,
		SpaceBroadcastFanoutNanos:           13,
		SpaceBroadcastFanoutMaxNanos:        14,
		SpaceBroadcastBatches:               15,
		SpaceBroadcastWorkerDrains:          16,
		SpaceBroadcastWorkerDrainedJobs:     17,
		SpaceBroadcastBatchSize:             18,
		SpaceBroadcastActiveTasks:           19,
		SpaceBroadcastQueueDepth:            20,
		SpaceBroadcastQueueBytes:            21,
		SpaceBroadcastEnqueued:              22,
		SpaceBroadcastAuthActive:            23,
		SpaceBroadcastAuthResidual:          24,
		SpaceBroadcastAuthTimeouts:          25,
		SpaceBroadcastAuthCapacityExhausted: 26,
		SpaceBroadcastAuthRejected:          27,
		SpaceManagerShadowMismatches:        28,
		WriterPoolEnabled:                   true,
	}
	sel := selectStats(st)
	if sel.SpaceBroadcastSyncCalls != 4 || sel.SpaceBroadcastSyncMaxNanos != 6 ||
		sel.SpaceBroadcastQueueWaitMaxNanos != 12 || sel.SpaceBroadcastFanoutMaxNanos != 14 ||
		sel.SpaceBroadcastBatchSize != 18 || sel.SpaceBroadcastQueueBytes != 21 ||
		sel.SpaceBroadcastAuthRejected != 27 || sel.SpaceBroadcastAuthCapacityExhausted != 26 {
		t.Fatalf("selectStats broadcast fields not mapped: %+v", sel)
	}
	if !sel.WriterPoolEnabled {
		t.Fatalf("selectStats WriterPoolEnabled not mapped: %+v", sel)
	}
	zeroSel := selectStats(ws.ServerStats{})
	if zeroSel.WriterPoolEnabled || zeroSel.WriterPoolMode != "" || zeroSel.WriterPoolWrites != 0 || zeroSel.WriterPoolWorkers != 0 {
		t.Fatalf("absent ServerStats writer fields should default zero: %+v", zeroSel)
	}
	sel.WriterPoolMode = "pool"
	sel.WriterPoolWorkers = 8
	sel.WriterPoolBusyWorkers = 3
	sel.WriterPoolPendingClients = 5
	sel.WriterPoolActiveClients = 2
	sel.WriterPoolOverflowWorkers = 1
	sel.WriterPoolWakes = 30
	sel.WriterPoolCoalescedWakes = 7
	sel.WriterPoolWrites = 31
	sel.WriterPoolWriteNanos = 32
	sel.WriterPoolWriteMaxNanos = 33
	sel.WriterPoolWriteErrors = 34
	sel.WriterPoolWriteTimeouts = 35
	sel.WriterPoolWaitNanos = 36
	sel.WriterPoolWaitMaxNanos = 37
	sel.WriterPoolBatchRequeues = 38
	sel.WriterPoolDrainTimeouts = 39
	sel.WriterPoolForceClosed = 40
	sel.WriterPoolPanics = 41
	sel.WriterPoolSlowWriters = 42
	lines := strings.Join(sel.lines(), "\n")
	wantLines := []string{
		"SpaceBroadcastSyncCalls:4",
		"SpaceBroadcastSyncNanos:5",
		"SpaceBroadcastSyncMaxNanos:6",
		"SpaceBroadcastSyncSnapshotNanos:7",
		"SpaceBroadcastSyncSnapshotMaxNanos:8",
		"SpaceBroadcastSyncFanoutNanos:9",
		"SpaceBroadcastSyncFanoutMaxNanos:10",
		"SpaceBroadcastQueueWaitNanos:11",
		"SpaceBroadcastQueueWaitMaxNanos:12",
		"SpaceBroadcastFanoutNanos:13",
		"SpaceBroadcastFanoutMaxNanos:14",
		"SpaceBroadcastBatches:15",
		"SpaceBroadcastWorkerDrains:16",
		"SpaceBroadcastWorkerDrainedJobs:17",
		"SpaceBroadcastBatchSize:18",
		"SpaceBroadcastActiveTasks:19",
		"SpaceBroadcastQueueDepth:20",
		"SpaceBroadcastQueueBytes:21",
		"SpaceBroadcastEnqueued:22",
		"SpaceBroadcastAuthActive:23",
		"SpaceBroadcastAuthResidual:24",
		"SpaceBroadcastAuthTimeouts:25",
		"SpaceBroadcastAuthCapacityExhausted:26",
		"SpaceBroadcastAuthRejected:27",
		"WriterPoolMode:pool",
		"WriterPoolEnabled:true",
		"WriterPoolWorkers:8",
		"WriterPoolBusyWorkers:3",
		"WriterPoolPendingClients:5",
		"WriterPoolActiveClients:2",
		"WriterPoolOverflowWorkers:1",
		"WriterPoolWakes:30",
		"WriterPoolCoalescedWakes:7",
		"WriterPoolWrites:31",
		"WriterPoolWriteNanos:32",
		"WriterPoolWriteMaxNanos:33",
		"WriterPoolWriteErrors:34",
		"WriterPoolWriteTimeouts:35",
		"WriterPoolWaitNanos:36",
		"WriterPoolWaitMaxNanos:37",
		"WriterPoolBatchRequeues:38",
		"WriterPoolDrainTimeouts:39",
		"WriterPoolForceClosed:40",
		"WriterPoolPanics:41",
		"WriterPoolSlowWriters:42",
	}
	for _, want := range wantLines {
		if !strings.Contains(lines, want) {
			t.Errorf("lines() missing %q", want)
		}
	}
	raw, err := json.Marshal(sel)
	if err != nil {
		t.Fatalf("marshal selectedStats: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal selectedStats: %v", err)
	}
	wantJSON := []string{
		"SpaceBroadcastSyncCalls",
		"SpaceBroadcastSyncNanos",
		"SpaceBroadcastSyncMaxNanos",
		"SpaceBroadcastSyncSnapshotNanos",
		"SpaceBroadcastSyncSnapshotMaxNanos",
		"SpaceBroadcastSyncFanoutNanos",
		"SpaceBroadcastSyncFanoutMaxNanos",
		"SpaceBroadcastQueueWaitNanos",
		"SpaceBroadcastQueueWaitMaxNanos",
		"SpaceBroadcastFanoutNanos",
		"SpaceBroadcastFanoutMaxNanos",
		"SpaceBroadcastBatches",
		"SpaceBroadcastWorkerDrains",
		"SpaceBroadcastWorkerDrainedJobs",
		"SpaceBroadcastBatchSize",
		"SpaceBroadcastActiveTasks",
		"SpaceBroadcastQueueDepth",
		"SpaceBroadcastQueueBytes",
		"SpaceBroadcastEnqueued",
		"SpaceBroadcastAuthActive",
		"SpaceBroadcastAuthResidual",
		"SpaceBroadcastAuthTimeouts",
		"SpaceBroadcastAuthCapacityExhausted",
		"SpaceBroadcastAuthRejected",
		"WriterPoolMode",
		"WriterPoolEnabled",
		"WriterPoolWorkers",
		"WriterPoolBusyWorkers",
		"WriterPoolPendingClients",
		"WriterPoolActiveClients",
		"WriterPoolOverflowWorkers",
		"WriterPoolWakes",
		"WriterPoolCoalescedWakes",
		"WriterPoolWrites",
		"WriterPoolWriteNanos",
		"WriterPoolWriteMaxNanos",
		"WriterPoolWriteErrors",
		"WriterPoolWriteTimeouts",
		"WriterPoolWaitNanos",
		"WriterPoolWaitMaxNanos",
		"WriterPoolBatchRequeues",
		"WriterPoolDrainTimeouts",
		"WriterPoolForceClosed",
		"WriterPoolPanics",
		"WriterPoolSlowWriters",
	}
	for _, key := range wantJSON {
		if _, ok := doc[key]; !ok {
			t.Errorf("JSON missing field %q", key)
		}
	}
	if doc["WriterPoolEnabled"] != true {
		t.Fatalf("JSON WriterPoolEnabled = %v, want true", doc["WriterPoolEnabled"])
	}
}

func TestServerBroadcastLatencyObservation(t *testing.T) {
	e := &env{
		ctr:            &counters{},
		lat:            &latencyStore{},
		serverBcastLat: &latencyStore{},
	}
	e.observeServerBroadcast(time.Now().Add(-20 * time.Microsecond))
	e.observeServerBroadcast(time.Now().Add(-40 * time.Microsecond))
	got := e.serverBroadcastSummary()
	if got.calls != 2 || got.p95US <= 0 || got.maxUS <= 0 || got.p99US < got.p95US {
		t.Fatalf("server broadcast summary = %+v", got)
	}
	e.resetTraffic()
	if got := e.serverBroadcastSummary(); got.calls != 0 || got.maxUS != 0 {
		t.Fatalf("server broadcast summary after reset = %+v, want zero", got)
	}
	if summary := (&env{}).serverBroadcastSummary(); summary.calls != 0 {
		t.Fatalf("nil store summary = %+v, want zero", summary)
	}
}

func TestRoleJSONOutputContract(t *testing.T) {
	dir := t.TempDir()
	snap := serverSnapshot{
		UptimeMS: 500,
		Runtime:  runtimeSample{Goroutines: 10, HeapKB: 512, RSSKB: 2048, FDs: 9, CPUCores: 0.25},
		ServerStats: selectedStats{
			Clients:                 8,
			Spaces:                  1,
			SpaceBroadcastSyncCalls: 3,
			SpaceBroadcastSyncNanos: 9000,
		},
		AuthOK:                      8,
		ServerBcastCalls:            3,
		ServerBcastP50US:            2,
		ServerBcastP95US:            3,
		ServerBcastP99US:            4,
		ServerBcastMaxUS:            5,
		ServerWriterWrites:          31,
		ServerWriterWriteNanos:      32,
		ServerWriterWriteMaxNanos:   33,
		ServerWriterWaitNanos:       34,
		ServerWriterWaitMaxNanos:    35,
		ServerWriterWriteErrors:     36,
		ServerWriterWriteTimeouts:   37,
		ServerWriterOverflowWorkers: 3,
		ServerWriterPendingClients:  2,
	}
	line := snap.line()
	for _, want := range []string{"SERVER_SNAPSHOT role=server", "server_clients=8", "server_bcast_calls=3", "server_bcast_p50_us=2", "server_bcast_p95_us=3", "server_bcast_p99_us=4", "server_bcast_max_us=5", "server_writer_writes=31", "server_writer_write_nanos=32", "server_writer_write_max_nanos=33", "server_writer_wait_nanos=34", "server_writer_wait_max_nanos=35", "server_writer_write_errors=36", "server_writer_write_timeouts=37", "server_writer_overflow_workers=3", "server_writer_pending_clients=2"} {
		if !strings.Contains(line, want) {
			t.Fatalf("unexpected snapshot line (missing %q): %s", want, line)
		}
	}

	serverPath := dir + "/server.json"
	serverSummary := &serverSummary{
		Role:                        "server",
		Profile:                     "performance",
		Config:                      "example/config.performance.json",
		Addr:                        "127.0.0.1:18080",
		AuthMode:                    "ws",
		WriteModel:                  "pool",
		WritePoolWorkers:            8,
		DurationMS:                  1500,
		StopReason:                  "duration",
		ServerBcastCalls:            3,
		ServerBcastP50US:            2,
		ServerBcastP95US:            3,
		ServerBcastP99US:            4,
		ServerBcastMaxUS:            5,
		ServerWriterWrites:          31,
		ServerWriterWriteNanos:      32,
		ServerWriterWriteMaxNanos:   33,
		ServerWriterWaitNanos:       34,
		ServerWriterWaitMaxNanos:    35,
		ServerWriterWriteErrors:     36,
		ServerWriterWriteTimeouts:   37,
		ServerWriterOverflowWorkers: 3,
		ServerWriterPendingClients:  2,
		Resources:                   resourceSummary{GoroutinesPeak: 20, RSSPeakKB: 4096, FDs: 10, CPUCores: 0.5},
		ServerStats: selectedStats{
			Clients:                             8,
			SpaceBroadcastSyncCalls:             3,
			SpaceBroadcastQueueWaitMaxNanos:     1000,
			SpaceBroadcastAuthCapacityExhausted: 2,
			WriterPoolMode:                      "pool",
			WriterPoolWorkers:                   8,
			WriterPoolWrites:                    31,
			WriterPoolWriteNanos:                32,
			WriterPoolWriteMaxNanos:             33,
			WriterPoolWaitNanos:                 34,
			WriterPoolWaitMaxNanos:              35,
			WriterPoolWriteErrors:               36,
			WriterPoolWriteTimeouts:             37,
			WriterPoolOverflowWorkers:           3,
			WriterPoolPendingClients:            2,
		},
		Snapshots: []serverSnapshot{snap},
	}
	if err := writeJSONReport(serverPath, jsonReport{Mode: "load", Role: "server", Profile: "performance", Config: "example/config.performance.json", Addr: "127.0.0.1:18080", AuthMode: "ws", Server: serverSummary}); err != nil {
		t.Fatalf("writeJSONReport server: %v", err)
	}
	raw, err := os.ReadFile(serverPath)
	if err != nil {
		t.Fatalf("read server report: %v", err)
	}
	var serverDoc map[string]any
	if err := json.Unmarshal(raw, &serverDoc); err != nil {
		t.Fatalf("unmarshal server report: %v", err)
	}
	if serverDoc["role"] != "server" {
		t.Fatalf("server report role = %v, want server", serverDoc["role"])
	}
	serverObj, ok := serverDoc["server"].(map[string]any)
	if !ok || serverObj["role"] != "server" {
		t.Fatalf("server section missing or wrong role: %v", serverDoc["server"])
	}
	if serverObj["server_bcast_calls"].(float64) != 3 || serverObj["server_bcast_max_us"].(float64) != 5 {
		t.Fatalf("server broadcast latency fields not encoded: %v", serverObj)
	}
	if serverObj["write_model"] != "pool" || serverObj["write_pool_workers"].(float64) != 8 {
		t.Fatalf("server write model fields not encoded: %v", serverObj)
	}
	writerWant := map[string]float64{
		"server_writer_writes":           31,
		"server_writer_write_nanos":      32,
		"server_writer_write_max_nanos":  33,
		"server_writer_wait_nanos":       34,
		"server_writer_wait_max_nanos":   35,
		"server_writer_write_errors":     36,
		"server_writer_write_timeouts":   37,
		"server_writer_overflow_workers": 3,
		"server_writer_pending_clients":  2,
	}
	for key, want := range writerWant {
		if got, ok := serverObj[key].(float64); !ok || got != want {
			t.Fatalf("server writer field %s = %v, want %v", key, serverObj[key], want)
		}
	}
	statsObj, ok := serverObj["server_stats"].(map[string]any)
	if !ok {
		t.Fatalf("server section missing server_stats: %v", serverObj)
	}
	if statsObj["SpaceBroadcastSyncCalls"].(float64) != 3 || statsObj["SpaceBroadcastQueueWaitMaxNanos"].(float64) != 1000 || statsObj["SpaceBroadcastAuthCapacityExhausted"].(float64) != 2 {
		t.Fatalf("server_stats broadcast observation fields not encoded: %v", statsObj)
	}
	if statsObj["WriterPoolMode"] != "pool" || statsObj["WriterPoolWorkers"].(float64) != 8 || statsObj["WriterPoolWrites"].(float64) != 31 || statsObj["WriterPoolOverflowWorkers"].(float64) != 3 || statsObj["WriterPoolPendingClients"].(float64) != 2 {
		t.Fatalf("server_stats writer pool observation fields not encoded: %v", statsObj)
	}
	snaps, ok := serverObj["snapshots"].([]any)
	if !ok || len(snaps) != 1 {
		t.Fatalf("server snapshots = %v", serverObj["snapshots"])
	}
	snapObj, ok := snaps[0].(map[string]any)
	if !ok || snapObj["server_bcast_calls"].(float64) != 3 || snapObj["server_bcast_p99_us"].(float64) != 4 {
		t.Fatalf("snapshot server broadcast fields not encoded: %v", snaps[0])
	}
	for key, want := range writerWant {
		if got, ok := snapObj[key].(float64); !ok || got != want {
			t.Fatalf("snapshot writer field %s = %v, want %v", key, snapObj[key], want)
		}
	}

	clientPath := dir + "/client.json"
	clientSummary := &loadSummary{
		Role:           "client",
		Profile:        "performance",
		Config:         "example/config.performance.json",
		Addr:           "127.0.0.1:18080",
		AuthMode:       "ws",
		Clients:        8,
		EchoP50US:      100,
		BroadcastP50US: 120,
		Resources:      resourceSummary{GoroutinesPeak: 38, RSSPeakKB: 20480, FDs: 16, CPUCores: 0.02},
	}
	if err := writeJSONReport(clientPath, jsonReport{Mode: "load", Role: "client", Profile: "performance", Config: "example/config.performance.json", Addr: "127.0.0.1:18080", AuthMode: "ws", Load: clientSummary}); err != nil {
		t.Fatalf("writeJSONReport client: %v", err)
	}
	raw, err = os.ReadFile(clientPath)
	if err != nil {
		t.Fatalf("read client report: %v", err)
	}
	var clientDoc map[string]any
	if err := json.Unmarshal(raw, &clientDoc); err != nil {
		t.Fatalf("unmarshal client report: %v", err)
	}
	if clientDoc["role"] != "client" {
		t.Fatalf("client report role = %v, want client", clientDoc["role"])
	}
	if _, exists := clientDoc["server"]; exists {
		t.Fatalf("client report should not carry server section: %v", clientDoc)
	}
	loadObj, ok := clientDoc["load"].(map[string]any)
	if !ok || loadObj["role"] != "client" {
		t.Fatalf("load section missing or wrong role: %v", clientDoc["load"])
	}
	if _, exists := loadObj["server_stats"]; exists {
		t.Fatalf("client load summary should omit server_stats: %v", loadObj)
	}
	if loadObj["echo_p50_us"].(float64) != 100 || loadObj["broadcast_p50_us"].(float64) != 120 {
		t.Fatalf("latency fields not encoded: %v", loadObj)
	}
}

func TestDialRateInterval(t *testing.T) {
	cases := []struct {
		rate int
		want time.Duration
	}{
		{0, 0},
		{-1, 0},
		{1, time.Second},
		{100, 10 * time.Millisecond},
		{1000, time.Millisecond},
	}
	for _, tc := range cases {
		if got := dialRateInterval(tc.rate); got != tc.want {
			t.Errorf("dialRateInterval(%d) = %v, want %v", tc.rate, got, tc.want)
		}
	}
}

func TestDialRateLimiterFirstImmediateAndCancel(t *testing.T) {
	ctx := context.Background()
	if err := newDialRateLimiter(0).wait(ctx); err != nil {
		t.Fatalf("unlimited limiter wait: %v", err)
	}
	var nilLimiter *dialRateLimiter
	if err := nilLimiter.wait(ctx); err != nil {
		t.Fatalf("nil limiter wait: %v", err)
	}

	limiter := newDialRateLimiter(1) // 1s 间隔
	start := time.Now()
	if err := limiter.wait(ctx); err != nil {
		t.Fatalf("first wait: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("first connection should be immediate, took %v", elapsed)
	}

	cancelCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	start = time.Now()
	if err := limiter.wait(cancelCtx); err == nil {
		t.Fatal("wait should return ctx error")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("cancelled wait blocked too long: %v", elapsed)
	}
}

func TestDialRateLimiterPacing(t *testing.T) {
	ctx := context.Background()
	limiter := newDialRateLimiter(100) // 10ms 间隔
	start := time.Now()
	for i := 0; i < 3; i++ {
		if err := limiter.wait(ctx); err != nil {
			t.Fatalf("wait %d: %v", i, err)
		}
	}
	if elapsed := time.Since(start); elapsed < 18*time.Millisecond {
		t.Fatalf("3 slots elapsed = %v, want >= ~20ms", elapsed)
	}
}

func TestEchoPhaseStagger(t *testing.T) {
	if got := echoPhase(0, 4, 2*time.Second); got != 0 {
		t.Fatalf("echoPhase(0) = %v, want 0", got)
	}
	if got := echoPhase(2, 4, 2*time.Second); got != time.Second {
		t.Fatalf("echoPhase(2/4) = %v, want 1s", got)
	}
	if got := echoPhase(3, 4, 2*time.Second); got != 1500*time.Millisecond {
		t.Fatalf("echoPhase(3/4) = %v, want 1.5s", got)
	}
	if got := echoPhase(1, 0, time.Second); got != 0 {
		t.Fatalf("echoPhase total=0 = %v, want 0", got)
	}
	if got := echoPhase(99, 4, 2*time.Second); got != 1500*time.Millisecond {
		t.Fatalf("echoPhase clamp = %v, want 1.5s", got)
	}
	cfg, err := parseConfig([]string{"-profile", "performance", "-mode", "load", "-clients", "8", "-duration", "1s", "-rate", "100"})
	if err != nil {
		t.Fatalf("parseConfig default stagger: %v", err)
	}
	if !cfg.staggerEcho {
		t.Fatal("default stagger-echo should be true")
	}
	cfgOff, err := parseConfig([]string{"-profile", "performance", "-mode", "load", "-clients", "8", "-duration", "1s", "-rate", "100", "-stagger-echo=false"})
	if err != nil {
		t.Fatalf("parseConfig stagger false: %v", err)
	}
	if cfgOff.staggerEcho {
		t.Fatal("stagger-echo=false ignored")
	}
}

func TestSlowConsumerConfigValidation(t *testing.T) {
	base := []string{"-profile", "performance", "-mode", "load", "-clients", "8", "-duration", "1s", "-rate", "100"}
	cfg, err := parseConfig(base)
	if err != nil {
		t.Fatalf("parseConfig default: %v", err)
	}
	if cfg.slowConsumerMode != "none" || cfg.slowConsumerRatio != 0 || cfg.slowConsumerDelay != 100*time.Millisecond {
		t.Fatalf("default slow consumer config = (%q,%v,%v), want (none,0,100ms)", cfg.slowConsumerMode, cfg.slowConsumerRatio, cfg.slowConsumerDelay)
	}

	for _, tm := range []string{"none", "stall", "slow"} {
		if err := validateSlowConsumerMode(tm); err != nil {
			t.Errorf("validateSlowConsumerMode(%q): %v", tm, err)
		}
	}
	if err := validateSlowConsumerMode("bogus"); err == nil {
		t.Error("validateSlowConsumerMode(bogus) should fail")
	}

	stallArgs := append(append([]string{}, base...), "-slow-consumer-ratio", "0.1", "-slow-consumer-mode", "stall")
	stallCfg, err := parseConfig(stallArgs)
	if err != nil {
		t.Fatalf("parseConfig stall: %v", err)
	}
	if stallCfg.slowConsumerMode != "stall" || stallCfg.slowConsumerRatio != 0.1 {
		t.Fatalf("stall config = (%q,%v), want (stall,0.1)", stallCfg.slowConsumerMode, stallCfg.slowConsumerRatio)
	}

	slowArgs := append(append([]string{}, base...), "-slow-consumer-ratio", "0.25", "-slow-consumer-mode", "slow", "-slow-consumer-delay", "5ms")
	slowCfg, err := parseConfig(slowArgs)
	if err != nil {
		t.Fatalf("parseConfig slow: %v", err)
	}
	if slowCfg.slowConsumerMode != "slow" || slowCfg.slowConsumerRatio != 0.25 || slowCfg.slowConsumerDelay != 5*time.Millisecond {
		t.Fatalf("slow config = (%q,%v,%v), want (slow,0.25,5ms)", slowCfg.slowConsumerMode, slowCfg.slowConsumerRatio, slowCfg.slowConsumerDelay)
	}

	clientCfg, err := parseConfig([]string{"-role", "client", "-profile", "performance", "-server-url", "ws://127.0.0.1:18080/", "-mode", "load", "-clients", "4", "-duration", "1s", "-rate", "10", "-slow-consumer-ratio", "0.5", "-slow-consumer-mode", "stall"})
	if err != nil {
		t.Fatalf("parseConfig client slow: %v", err)
	}
	if clientCfg.slowConsumerMode != "stall" || clientCfg.slowConsumerRatio != 0.5 {
		t.Fatalf("client slow config = (%q,%v), want (stall,0.5)", clientCfg.slowConsumerMode, clientCfg.slowConsumerRatio)
	}

	badArgs := [][]string{
		append(append([]string{}, base...), "-slow-consumer-ratio", "-0.1"),
		append(append([]string{}, base...), "-slow-consumer-ratio", "1", "-slow-consumer-mode", "stall"),
		append(append([]string{}, base...), "-clients", "2", "-slow-consumer-ratio", "0.6", "-slow-consumer-mode", "stall"),
		append(append([]string{}, base...), "-slow-consumer-ratio", "1.1"),
		append(append([]string{}, base...), "-slow-consumer-ratio", "NaN"),
		append(append([]string{}, base...), "-slow-consumer-ratio", "+Inf"),
		append(append([]string{}, base...), "-slow-consumer-ratio", "abc"),
		append(append([]string{}, base...), "-slow-consumer-ratio", "0.1", "-slow-consumer-mode", "bogus"),
		append(append([]string{}, base...), "-slow-consumer-ratio", "0.1"),
		append(append([]string{}, base...), "-slow-consumer-mode", "stall"),
		append(append([]string{}, base...), "-slow-consumer-ratio", "0.1", "-slow-consumer-mode", "slow", "-slow-consumer-delay", "0s"),
		append(append([]string{}, base...), "-slow-consumer-ratio", "0.1", "-slow-consumer-mode", "slow", "-slow-consumer-delay", "-1ms"),
		{"-role", "server", "-profile", "performance", "-slow-consumer-mode", "stall", "-slow-consumer-ratio", "0.1"},
		{"-role", "server", "-profile", "performance", "-slow-consumer-ratio", "0.1"},
	}
	for _, args := range badArgs {
		if _, err := parseConfig(args); err == nil {
			t.Errorf("parseConfig(%v) expected error", args)
		}
	}
}

func TestSlowClientSelection(t *testing.T) {
	countCases := []struct {
		total int
		ratio float64
		want  int
	}{
		{0, 0.2, 0},
		{-5, 0.2, 0},
		{10, 0, 0},
		{10, -0.1, 0},
		{10, 1, 10},
		{10, 0.1, 1},
		{10, 0.2, 2},
		{16, 0.1, 2},
		{100, 0.05, 5},
	}
	for _, tc := range countCases {
		if got := slowConsumerCount(tc.total, tc.ratio); got != tc.want {
			t.Errorf("slowConsumerCount(%d,%v) = %d, want %d", tc.total, tc.ratio, got, tc.want)
		}
	}

	for _, tc := range []struct {
		total int
		ratio float64
		want  int
	}{
		{20, 0.25, 5},
		{100, 0.05, 5},
		{10, 0.2, 2},
		{8, 1, 8},
		{8, 0, 0},
	} {
		got := 0
		for i := 0; i < tc.total; i++ {
			if isSlowClientIndex(i, tc.ratio) {
				got++
			}
		}
		if got != tc.want {
			t.Errorf("slow indices in %d connections at ratio %v = %d, want %d", tc.total, tc.ratio, got, tc.want)
		}
	}
	if isSlowClientIndex(-1, 0.5) {
		t.Error("negative index should not be slow")
	}
	// 成员归属只依赖连接序号，ramp 跨档位扩容时保持一致。
	for i := 0; i < 10; i++ {
		if isSlowClientIndex(i, 0.25) != isSlowClientIndex(i, 0.25) {
			t.Fatalf("membership for index %d not deterministic", i)
		}
	}
	if !isSlowClientIndex(0, 0.25) || isSlowClientIndex(1, 0.25) || isSlowClientIndex(3, 0.25) || !isSlowClientIndex(4, 0.25) {
		t.Error("unexpected ratio=0.25 membership pattern")
	}
}

func TestSlowConsumerGate(t *testing.T) {
	ctx := context.Background()
	var gate slowConsumerGate
	gate.release() // 未 pause 时 release 应为空操作
	done := make(chan struct{})
	go func() {
		gate.wait(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("wait on released gate should return immediately")
	}

	gate.pause()
	gate.pause() // 重复 pause 不应死锁/panic
	blocked := make(chan struct{})
	go func() {
		gate.wait(ctx)
		close(blocked)
	}()
	select {
	case <-blocked:
		t.Fatal("wait should block while paused")
	case <-time.After(30 * time.Millisecond):
	}
	gate.release()
	gate.release() // 重复 release 应为空操作
	select {
	case <-blocked:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("release should unblock wait")
	}

	gate.pause()
	cancelCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	gate.wait(cancelCtx)
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("cancelled gate wait blocked too long: %v", elapsed)
	}
	gate.release()
}

func TestSlowCountersSnapshotAndCohorts(t *testing.T) {
	var c counters
	c.echoSent.Add(5)
	c.echoRecv.Add(4)
	c.bcastRecv.Add(3)
	c.recvBytes.Add(100)
	c.sendErrors.Add(1)
	c.slowEchoSent.Add(7)
	c.slowEchoRecv.Add(2)
	c.slowBcastRecv.Add(6)
	c.slowRecvBytes.Add(200)
	c.slowSendErrors.Add(3)
	c.slowParseErrors.Add(1)

	snap := c.snapshotTraffic()
	if snap.echoSent != 5 || snap.echoRecv != 4 || snap.bcastRecv != 3 || snap.recvBytes != 100 || snap.sendErrors != 1 {
		t.Fatalf("fast snapshot mismatch: %+v", snap)
	}
	if snap.slowEchoSent != 7 || snap.slowEchoRecv != 2 || snap.slowBcastRecv != 6 || snap.slowRecvBytes != 200 || snap.slowSendErrors != 3 || snap.slowParseErrors != 1 {
		t.Fatalf("slow snapshot mismatch: %+v", snap)
	}
	cohorts := buildCohortsSummary("stall", 0.25, snap, 6, 2)
	if cohorts == nil || cohorts.Mode != "stall" || cohorts.Ratio != 0.25 {
		t.Fatalf("cohorts summary mismatch: %+v", cohorts)
	}
	if cohorts.Fast.Clients != 6 || cohorts.Fast.EchoSent != 5 || cohorts.Fast.EchoRecv != 4 || cohorts.Fast.BcastRecv != 3 || cohorts.Fast.RecvBytes != 100 || cohorts.Fast.SendErrors != 1 {
		t.Fatalf("fast cohort mismatch: %+v", cohorts.Fast)
	}
	if cohorts.Slow.Clients != 2 || cohorts.Slow.EchoSent != 7 || cohorts.Slow.EchoRecv != 2 || cohorts.Slow.BcastRecv != 6 || cohorts.Slow.RecvBytes != 200 || cohorts.Slow.SendErrors != 3 {
		t.Fatalf("slow cohort mismatch: %+v", cohorts.Slow)
	}
	if got := buildCohortsSummary("none", 0, snap, 6, 0); got != nil {
		t.Fatalf("none mode cohorts = %+v, want nil", got)
	}

	c.resetTraffic()
	snap = c.snapshotTraffic()
	if snap.echoSent != 0 || snap.slowEchoSent != 0 || snap.slowEchoRecv != 0 || snap.slowBcastRecv != 0 || snap.slowRecvBytes != 0 || snap.slowSendErrors != 0 || snap.slowParseErrors != 0 {
		t.Fatalf("traffic reset did not clear slow counters: %+v", snap)
	}

	e := &env{}
	e.slowConnected.Store(3)
	if got := e.fastConnectedCount(10); got != 7 {
		t.Fatalf("fastConnectedCount(10) = %d, want 7", got)
	}
	if got := e.slowClientCount(10); got != 3 {
		t.Fatalf("slowClientCount(10) = %d, want 3", got)
	}
	if got := e.fastConnectedCount(2); got != 0 {
		t.Fatalf("fastConnectedCount(2) = %d, want 0", got)
	}
	if got := e.slowClientCount(2); got != 2 {
		t.Fatalf("slowClientCount(2) = %d, want 2", got)
	}
}

func TestBroadcastWindowStatsMinRoundsTrailingStarvation(t *testing.T) {
	var c counters
	c.bcastBase.Store(10)
	c.bcastMinWin.Store(11)
	c.bcastMaxWin.Store(13)
	for seq := uint64(11); seq <= 13; seq++ {
		for i := 0; i < 10; i++ {
			c.recordBroadcastReceipt(seq)
		}
	}
	recv, expected := c.broadcastWindowStatsMinRounds(10, 5)
	if recv != 30 || expected != 50 {
		t.Fatalf("trailing starvation recv/expected=%d/%d, want 30/50", recv, expected)
	}
	// minRounds 小于已观测轮数时保持按序号窗口计算。
	recv, expected = c.broadcastWindowStatsMinRounds(10, 2)
	if recv != 30 || expected != 30 {
		t.Fatalf("min below observed recv/expected=%d/%d, want 30/30", recv, expected)
	}
	// 完全未收到广播但窗口时长期望轮数>0 时应暴露为 0 收件而非 0/0 通过。
	var empty counters
	if recv, expected = empty.broadcastWindowStatsMinRounds(10, 4); recv != 0 || expected != 40 {
		t.Fatalf("zero receipt recv/expected=%d/%d, want 0/40", recv, expected)
	}
	if recv, expected = empty.broadcastWindowStatsMinRounds(0, 4); recv != 0 || expected != 0 {
		t.Fatalf("fast=0 recv/expected=%d/%d, want 0/0", recv, expected)
	}
}
