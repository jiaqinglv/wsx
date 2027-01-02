package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	ws "github.com/jiaqinglv/wsx"
	"github.com/jiaqinglv/wsx/connect"
)

func TestCoverageConfigParsingAndPayloadEdges(t *testing.T) {
	if err := validateSlowConsumerCoverage("load", 2, nil, "none", 0); err != nil {
		t.Fatalf("none slow coverage: %v", err)
	}
	if err := validateSlowConsumerCoverage("ramp", 2, []int{0, 2}, "stall", 0.5); err != nil {
		t.Fatalf("zero stage slow coverage: %v", err)
	}
	if got := slowConsumerCount(10, math.NaN()); got != 0 {
		t.Fatalf("NaN slowConsumerCount = %d, want 0", got)
	}
	if err := validatePayloadSize("x", -1); err == nil {
		t.Fatal("negative payload should fail")
	}
	if err := validatePayloadSize("x", maxPayloadSize+1); err == nil {
		t.Fatal("oversize payload should fail")
	}
	if len(makeEchoPayloadWithSize(1, 1, 1)) == 0 {
		t.Fatal("tiny echo payload empty")
	}
	_ = makeBroadcastPayload(1, 1, 10)
	if _, _, _, err := resolveClientTarget("", "bad-addr", false); err == nil {
		t.Fatal("invalid dial target should fail")
	}
	if got := dialRateInterval(int(time.Second) * 2); got != time.Nanosecond {
		t.Fatalf("dialRateInterval huge = %v, want ns", got)
	}
	if got := echoPhase(-1, 4, time.Second); got != 0 {
		t.Fatalf("echoPhase negative index = %v", got)
	}
	if got := echoPhase(0, 4, 0); got != 0 {
		t.Fatalf("echoPhase zero interval = %v", got)
	}
	if _, err := parseConfig([]string{"-profile", "performance", "-mode", "load", "extra"}); err == nil {
		t.Fatal("unexpected arg should fail")
	}
	if _, err := parseConfig([]string{"-profile", "performance", "-mode", "load", "-ramp-workers", "0"}); err == nil {
		t.Fatal("zero ramp-workers should fail")
	}
	if _, err := parseConfig([]string{"-profile", "performance", "-mode", "ramp", "-stages", "1", "-hold", "1s", "-send-interval", "0s"}); err == nil {
		t.Fatal("zero send-interval should fail")
	}
	cfg := &config{}
	applyWritePoolOverrides(cfg, nil)
	applyWritePoolOverrides(nil, &ws.WSConfig{})
	applyWritePoolOverrides(cfg, &ws.WSConfig{})
	cfg.writeModel, cfg.writeWorkers = "perconn", 5
	wsCfg := &ws.WSConfig{WriterPoolEnabled: true}
	applyWritePoolOverrides(cfg, wsCfg)
	if wsCfg.WriterPoolEnabled || wsCfg.WriterPoolWorkers != 5 {
		t.Fatalf("perconn override mismatch: %+v", wsCfg)
	}
	if effectiveWriteModel(nil) != "perconn" {
		t.Fatal("nil write model should be perconn")
	}
	if !strings.Contains(writePoolConfigFields(nil), "write_pool_workers=0") {
		t.Fatalf("nil write pool fields = %q", writePoolConfigFields(nil))
	}
	neg := buildCohortsSummary("stall", 0.5, trafficSnapshot{}, -1, -2)
	if neg == nil || neg.Fast.Clients != 0 || neg.Slow.Clients != 0 {
		t.Fatalf("negative cohort clients = %+v", neg)
	}
	e := &env{}
	e.slowConnected.Store(-1)
	if got := e.slowClientCount(5); got != 0 {
		t.Fatalf("negative slowClientCount = %d", got)
	}
}

func TestCoverageCounterBranchMatrix(t *testing.T) {
	var c counters
	if c.broadcastSettleCandidate(0, 0) != 0 {
		t.Fatal("fast=0 settle candidate should be 0")
	}
	c.bcastMaxEver.Store(5)
	if c.broadcastSettleCandidate(5, 1) != 0 {
		t.Fatal("no newer broadcast settle candidate should be 0")
	}
	var wrap counters
	maxEver := uint64(bcastReceiptRingSize + 2)
	wrap.bcastMaxEver.Store(maxEver)
	wrap.recordBroadcastReceipt(3)
	if seq := wrap.broadcastSettleCandidate(0, 1); seq != 3 {
		t.Fatalf("wrapped settle candidate = %d, want 3", seq)
	}

	var freeze counters
	freeze.bcastMaxWin.Store(7)
	freeze.bcastObserveActive.Store(1)
	go func() {
		time.Sleep(2 * time.Millisecond)
		freeze.bcastObserveActive.Add(-1)
	}()
	if cutoff := freeze.freezeBroadcastCutoff(); cutoff != 7 {
		t.Fatalf("freeze cutoff = %d", cutoff)
	}

	var seqc counters
	if !seqc.acceptBroadcastSeq(0) || !seqc.acceptBroadcastSeq(5) {
		t.Fatal("unfrozen accept should pass")
	}
	seqc.bcastFrozen.Store(true)
	seqc.bcastCutoff.Store(2)
	if seqc.acceptBroadcastSeq(3) || !seqc.acceptBroadcastSeq(2) {
		t.Fatal("frozen accept cutoff mismatch")
	}
	if !seqc.observeBroadcastSeq(0) {
		t.Fatal("observe seq 0 should pass")
	}
	if seqc.observeBroadcastSeq(3) {
		t.Fatal("observe after cutoff should fail")
	}
	seqc.bcastFrozen.Store(false)
	seqc.bcastBase.Store(5)
	if seqc.observeBroadcastSeq(2) {
		t.Fatal("observe <= base should fail")
	}
	if !seqc.observeBroadcastSeq(6) || !seqc.observeBroadcastSeq(6) {
		t.Fatal("observe valid seq should pass")
	}

	var rc counters
	rc.recordBroadcastReceipt(0)
	rc.recordBroadcastReceipt(uint64(1) << 32)
	if rc.broadcastReceiptCount(0) != 0 || rc.broadcastReceiptCount(uint64(1)<<32) != 0 {
		t.Fatal("invalid receipt count should be 0")
	}
	oldSeq := uint64(bcastReceiptRingSize + 1)
	rc.recordBroadcastReceipt(oldSeq)
	rc.recordBroadcastReceipt(1)
	if rc.broadcastReceiptCount(1) != 0 {
		t.Fatal("stale lower seq should be ignored")
	}
	const cappedSeq = uint64(2)
	rc.bcastReceipts[cappedSeq%uint64(bcastReceiptRingSize)].Store(cappedSeq<<32 | 0xffffffff)
	rc.recordBroadcastReceipt(cappedSeq)
	if rc.broadcastReceiptCount(cappedSeq) != 0xffffffff {
		t.Fatalf("capped receipt count = %d", rc.broadcastReceiptCount(cappedSeq))
	}
	rc.recordBroadcastReceipt(3)
	rc.recordBroadcastReceipt(3)
	if rc.broadcastReceiptCount(3) != 2 {
		t.Fatalf("receipt count = %d", rc.broadcastReceiptCount(3))
	}
	if rc.broadcastReceiptCount(999) != 0 {
		t.Fatal("mismatched receipt slot should be 0")
	}
	for round := 0; round < 50; round++ {
		var concurrent counters
		seq := uint64(round + 1)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				concurrent.recordBroadcastReceipt(seq)
			}()
		}
		close(start)
		wg.Wait()
		if concurrent.broadcastReceiptCount(seq) != 16 {
			t.Fatalf("round %d receipt count = %d", round, concurrent.broadcastReceiptCount(seq))
		}
	}

	var win counters
	win.bcastMinWin.Store(1)
	win.bcastMaxWin.Store(10)
	win.bcastFrozen.Store(true)
	win.bcastCutoff.Store(5)
	if mn, mx := win.broadcastWindowRange(); mn != 1 || mx != 5 {
		t.Fatalf("frozen range = %d,%d", mn, mx)
	}
	if mn, mx := (&counters{}).broadcastWindowRange(); mn != 0 || mx != 0 {
		t.Fatalf("empty range = %d,%d", mn, mx)
	}
	if start, ok := win.broadcastWindowStart(1, 2, 1); start != 0 || ok {
		t.Fatalf("invalid window start = %d,%v", start, ok)
	}
	if recv, expected := (&counters{}).broadcastWindowStats(0); recv != 0 || expected != 0 {
		t.Fatalf("fast0 stats = %d,%d", recv, expected)
	}
	if recv, expected := win.broadcastWindowStats(1); recv != 0 || expected != 3 {
		t.Fatalf("incomplete boundary stats = %d,%d want 0,3", recv, expected)
	}
	if win.broadcastWindowDrained(1) {
		t.Fatal("incomplete boundary window should not be drained")
	}
	var smallWin counters
	smallWin.bcastMinWin.Store(1)
	smallWin.bcastMaxWin.Store(2)
	if recv, expected := smallWin.broadcastWindowStats(1); recv != 0 || expected != 2 {
		t.Fatalf("boundary fallback stats = %d,%d want 0,2", recv, expected)
	}
	var clamp counters
	clamp.bcastMinWin.Store(1)
	clamp.bcastMaxWin.Store(1)
	clamp.recordBroadcastReceipt(1)
	clamp.recordBroadcastReceipt(1)
	clamp.recordBroadcastReceipt(1)
	if recv, expected := clamp.broadcastWindowStats(2); recv != 2 || expected != 2 {
		t.Fatalf("clamped stats = %d,%d want 2,2", recv, expected)
	}
	if !(&counters{}).broadcastWindowDrained(0) {
		t.Fatal("fast0 should be drained")
	}
	if (&counters{}).broadcastWindowDrained(1) {
		t.Fatal("empty window should not be drained")
	}
	var noReceipts counters
	noReceipts.bcastMinWin.Store(1)
	noReceipts.bcastMaxWin.Store(2)
	if noReceipts.broadcastWindowDrained(1) {
		t.Fatal("no-receipt window should not be drained")
	}
	var missing counters
	missing.bcastMinWin.Store(1)
	missing.bcastMaxWin.Store(2)
	missing.recordBroadcastReceipt(1)
	if missing.broadcastWindowDrained(1) {
		t.Fatal("missing second round should not be drained")
	}
	missing.recordBroadcastReceipt(2)
	if !missing.broadcastWindowDrained(1) {
		t.Fatal("complete rounds should be drained")
	}
	if (&counters{}).broadcastRounds() != 0 {
		t.Fatal("empty rounds should be 0")
	}
	if rounds := missing.broadcastRounds(); rounds != 2 {
		t.Fatalf("rounds = %d want 2", rounds)
	}

	var lat latencyStore
	lat.add(-time.Second)
	lat.add(2 * time.Millisecond)
	lat.add(3 * time.Millisecond)
	if p50, p95, p99 := lat.percentiles(); p50 <= 0 || p95 <= 0 || p99 <= 0 {
		t.Fatalf("percentiles = %d,%d,%d", p50, p95, p99)
	}
	if s := (&latencyStore{}).summary(); s.calls != 0 {
		t.Fatalf("empty summary = %+v", s)
	}
	if percentileIndex(10, 0) != 0 || percentileIndex(1, 101) != 0 {
		t.Fatal("percentileIndex clamps mismatch")
	}
}

func TestCoverageProcAndResourceHelpers(t *testing.T) {
	_ = readMem()
	oldStatm, oldFDs, oldStat := procStatmPath, procFDsPath, procStatPath
	defer func() { procStatmPath, procFDsPath, procStatPath = oldStatm, oldFDs, oldStat }()

	dir := t.TempDir()
	procStatmPath = filepath.Join(dir, "missing")
	if readRSSKB() != 0 {
		t.Fatal("missing statm should be 0")
	}
	short := filepath.Join(dir, "short")
	if err := os.WriteFile(short, []byte("1"), 0o644); err != nil {
		t.Fatal(err)
	}
	procStatmPath = short
	if readRSSKB() != 0 {
		t.Fatal("short statm should be 0")
	}
	bad := filepath.Join(dir, "bad")
	if err := os.WriteFile(bad, []byte("1 x"), 0o644); err != nil {
		t.Fatal(err)
	}
	procStatmPath = bad
	if readRSSKB() != 0 {
		t.Fatal("bad statm should be 0")
	}
	good := filepath.Join(dir, "good")
	if err := os.WriteFile(good, []byte("1 2048"), 0o644); err != nil {
		t.Fatal(err)
	}
	procStatmPath = good
	if readRSSKB() == 0 {
		t.Fatal("good statm should be > 0")
	}

	procFDsPath = filepath.Join(dir, "missing-fd")
	if readFDs() != 0 {
		t.Fatal("missing fd dir should be 0")
	}
	procFDsPath = dir
	if readFDs() < 0 {
		t.Fatal("fd count invalid")
	}

	procStatPath = filepath.Join(dir, "missing-stat")
	if _, ok := readCPUTicks(); ok {
		t.Fatal("missing stat should fail")
	}
	noClose := filepath.Join(dir, "noclose")
	if err := os.WriteFile(noClose, []byte("bad"), 0o644); err != nil {
		t.Fatal(err)
	}
	procStatPath = noClose
	if _, ok := readCPUTicks(); ok {
		t.Fatal("stat without paren should fail")
	}
	tinyStat := filepath.Join(dir, "tiny")
	if err := os.WriteFile(tinyStat, []byte("1 (x)"), 0o644); err != nil {
		t.Fatal(err)
	}
	procStatPath = tinyStat
	if _, ok := readCPUTicks(); ok {
		t.Fatal("tiny stat should fail")
	}
	shortStat := filepath.Join(dir, "shortstat")
	if err := os.WriteFile(shortStat, []byte("1 (x) S"), 0o644); err != nil {
		t.Fatal(err)
	}
	procStatPath = shortStat
	if _, ok := readCPUTicks(); ok {
		t.Fatal("short fields stat should fail")
	}
	fields := make([]string, 13)
	for i := range fields {
		fields[i] = "0"
	}
	fields[0] = "S"
	fields[11] = "x"
	badFieldsStat := filepath.Join(dir, "badfields")
	if err := os.WriteFile(badFieldsStat, []byte("1 (x) "+strings.Join(fields, " ")), 0o644); err != nil {
		t.Fatal(err)
	}
	procStatPath = badFieldsStat
	if _, ok := readCPUTicks(); ok {
		t.Fatal("non-numeric ticks stat should fail")
	}
	fields[11] = "5"
	fields[12] = "7"
	validStat := filepath.Join(dir, "validstat")
	if err := os.WriteFile(validStat, []byte("1 (x) "+strings.Join(fields, " ")), 0o644); err != nil {
		t.Fatal(err)
	}
	procStatPath = validStat
	if ticks, ok := readCPUTicks(); !ok || ticks != 12 {
		t.Fatalf("valid stat = %d,%v want 12,true", ticks, ok)
	}

	if cpuCores(0, false, time.Now()) != 0 {
		t.Fatal("startOK false cpu cores should be 0")
	}
	if cpuCores(0, true, time.Now().Add(time.Hour)) != 0 {
		t.Fatal("future start cpu cores should be 0")
	}
	if cpuCores(math.MaxUint64, true, time.Now().Add(-time.Second)) != 0 {
		t.Fatal("ticks regression cpu cores should be 0")
	}
	_ = cpuCores(0, true, time.Now().Add(-time.Second))

	var nilGate *slowConsumerGate
	nilGate.pause()
	nilGate.release()
	nilGate.wait(context.Background())

	var tr resourceTracker
	tr.reset()
	tr.start()
	tr.start() // idempotent
	time.Sleep(120 * time.Millisecond)
	_, _, _ = tr.snapshot()
	tr.shutdown()
	tr.shutdown()
	tr.mu.Lock()
	tr.gorPeak, tr.heapPeakKB, tr.rssPeakKB = 0, 0, 0
	tr.mu.Unlock()
	tr.sample()
	tr.mu.Lock()
	tr.gorPeak, tr.heapPeakKB, tr.rssPeakKB = math.MaxUint64, math.MaxUint64, math.MaxUint64
	tr.mu.Unlock()
	tr.sample()
}

func TestCoverageReporterJSONProfileAndTLS(t *testing.T) {
	r := &reporter{}
	r.add("a")
	r.addLive("live")
	r.add("b")
	out := filepath.Join(t.TempDir(), "out.txt")
	r.out = out
	if err := r.flush(); err != nil {
		t.Fatalf("reporter flush: %v", err)
	}
	badRep := &reporter{lines: []string{"x"}, out: filepath.Join(t.TempDir(), "missing", "out.txt")}
	if err := badRep.flush(); err == nil {
		t.Fatal("reporter bad out path should fail")
	}
	emptyRep := &reporter{}
	if err := emptyRep.flush(); err != nil {
		t.Fatalf("empty reporter flush: %v", err)
	}

	if err := writeJSONReport("", jsonReport{}); err != nil {
		t.Fatal(err)
	}
	if err := writeJSONReport("x.txt", jsonReport{}); err != nil {
		t.Fatal(err)
	}
	if err := writeJSONReport(filepath.Join(t.TempDir(), "missing", "x.json"), jsonReport{}); err == nil {
		t.Fatal("bad json path should fail")
	}
	oldMarshal := marshalIndentJSON
	marshalIndentJSON = func(_ any, _, _ string) ([]byte, error) { return nil, errors.New("marshal boom") }
	if err := writeJSONReport(filepath.Join(t.TempDir(), "x.json"), jsonReport{}); err == nil {
		t.Fatal("marshal error should be returned")
	}
	marshalIndentJSON = oldMarshal

	stop, err := startCPUProfile("")
	if err != nil {
		t.Fatal(err)
	}
	stop()
	if _, err := startCPUProfile(t.TempDir()); err == nil {
		t.Fatal("cpuprofile on directory should fail")
	}
	profPath := filepath.Join(t.TempDir(), "cpu.prof")
	stop, err = startCPUProfile(profPath)
	if err != nil {
		t.Fatalf("start cpuprofile: %v", err)
	}
	if _, err := startCPUProfile(filepath.Join(t.TempDir(), "second.prof")); err == nil {
		t.Fatal("second active cpuprofile should fail")
	}
	stop()

	if cfg, err := buildClientTLSConfig(&ws.WSConfig{}, false); err != nil || cfg != nil {
		t.Fatalf("no TLS config = %v,%v", cfg, err)
	}
	if _, err := buildClientTLSConfig(&ws.WSConfig{TLSCertFile: filepath.Join(t.TempDir(), "missing")}, true); err == nil {
		t.Fatal("missing TLS cert should fail")
	}
	badCert := filepath.Join(t.TempDir(), "bad.pem")
	if err := os.WriteFile(badCert, []byte("not pem"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := buildClientTLSConfig(&ws.WSConfig{TLSCertFile: badCert}, true); err == nil {
		t.Fatal("invalid TLS cert should fail")
	}
	certPEM, _ := makeTestCertKeyPEM(t)
	goodCert := filepath.Join(t.TempDir(), "cert.pem")
	if err := os.WriteFile(goodCert, certPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	if cfg, err := buildClientTLSConfig(&ws.WSConfig{TLSCertFile: goodCert}, true); err != nil || cfg == nil || cfg.RootCAs == nil {
		t.Fatalf("valid TLS config = %v,%v", cfg, err)
	}
}

func makeTestCertKeyPEM(t *testing.T) ([]byte, []byte) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  nil,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

type coverageNestedWriterStats struct {
	WriterPool struct {
		Mode    string
		Workers int
		Neg     int64
		Wakes   uint64
		W8      uint8
		Small   int8
		Flag    bool
	}
}

type coverageFlatWriterStats struct {
	WriterPoolMode    string
	WriterPoolEnabled bool
	WriterPoolWakes   uint64
}

func TestCoverageWriterPoolReflectionHelpers(t *testing.T) {
	if _, ok := writerPoolStatField(struct{}{}, "X"); ok {
		t.Fatal("missing field should not resolve")
	}
	var nested coverageNestedWriterStats
	nested.WriterPool.Mode = "pool"
	nested.WriterPool.Workers = 4
	nested.WriterPool.Neg = -9
	nested.WriterPool.Wakes = 11
	nested.WriterPool.W8 = 8
	nested.WriterPool.Small = -3
	nested.WriterPool.Flag = true
	if v, ok := writerPoolStatField(nested, "Mode"); !ok || v.String() != "pool" {
		t.Fatalf("nested field = %v,%v", v, ok)
	}
	flat := coverageFlatWriterStats{WriterPoolMode: "perconn", WriterPoolEnabled: true, WriterPoolWakes: 5}
	if v, ok := writerPoolStatField(flat, "Mode"); !ok || v.String() != "perconn" {
		t.Fatalf("flat field = %v,%v", v, ok)
	}
	if got := writerPoolBoolStat(nested, "Flag"); !got {
		t.Fatal("bool stat = false, want true")
	}
	if got := writerPoolBoolStat(flat, "Enabled"); !got {
		t.Fatal("flat bool stat = false, want true")
	}
	if got := writerPoolBoolStat(nested, "Workers"); got {
		t.Fatal("non-bool stat = true, want false")
	}
	if got := writerPoolBoolStat(struct{}{}, "Enabled"); got {
		t.Fatal("missing bool stat = true, want false")
	}
	if got := writerPoolStringStat(nested, "Mode"); got != "pool" {
		t.Fatalf("string stat = %q", got)
	}
	if got := writerPoolStringStat(nested, "Workers"); got != "" {
		t.Fatalf("non-string stat = %q", got)
	}
	if got := writerPoolStringStat(struct{}{}, "Mode"); got != "" {
		t.Fatalf("missing string stat = %q", got)
	}
	if got := writerPoolUintStat(nested, "Wakes"); got != 11 {
		t.Fatalf("uint stat = %d", got)
	}
	if got := writerPoolUintStat(nested, "Workers"); got != 4 {
		t.Fatalf("int->uint stat = %d", got)
	}
	if got := writerPoolUintStat(nested, "Neg"); got != 0 {
		t.Fatalf("negative->uint stat = %d", got)
	}
	if got := writerPoolUintStat(nested, "Flag"); got != 0 {
		t.Fatalf("bool->uint stat = %d", got)
	}
	if got := writerPoolUintStat(struct{}{}, "Wakes"); got != 0 {
		t.Fatalf("missing uint stat = %d", got)
	}
	if got := writerPoolIntStat(nested, "Workers"); got != 4 {
		t.Fatalf("int stat = %d", got)
	}
	if got := writerPoolIntStat(nested, "Wakes"); got != 11 {
		t.Fatalf("uint->int stat = %d", got)
	}
	if got := writerPoolIntStat(nested, "Flag"); got != 0 {
		t.Fatalf("bool->int stat = %d", got)
	}
	if got := writerPoolIntStat(struct{}{}, "Workers"); got != 0 {
		t.Fatalf("missing int stat = %d", got)
	}
	if got := writerPoolInt64Stat(nested, "Workers"); got != 4 {
		t.Fatalf("int64 stat = %d", got)
	}
	if got := writerPoolInt64Stat(nested, "Wakes"); got != 11 {
		t.Fatalf("uint->int64 stat = %d", got)
	}
	if got := writerPoolInt64Stat(nested, "Flag"); got != 0 {
		t.Fatalf("bool->int64 stat = %d", got)
	}
	if got := writerPoolInt64Stat(struct{}{}, "Workers"); got != 0 {
		t.Fatalf("missing int64 stat = %d", got)
	}
}

func TestCoverageEnvSimpleHelpersAndCallbacks(t *testing.T) {
	ctx := context.Background()
	e := &env{
		ctx:      ctx,
		role:     "client",
		ctr:      &counters{},
		lat:      &latencyStore{},
		bcastLat: &latencyStore{},
		slowGate: &slowConsumerGate{},
	}
	e.pauseSlowConsumers()
	e.releaseSlowConsumers()
	e.slowGate = nil
	e.releaseSlowConsumers()
	e.slowMode = "stall"
	e.slowGate = &slowConsumerGate{}
	e.pauseSlowConsumers()
	e.releaseSlowConsumers()

	e.applySlowConsumerConfig(nil)
	e.applyPayloadConfig(nil)
	cfg := &config{slowConsumerMode: "stall", slowConsumerRatio: 0.2, slowConsumerDelay: time.Millisecond, echoPayloadSize: 11, broadcastPayloadSize: 12, slowEchoPayloadSize: 13}
	e.applySlowConsumerConfig(cfg)
	e.applyPayloadConfig(cfg)
	if e.slowMode != "stall" || e.echoPayloadSize != 11 || e.slowEchoPayloadSize != 13 {
		t.Fatalf("apply config mismatch: %+v", e)
	}
	if e.isSlowClient(nil) || e.isSlowClient(&connect.ClientConnect{}) {
		t.Fatal("non-slow client reported slow")
	}
	c := &connect.ClientConnect{}
	e.slowClients.Store(c, struct{}{})
	if !e.isSlowClient(c) {
		t.Fatal("stored slow client not detected")
	}
	e.slowMode = "none"
	if e.isSlowClient(c) {
		t.Fatal("none mode should not report slow")
	}

	e.role = "server"
	e.resetTraffic()
	e.resetTrafficAfterBroadcastSettle(3)
	e.serverBcastLat = &latencyStore{}
	e.role = "client"
	e.resetTraffic()
	e.resetTrafficAfterBroadcastSettle(4)
	e.resetTrafficStores()
	e.role = "server"
	if e.authOKCount() != 0 {
		t.Fatal("server auth count mismatch")
	}
	e.ctr.serverAuthOK.Add(2)
	if e.authOKCount() != 2 {
		t.Fatal("server auth count")
	}
	e.role = "client"
	e.ctr.authAck.Add(3)
	if e.authOKCount() != 3 {
		t.Fatal("client auth count")
	}

	e.role = "server"
	if _, ok := e.waitBroadcastSettle(1, time.Second); !ok {
		t.Fatal("non-client settle should succeed")
	}
	e.role = "client"
	e.ctr = nil
	if _, ok := e.waitBroadcastSettle(1, time.Second); !ok {
		t.Fatal("nil ctr settle should succeed")
	}
	e.ctr = &counters{}
	if _, ok := e.waitBroadcastSettle(0, time.Second); !ok {
		t.Fatal("fast0 settle should succeed")
	}
	if _, ok := e.waitBroadcastSettle(1, 0); ok {
		t.Fatal("zero timeout settle should fail")
	}
	ctxCanceled, cancel := context.WithCancel(ctx)
	cancel()
	e.ctx = ctxCanceled
	if _, ok := e.waitBroadcastSettle(1, time.Second); ok {
		t.Fatal("canceled settle should fail")
	}
	e.ctx = ctx
	settleEnv := &env{ctx: ctx, role: "client", ctr: &counters{}}
	go func() {
		time.Sleep(15 * time.Millisecond)
		settleEnv.ctr.observeBroadcastSeq(1)
		settleEnv.ctr.recordBroadcastReceipt(1)
	}()
	if seq, ok := settleEnv.waitBroadcastSettle(1, time.Second); !ok || seq != 1 {
		t.Fatalf("settle success = %d,%v", seq, ok)
	}
	if seq, ok := settleEnv.waitBroadcastSettle(1, 5*time.Millisecond); ok || seq != 0 {
		t.Fatalf("settle timeout = %d,%v", seq, ok)
	}

	// finalizeTrafficSnapshot branches.
	e.role = "client"
	snap := trafficSnapshot{}
	e.finalizeTrafficSnapshot(&snap, 0, 0, 0)
	e.ctr = &counters{}
	e.resetTraffic()
	e.ctr.observeBroadcastSeq(1)
	e.ctr.recordBroadcastReceipt(1)
	e.finalizeTrafficSnapshot(&snap, 1, 0, 0)
	if snap.bcastExpected != 1 {
		t.Fatalf("finalize expected = %d", snap.bcastExpected)
	}

	// observe/broadcast summary nil and non-nil.
	e.serverBcastLat = nil
	e.observeServerBroadcast(time.Now())
	if e.serverBroadcastSummary().calls != 0 {
		t.Fatal("nil server bcast summary")
	}
	e.serverBcastLat = &latencyStore{}
	e.serverBcastLat.add(time.Millisecond)
	e.observeServerBroadcast(time.Now().Add(-time.Millisecond))
	if e.serverBroadcastSummary().calls == 0 {
		t.Fatal("server bcast summary missing")
	}
}

func TestCoverageEnvBinaryMessageHandlers(t *testing.T) {
	e := &env{ctx: context.Background(), role: "client", ctr: &counters{}, lat: &latencyStore{}, bcastLat: &latencyStore{}, slowGate: &slowConsumerGate{}, slowMode: "none", echoPayloadSize: echoPayloadLen, broadcastPayloadSize: echoPayloadLen}
	if err := e.onBinaryMessage(uint32(echoType), nil, nil); err != nil {
		t.Fatal(err)
	}
	bad := []byte("{bad")
	if err := e.onBinaryMessage(uint32(echoType), nil, &bad); err != nil || e.ctr.parseErrors.Load() != 1 {
		t.Fatalf("echo parse error count=%d err=%v", e.ctr.parseErrors.Load(), err)
	}
	payload := makeEchoPayloadWithSize(1, 2, 64)
	if err := e.onBinaryMessage(uint32(echoType), nil, &payload); err != nil || e.ctr.echoRecv.Load() != 1 || e.ctr.recvBytes.Load() == 0 {
		t.Fatalf("echo valid count=%d err=%v", e.ctr.echoRecv.Load(), err)
	}
	zeroTS := []byte(`{"id":1,"seq":1,"ts":0,"pad":""}`)
	if err := e.onBinaryMessage(uint32(echoType), nil, &zeroTS); err != nil || e.ctr.echoRecv.Load() != 2 {
		t.Fatalf("echo zero ts err=%v", err)
	}
	bp := makeBroadcastPayload(1, time.Now().UnixNano(), 64)
	raw, _ := json.Marshal(bp)
	if err := e.onBinaryMessage(uint32(broadcastType), nil, &raw); err != nil || e.ctr.bcastRecv.Load() != 1 {
		t.Fatalf("broadcast client err=%v", err)
	}
	// Frozen accept rejection and observe rejection.
	e.ctr.bcastFrozen.Store(true)
	e.ctr.bcastCutoff.Store(0)
	bp2 := makeBroadcastPayload(2, time.Now().UnixNano(), 64)
	raw2, _ := json.Marshal(bp2)
	if err := e.onBinaryMessage(uint32(broadcastType), nil, &raw2); err != nil || e.ctr.bcastRecv.Load() != 1 {
		t.Fatalf("frozen reject changed count=%d", e.ctr.bcastRecv.Load())
	}
	e.ctr.bcastFrozen.Store(false)
	e.ctr.bcastBase.Store(10)
	bp3 := makeBroadcastPayload(5, 0, 64)
	raw3, _ := json.Marshal(bp3)
	if err := e.onBinaryMessage(uint32(broadcastType), nil, &raw3); err != nil || e.ctr.bcastRecv.Load() != 1 {
		t.Fatalf("base reject changed count=%d", e.ctr.bcastRecv.Load())
	}
	badB := []byte("{bad")
	if err := e.onBinaryMessage(uint32(broadcastType), nil, &badB); err != nil || e.ctr.bcastRecv.Load() != 2 {
		t.Fatalf("bad broadcast err=%v", err)
	}
	ack := []byte("a")
	if err := e.onBinaryMessage(uint32(authAckType), nil, &ack); err != nil || e.ctr.authAck.Load() != 1 {
		t.Fatalf("auth ack err=%v", err)
	}
	e.role = "server"
	raw4, _ := json.Marshal(makeBroadcastPayload(6, time.Now().UnixNano(), 64))
	if err := e.onBinaryMessage(uint32(broadcastType), nil, &raw4); err != nil || e.ctr.bcastRecv.Load() != 3 {
		t.Fatalf("server broadcast err=%v", err)
	}

	// onSlowBinaryMessage branches.
	se := &env{ctx: context.Background(), role: "client", ctr: &counters{}, slowGate: &slowConsumerGate{}, slowMode: "none"}
	if err := se.onSlowBinaryMessage(uint32(echoType), nil, nil); err != nil {
		t.Fatal(err)
	}
	conn := &connect.ClientConnect{}
	if err := se.onSlowBinaryMessage(uint32(authAckType), conn, &ack); err != nil || se.ctr.authAck.Load() != 1 {
		t.Fatalf("slow auth ack err=%v", err)
	}
	if _, ok := se.slowAuthed.Load(conn); !ok {
		t.Fatal("slow auth not recorded")
	}
	// role client unauthed returns early.
	unauthed := &connect.ClientConnect{}
	if err := se.onSlowBinaryMessage(uint32(echoType), unauthed, &payload); err != nil {
		t.Fatal(err)
	}
	if err := se.onSlowBinaryMessage(uint32(echoType), conn, &payload); err != nil || se.ctr.slowEchoRecv.Load() != 1 {
		t.Fatalf("slow echo valid err=%v", err)
	}
	se.slowMode = "slow"
	se.slowDelay = time.Millisecond
	if err := se.onSlowBinaryMessage(uint32(echoType), conn, &payload); err != nil {
		t.Fatal(err)
	}
	if err := se.onSlowBinaryMessage(uint32(echoType), conn, &bad); err != nil || se.ctr.slowParseErrors.Load() != 1 {
		t.Fatalf("slow echo parse err=%v", err)
	}
	if err := se.onSlowBinaryMessage(uint32(broadcastType), conn, &raw); err != nil || se.ctr.slowBcastRecv.Load() != 1 {
		t.Fatalf("slow broadcast err=%v", err)
	}
	// canceled ctx returns early.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	se.ctx = cctx
	if err := se.onSlowBinaryMessage(uint32(echoType), conn, &payload); err != nil {
		t.Fatal(err)
	}
	// slow delay canceled during timer.
	se.ctx = context.Background()
	se.slowDelay = time.Hour
	delayCtx, delayCancel := context.WithCancel(context.Background())
	se.ctx = delayCtx
	done := make(chan struct{})
	go func() {
		_ = se.onSlowBinaryMessage(uint32(echoType), conn, &payload)
		close(done)
	}()
	time.Sleep(5 * time.Millisecond)
	delayCancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("slow delay cancel did not return")
	}
}

func TestFinalizeTrafficSnapshotMinRounds(t *testing.T) {
	c := &counters{}
	c.bcastBase.Store(1)
	c.bcastMinWin.Store(2)
	c.bcastMaxWin.Store(3)
	for seq := uint64(2); seq <= 3; seq++ {
		for i := 0; i < 2; i++ {
			c.recordBroadcastReceipt(seq)
		}
	}
	e := &env{role: "client", ctr: c}
	// connected=2, no slow consumer => fast=2; window 5s / interval 1s => minRounds=5.
	var snap trafficSnapshot
	e.finalizeTrafficSnapshot(&snap, 2, 5*time.Second, time.Second)
	if snap.bcastRecv != 4 || snap.bcastExpected != 8 {
		t.Fatalf("finalize minRounds recv/expected=%d/%d, want 4/8", snap.bcastRecv, snap.bcastExpected)
	}
	// window/interval invalid => minRounds=0; rounds observed 2 => expected 4.
	var snap2 trafficSnapshot
	e.finalizeTrafficSnapshot(&snap2, 2, 0, 0)
	if snap2.bcastRecv != 4 || snap2.bcastExpected != 4 {
		t.Fatalf("finalize zero window recv/expected=%d/%d, want 4/4", snap2.bcastRecv, snap2.bcastExpected)
	}
	// role != client returns untouched.
	e2 := &env{role: "server", ctr: c}
	var snap3 trafficSnapshot
	e2.finalizeTrafficSnapshot(&snap3, 2, 5*time.Second, time.Second)
	if snap3.bcastExpected != 0 {
		t.Fatalf("server finalize mutated expected=%d", snap3.bcastExpected)
	}
}
