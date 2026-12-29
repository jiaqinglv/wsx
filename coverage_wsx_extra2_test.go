package ws

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"math"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiaqinglv/wsx/internal/clock"
	"github.com/jiaqinglv/wsx/internal/protocol"
)

func TestExtraSpaceBroadcastAndShadowBranches(t *testing.T) {
	if broadcastErrorClientID(errors.New("plain")) != 0 {
		t.Fatal("non ClientID error should map to 0")
	}
	samples := []*BroadcastRecipientError{
		NewBroadcastRecipientError(2, errors.New("b")),
		nil,
		NewBroadcastRecipientError(1, errors.New("a")),
	}
	sortBroadcastRecipientErrorsByClientID(samples)
	if samples[0].ClientID() != 2 || samples[1] != nil || samples[2].ClientID() != 1 {
		t.Fatalf("unexpected sort order: %v", samples)
	}

	(&Space{}).recordMemberVersionShadowLocked(1)
	var nilSpace *Space
	nilSpace.checkMemberVersionShadow(nil, 0)
	(&Space{}).checkMemberVersionShadow(nil, 0)
	(&Space{}).checkMemberVersionShadow(&Client{}, 0)
	asyncClosed := &Client{rwMutex: new(sync.RWMutex)}
	asyncClosed.asyncCloseStarted.Store(true)
	(&Space{}).checkMemberVersionShadow(asyncClosed, 0)
	closed := covNewClient(901, nil, nil)
	supportSetStatus(closed, CLOSED)
	(&Space{}).checkMemberVersionShadow(closed, 0)

	// Owner non-nil empty-space broadcasts (all variants) & onRelease.
	srv := asyncTestServer(t, nil)
	sp := asyncRegisterSpace(t, srv, "extra-empty-owned")
	if errs := sp.SendAll(0, HEARTBEAT, map[string]string{"a": "b"}); len(errs) != 0 {
		t.Fatalf("SendAll empty errs = %v", errs)
	}
	data := []byte("payload")
	if errs := sp.SendAllBytes(0, &data); len(errs) != 0 {
		t.Fatalf("SendAllBytes empty errs = %v", errs)
	}
	if errs := sp.SendAllText(0, &data); len(errs) != 0 {
		t.Fatalf("SendAllText empty errs = %v", errs)
	}
	released := 0
	if errs := sp.SendAllBytesOwned(0, data, func() { released++ }); len(errs) != 0 {
		t.Fatalf("SendAllBytesOwned errs = %v", errs)
	}
	if errs := sp.SendAllTextOwned(0, data, func() { released++ }); len(errs) != 0 {
		t.Fatalf("SendAllTextOwned errs = %v", errs)
	}
	if released != 2 {
		t.Fatalf("owned release count = %d, want 2", released)
	}

	// Owner non-nil member fan-out path (fanStart/observe lines).
	sp2 := asyncRegisterSpace(t, srv, "extra-member-owned")
	c := newTestAsyncClient(902, &websocket.Conn{}, srv)
	if err := sp2.Join(c); err != nil {
		t.Fatalf("join: %v", err)
	}
	if errs := sp2.SendAllText(0, &data); len(errs) != 0 {
		t.Fatalf("SendAllText member errs = %v", errs)
	}
	if errs := sp2.SendAllBytes(0, &data); len(errs) != 0 {
		t.Fatalf("SendAllBytes member errs = %v", errs)
	}

	// Empty-name parent branches (checked and unchecked).
	s1, _ := NewSpace("extra-child", nil)
	emptyParent := &Space{}
	s1.SetFatherSpace(emptyParent)
	if err := s1.SetFatherSpaceChecked(emptyParent); err == nil {
		t.Fatal("SetFatherSpaceChecked with empty-name parent should error")
	}
	if s1.GetFatherSpace() != nil {
		t.Fatal("father should remain nil")
	}
}

func TestExtraSpaceFatherLockRetryBranches(t *testing.T) {
	srv := covManualServer()
	// Same-adapter retry: owners change while blocked on relMu.
	s, _ := NewSpace("retry-child", nil)
	p, _ := NewSpace("retry-parent", nil)
	ad := adapterForOwner(nil)
	ad.relMu.Lock()
	done := make(chan func(), 1)
	go func() { done <- s.lockFatherRelations(p) }()
	waitForCondition(t, time.Second, func() bool {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		s := string(buf[:n])
		return strings.Contains(s, "Space).lockFatherRelations") && strings.Contains(s, "sync.(*Mutex).Lock")
	}, "goroutine did not block in lockFatherRelations")
	s.spaceMutex.Lock()
	s.owner = srv
	s.spaceMutex.Unlock()
	p.spaceMutex.Lock()
	p.owner = srv
	p.spaceMutex.Unlock()
	ad.relMu.Unlock()
	unlock := <-done
	unlock()

	// Cross-adapter retry: second adapter locked until owner changes.
	cs, _ := NewSpace("cross-child", nil)
	cp, _ := NewSpace("cross-parent", nil)
	if err := srv.JoinSpace(cp); err != nil {
		t.Fatalf("JoinSpace cp: %v", err)
	}
	ca := adapterForOwner(nil)
	pa := adapterForOwner(srv)
	first, second := ca, pa
	if first.namespace > second.namespace {
		first, second = second, first
	}
	_ = first
	second.relMu.Lock()
	done2 := make(chan func(), 1)
	go func() { done2 <- cs.lockFatherRelations(cp) }()
	waitForCondition(t, time.Second, func() bool {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		s := string(buf[:n])
		return strings.Contains(s, "Space).lockFatherRelations") && strings.Contains(s, "sync.(*Mutex).Lock")
	}, "goroutine did not block in cross lockFatherRelations")
	cp.spaceMutex.Lock()
	cp.owner = nil
	cp.spaceMutex.Unlock()
	second.relMu.Unlock()
	unlock2 := <-done2
	unlock2()
}

func TestExtraDispatchPartitionWide(t *testing.T) {
	buf := acquireBroadcastDispatchBuf()
	members := []spaceMember{{id: 1}, {id: 2}}
	batches := buf.partitionBatches(nil, members, 257)
	if len(batches) == 0 || len(batches) > len(members) {
		t.Fatalf("wide partition batches = %d", len(batches))
	}
	releaseBroadcastDispatchBuf(buf)
}

func TestExtraSpaceAsyncHelpers(t *testing.T) {
	var nilTask *BroadcastTask
	if nilTask.hasAuthCallbacks() {
		t.Fatal("nil hasAuthCallbacks")
	}
	origNew := broadcastDispatchBufPool.New
	broadcastDispatchBufPool = sync.Pool{}
	b := acquireBroadcastDispatchBuf()
	if b == nil {
		t.Fatal("acquire nil pool returned nil")
	}
	releaseBroadcastDispatchBuf(b)
	broadcastDispatchBufPool = sync.Pool{New: origNew}
	b = acquireBroadcastDispatchBuf()
	if b == nil {
		t.Fatal("acquire pool New returned nil")
	}
	releaseBroadcastDispatchBuf(b)
	releaseBroadcastDispatchBuf(nil)
	oversized := &broadcastDispatchBuf{
		members:      make([]spaceMember, 1, maxMemberBufCap+1),
		shardMembers: make([]spaceMember, 1, maxMemberBufCap+1),
		shardOf:      make([]uint8, maxMemberBufCap+1),
	}
	releaseBroadcastDispatchBuf(oversized)

	// broadcastOutcomeBatch default/deleted/canceled sample mapping and caps.
	task := &BroadcastTask{maxSamples: 2}
	batch := &broadcastOutcomeBatch{}
	batch.record(task, asyncSendStatus(99), 1, nil)
	if batch.failed != 1 || len(batch.samples) != 1 || batch.samples[0].status != asyncSendFailed {
		t.Fatalf("default record mismatch: %+v", batch)
	}
	batch.flush(nil)
	batch.flushLocked(nil)
	var nilBatch *broadcastOutcomeBatch
	nilBatch.flushLocked(&BroadcastTask{})
	batch.record(task, asyncSendDeleted, 2, nil)
	batch.record(task, asyncSendCanceled, 3, nil)
	batch.record(task, asyncSendFailed, 4, nil)
	batch.flushLocked(task)
	if len(task.samples) != 2 {
		t.Fatalf("sample cap not enforced: %d", len(task.samples))
	}
	task2 := &BroadcastTask{maxSamples: 10}
	b2 := &broadcastOutcomeBatch{samples: []broadcastOutcomeSample{
		{clientID: 1, status: asyncSendDeleted},
		{clientID: 2, status: asyncSendCanceled},
		{clientID: 3, status: asyncSendFailed},
	}}
	b2.flushLocked(task2)
	if len(task2.samples) != 3 || !errors.Is(task2.samples[0], ErrSpaceDeleted) ||
		!errors.Is(task2.samples[1], ErrBroadcastCanceled) ||
		!errors.Is(task2.samples[2], errBroadcastRecipientFailed) {
		t.Fatalf("flush sample errors mismatch: %+v", task2.samples)
	}

	// recordAsyncSendResultBatch / recordAsyncSendResult status branches.
	srv := covManualServer()
	h := &spaceBroadcastHub{server: srv}
	statuses := []asyncSendStatus{
		asyncSendEnqueued, asyncSendSkipped, asyncSendDeleted, asyncSendCanceled,
		asyncSendAuthUnsupported, asyncSendAborted, asyncSendFailed, asyncSendStatus(99),
	}
	for _, st := range statuses {
		acc := &broadcastOutcomeBatch{}
		tsk := &BroadcastTask{maxSamples: 4}
		h.recordAsyncSendResultBatch(acc, tsk, 7, asyncSendResult{status: st, err: errors.New("e")})
		if !tsk.deleteRequested.Load() && st == asyncSendDeleted {
			t.Fatal("batch deleted should set deleteRequested")
		}
		h.recordAsyncSendResult(&BroadcastTask{maxSamples: 4}, 7, asyncSendResult{status: st, err: errors.New("e")})
	}
	// abortedOutcome true path for asyncSendAborted.
	abortedTask := &BroadcastTask{maxSamples: 4}
	abortedTask.cancelRequested.Store(true)
	acc := &broadcastOutcomeBatch{}
	h.recordAsyncSendResultBatch(acc, abortedTask, 1, asyncSendResult{status: asyncSendAborted, err: errors.New("x")})
	if acc.canceled != 1 {
		t.Fatalf("aborted batch canceled = %d", acc.canceled)
	}
	abortedTask2 := &BroadcastTask{maxSamples: 4}
	abortedTask2.cancelRequested.Store(true)
	h.recordAsyncSendResult(abortedTask2, 1, asyncSendResult{status: asyncSendAborted, err: errors.New("x")})
	if abortedTask2.result.Canceled != 1 {
		t.Fatalf("aborted task canceled = %d", abortedTask2.result.Canceled)
	}

	// startWorkersLocked stopping branch with nil workersDone.
	hStop := &spaceBroadcastHub{}
	hStop.stoppingFlag.Store(true)
	hStop.startWorkersLocked()
	if hStop.workersDone == nil {
		t.Fatal("workersDone not created")
	}
	select {
	case <-hStop.workersDone:
	default:
		t.Fatal("stopping hub workersDone not closed")
	}
	hStop2 := &spaceBroadcastHub{}
	hStop2.stoppingFlag.Store(true)
	hStop2.workersDone = make(chan struct{})
	close(hStop2.workersDone)
	hStop2.startWorkersLocked()

	// startWorkersLocked with workers=0 and workerLoop batchSize<1.
	hW := &spaceBroadcastHub{cfg: spaceBroadcastConfig{workers: 0, batchSize: 0}}
	hW.mu.Lock()
	hW.startWorkersLocked()
	hW.mu.Unlock()
	if hW.workers != 1 {
		t.Fatalf("workers = %d, want 1", hW.workers)
	}
	hW.mu.Lock()
	hW.shardQueues[0] = append(hW.shardQueues[0], broadcastJob{})
	wake := hW.wakes[0]
	hW.mu.Unlock()
	wakeNonBlocking(wake)
	waitForCondition(t, time.Second, func() bool {
		hW.mu.Lock()
		defer hW.mu.Unlock()
		return len(hW.shardQueues[0]) == 0
	}, "worker did not drain zero batch job")
	hW.mu.Lock()
	hW.stoppingFlag.Store(true)
	wake = hW.wakes[0]
	hW.mu.Unlock()
	wakeNonBlocking(wake)
	waitForCondition(t, time.Second, func() bool {
		hW.mu.Lock()
		defer hW.mu.Unlock()
		return hW.workersRunning == 0
	}, "worker did not exit")

	// sendPreparedForSpaceAsync frame nil + frame paths with writer pool terminal.
	for _, withFrame := range []bool{false, true} {
		srvA := asyncTestServer(t, nil)
		sp := asyncRegisterSpace(t, srvA, "async-pool-frame")
		c := covNewClient(910, &websocket.Conn{}, srvA)
		c.OnError = func(EventError, error) {}
		c.writerPoolMode = true
		if err := sp.Join(c); err != nil {
			t.Fatalf("join: %v", err)
		}
		taskA := &BroadcastTask{maxSamples: 4}
		var frame *frameBudget
		if withFrame {
			frame = newFrameBudget(srvA, 0, 2)
		}
		tok := testSpaceToken(sp, c.ID)
		res := c.sendPreparedForSpaceAsync(sp, tok, websocket.TextMessage, []byte("x"), false, frame, taskA)
		if res.status != asyncSendFailed || !errors.Is(res.err, ErrClientClosed) {
			t.Fatalf("frame=%v async send res = %+v", withFrame, res)
		}
	}
}

func TestExtraTLSHelpers(t *testing.T) {
	if cloneX509CertificateFallback(nil) != nil {
		t.Fatal("nil cert clone should be nil")
	}
	rsaKey, errRSA := rsa.GenerateKey(rand.Reader, 1024)
	if errRSA != nil {
		t.Fatal(errRSA)
	}
	ecKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	_, edKey, _ := ed25519.GenerateKey(rand.Reader)
	cert := &x509.Certificate{
		Raw:                         []byte{1},
		SerialNumber:                big.NewInt(9),
		Issuer:                      pkix.Name{Names: []pkix.AttributeTypeAndValue{{Type: asn1.ObjectIdentifier{1, 2, 3}, Value: "i"}}, ExtraNames: []pkix.AttributeTypeAndValue{{Type: asn1.ObjectIdentifier{1, 2, 4}, Value: "e"}}},
		Subject:                     pkix.Name{Names: []pkix.AttributeTypeAndValue{{Type: asn1.ObjectIdentifier{1, 2, 5}, Value: "s"}}},
		Extensions:                  []pkix.Extension{{Id: asn1.ObjectIdentifier{1, 2, 6}, Value: []byte{2}}},
		ExtraExtensions:             []pkix.Extension{{Id: asn1.ObjectIdentifier{1, 2, 7}, Value: []byte{3}}},
		UnhandledCriticalExtensions: []asn1.ObjectIdentifier{{1, 2, 8}},
		ExtKeyUsage:                 []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		UnknownExtKeyUsage:          []asn1.ObjectIdentifier{{1, 2, 9}},
		SubjectKeyId:                []byte{4},
		AuthorityKeyId:              []byte{5},
		DNSNames:                    []string{"example.com"},
		EmailAddresses:              []string{"a@example.com"},
		IPAddresses:                 []net.IP{{127, 0, 0, 1}},
		URIs:                        []*url.URL{nil, {Host: "example.com"}},
		PermittedDNSDomains:         []string{"example.com"},
		ExcludedDNSDomains:          []string{"bad.example.com"},
		PermittedIPRanges:           []*net.IPNet{nil, {IP: net.IPv4(10, 0, 0, 0), Mask: net.CIDRMask(8, 32)}},
		ExcludedIPRanges:            []*net.IPNet{nil, {IP: net.IPv4(10, 0, 0, 0), Mask: net.CIDRMask(8, 32)}},
		PermittedEmailAddresses:     []string{"a@example.com"},
		ExcludedEmailAddresses:      []string{"b@example.com"},
		PermittedURIDomains:         []string{"example.com"},
		ExcludedURIDomains:          []string{"bad.example.com"},
		CRLDistributionPoints:       []string{"http://crl"},
		PolicyIdentifiers:           []asn1.ObjectIdentifier{{1, 2, 10}},
		Policies:                    []x509.OID{{}},
		PublicKey:                   &rsaKey.PublicKey,
	}
	cp := cloneX509CertificateFallback(cert)
	if cp == cert || cp.SerialNumber == cert.SerialNumber || cp.PublicKey == cert.PublicKey {
		t.Fatal("deep clone aliased fields")
	}
	ecCert := &x509.Certificate{PublicKey: &ecKey.PublicKey}
	cloneX509CertificateFallback(ecCert)
	edCert := &x509.Certificate{PublicKey: edKey}
	cloneX509CertificateFallback(edCert)
	nilPubRSA := &x509.Certificate{PublicKey: (*rsa.PublicKey)(nil)}
	cloneX509CertificateFallback(nilPubRSA)
	nilFieldsCert := &x509.Certificate{}
	cloneX509CertificateFallback(nilFieldsCert)

	// readTLSCertFiles cert/key read error branches.
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	certPEM, keyPEM := genReloadTestCert(t, "extra", 33)
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := readTLSCertFiles(dir, keyFile); err == nil {
		t.Fatal("cert read dir should fail")
	}
	if _, _, _, err := readTLSCertFiles(certFile, dir); err == nil {
		t.Fatal("key read dir should fail")
	}
	if tlsCertificateContentSignature(nil) != (tlsFileSignature{}) {
		t.Fatal("nil cert content signature should be zero")
	}
	if certFileMatchesCertificate(certPEM, nil) || certFileMatchesCertificate(certPEM, &tls.Certificate{}) {
		t.Fatal("nil/empty cert should not match")
	}
	if certFileMatchesCertificate([]byte("not pem"), &tls.Certificate{Certificate: [][]byte{{1}}}) {
		t.Fatal("garbage PEM should not match")
	}
	block, _ := pem.Decode(certPEM)
	singlePEM := pem.EncodeToMemory(block)
	if certFileMatchesCertificate(singlePEM, &tls.Certificate{Certificate: [][]byte{block.Bytes, {1}}}) {
		t.Fatal("der count mismatch should not match")
	}

	// fileTLSConfig cached cert with matching certPEM but bad key -> content signature branch.
	cfg := &WSConfig{Addr: "127.0.0.1:0", TLSCertFile: certFile, TLSKeyFile: keyFile}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if err := os.WriteFile(keyFile, []byte("bad key"), 0o600); err != nil {
		t.Fatal(err)
	}
	srvKey := &Server{}
	if _, err := srvKey.fileTLSConfig(cfg); err != nil {
		t.Fatalf("fileTLSConfig bad key reuse: %v", err)
	}
	if !srvKey.tlsReloadSigSet {
		t.Fatal("reload sig not set on bad key reuse")
	}

	// fileTLSConfig cached cert where cert file no longer matches -> fallback signature branch.
	cfg2 := &WSConfig{Addr: "127.0.0.1:0", TLSCertFile: certFile, TLSKeyFile: keyFile}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := cfg2.Validate(); err != nil {
		t.Fatalf("Validate2: %v", err)
	}
	if err := os.WriteFile(certFile, []byte("changed"), 0o600); err != nil {
		t.Fatal(err)
	}
	srvMismatch := &Server{}
	if _, err := srvMismatch.fileTLSConfig(cfg2); err != nil {
		t.Fatalf("fileTLSConfig mismatch reuse: %v", err)
	}
}

func TestExtraWriterPoolHelpers(t *testing.T) {
	if normalizeWriterPoolWorkers(writerPoolMaxWorkers+5) != writerPoolMaxWorkers {
		t.Fatal("workers max clamp")
	}
	if normalizeWriterPoolBatchSize(writerPoolMaxBatchSize+5) != writerPoolMaxBatchSize {
		t.Fatal("batch max clamp")
	}
	if normalizeWriterPoolOverflowWorkers(writerPoolMaxOverflowWorkers+5) != writerPoolMaxOverflowWorkers {
		t.Fatal("overflow max clamp")
	}
	if normalizeWriterPoolOverflowWorkers(-1) != 0 {
		t.Fatal("overflow negative")
	}
	if writerPoolShardCount(0) != 1 {
		t.Fatal("shard count zero")
	}

	// start nil/duplicate/stopping.
	var nilSched *writerPoolScheduler
	nilSched.start()
	sched := newWriterPoolScheduler(1, 1, 0)
	sched.start()
	sched.start()
	sched.stopping.Store(true)
	s2 := newWriterPoolScheduler(1, 1, 0)
	s2.stopping.Store(true)
	s2.start()
	_ = sched.stop(context.Background())
	_ = s2.stop(context.Background())

	if sched.submit(writerPoolToken{}) {
		t.Fatal("submit nil client should fail")
	}

	// popShardLocked compaction + trailing reset.
	c := &Client{ID: 42}
	sPop := newWriterPoolScheduler(1, 1, 0)
	sh := &sPop.shards[0]
	sh.ready = make([]writerPoolToken, 128)
	for i := range sh.ready {
		sh.ready[i] = writerPoolToken{client: c, epoch: 99}
	}
	if _, ok := sPop.popShardLocked(sh); ok {
		t.Fatal("stale tokens should not pop valid")
	}
	sh.ready = make([]writerPoolToken, 2)
	sh.ready[0] = writerPoolToken{client: c, epoch: 1}
	sh.queued = map[*Client]uint64{c: 1}
	sh.state.Store(writerPoolShardReadyInc | writerPoolShardPendingInc)
	if tok, ok := sPop.popShardLocked(sh); !ok || tok.client != c {
		t.Fatalf("pop valid = %v,%v", tok, ok)
	}
	if tok, ok := sPop.tryPopShards(-1); ok {
		t.Fatalf("empty tryPop = %v", tok)
	}
	if tok, ok := (&writerPoolScheduler{}).tryPopShards(0); ok {
		t.Fatalf("nil shards tryPop = %v", tok)
	}

	// runToken nil client / epoch mismatch / CAS fail.
	sRun := newWriterPoolScheduler(1, 1, 0)
	sRun.runToken(0, false, writerPoolToken{}, 0)
	rc := &Client{ID: 7}
	sRun.runToken(0, false, writerPoolToken{client: rc, epoch: 1}, 0)
	if sRun.staleTokens.Load() != 1 {
		t.Fatalf("staleTokens = %d", sRun.staleTokens.Load())
	}
	sRun.runToken(0, false, writerPoolToken{client: rc, epoch: 0}, 0)
	if sRun.staleTokens.Load() != 2 {
		t.Fatalf("staleTokens CAS fail = %d", sRun.staleTokens.Load())
	}
	var nilS *writerPoolScheduler
	nilS.maybeSpawnOverflow()
	(&writerPoolScheduler{maxOverflow: 0}).maybeSpawnOverflow()
	sRun.recordWait(0)
	sRun.recordWrite(-time.Second)
	sRun.recordWriteError(nil)
	if isWriterPoolPeerCloseError(nil) || isWriterPoolLocalClosedError(nil) || isWriterPoolTimeoutError(nil) {
		t.Fatal("nil error classifiers should be false")
	}
	if !isWriterPoolPeerCloseError(syscall.EPIPE) {
		t.Fatal("EPIPE peer close expected")
	}
	sRun.recordWriteErrorWithClose(nil, false)
	if writerPoolHistogramRank(0, 50) != 1 {
		t.Fatal("zero rank should be 1")
	}
	var zeroCounts [writerPoolHistSlots]uint64
	if writerPoolHistogramQuantile(&zeroCounts, 1, 50, 0) != 0 {
		t.Fatal("zero counts quantile should be 0")
	}
	oneCounts := zeroCounts
	oneCounts[5] = 1
	if writerPoolHistogramQuantile(&oneCounts, 10, 50, 0) == 0 {
		t.Fatal("fallback quantile should find nonzero count")
	}
	if writerPoolHistogramApproxInt64(math.MaxUint64) != math.MaxInt64 {
		t.Fatal("approx int64 clamp failed")
	}
	var nilH *writerPoolLatencyHistogram
	if p50, p95, p99 := nilH.quantiles(0); p50 != 0 || p95 != 0 || p99 != 0 {
		t.Fatal("nil quantiles should be zero")
	}

	// stop nil / canceled ctx with active wg -> err / after stopped -> nil.
	if err := nilS.stop(nil); err != nil {
		t.Fatalf("nil stop = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	sStall := newWriterPoolScheduler(1, 0, 0)
	sStall.wg.Add(1)
	if err := sStall.stop(ctx); !errors.Is(err, context.Canceled) {
		sStall.wg.Done()
		t.Fatalf("canceled stop = %v", err)
	}
	sStall.wg.Done()
	waitForCondition(t, time.Second, func() bool {
		select {
		case <-sStall.stopDone:
			return true
		default:
			return false
		}
	}, "stalled scheduler did not stop")
	if err := sStall.stop(ctx); err != nil {
		t.Fatalf("stop after done with canceled ctx = %v", err)
	}

	if nilS.wakeCount() != 0 || !nilS.isStopped() {
		t.Fatal("nil wakeCount/isStopped mismatch")
	}
	if nilS.snapshot() != (writerPoolStatsSnapshot{}) {
		t.Fatal("nil snapshot should be zero")
	}
	neg := &writerPoolScheduler{workers: 1}
	neg.busyWorkers.Store(-5)
	if snap := neg.snapshot(); snap.activeClients != 0 {
		t.Fatalf("negative activeClients = %d", snap.activeClients)
	}

	// ensureWriterPool branches.
	var nilSrv *Server
	if nilSrv.ensureWriterPool(1) != nil {
		t.Fatal("nil server ensureWriterPool")
	}
	if (&Server{}).ensureWriterPool(1, 2, 3) != nil {
		t.Fatal("nil config ensureWriterPool")
	}
	disabled := &Server{cfg: &WSConfig{}}
	if disabled.ensureWriterPool(1, 2, 3) != nil {
		t.Fatal("disabled ensureWriterPool")
	}
	stopping := &Server{cfg: &WSConfig{WriterPoolEnabled: true}}
	atomic.StoreInt32(&stopping.state, serverStateStopping)
	if stopping.ensureWriterPool(1) != nil {
		t.Fatal("stopping ensureWriterPool")
	}
	if nilSrv.stopWriterPool(nil) != nil {
		t.Fatal("nil stopWriterPool")
	}
	if (&Server{}).stopWriterPool(nil) != nil {
		t.Fatal("no pool stopWriterPool")
	}

	// startPoolWriter nil / WSServer nil / pool nil.
	var nilC *Client
	nilC.startPoolWriter()
	cNoSrv := &Client{}
	cNoSrv.startPoolWriter()
	if cNoSrv.writerPoolState.Load() != int32(writerPoolTerminal) {
		t.Fatal("startPoolWriter without server should terminal")
	}
	cNoPool := covNewClient(930, nil, &Server{cfg: &WSConfig{}})
	cNoPool.startPoolWriter()
	if cNoPool.writerPoolState.Load() != int32(writerPoolTerminal) {
		t.Fatal("startPoolWriter with nil pool should terminal")
	}

	// schedulePoolWrite nil/pool nil/default state.
	nilC.schedulePoolWrite()
	(&Client{}).schedulePoolWrite()
	cTerm := &Client{ID: 931}
	cTerm.writerPoolSched.Store(newWriterPoolScheduler(1, 0, 0))
	cTerm.writerPoolState.Store(int32(writerPoolState(99)))
	cTerm.schedulePoolWrite()

	if nilC.poolClosed() || (&Client{}).poolClosed() {
		t.Fatal("nil/closedCh nil poolClosed should be false")
	}
	cEmpty := covNewClient(929, nil, nil)
	if cEmpty.writerPoolClosingForError() {
		t.Fatal("false writerPoolClosingForError")
	}
	if nilC.writerPoolClosingForError() {
		t.Fatal("nil writerPoolClosingForError")
	}
	if dd := (&Client{}).poolDrainDeadline(); dd.IsZero() {
		t.Fatal("poolDrainDeadline fallback zero")
	}

	// runPoolWriter nil and three CAS fail / drain failure branches.
	nilC.runPoolWriter(0)
	sBatch := newWriterPoolScheduler(1, 1, 0)
	srvRW := covManualServer()
	serverConn, clientConn := supportNewWSPair(t)
	_ = serverConn
	// line 1090: processed>=batchSize and CAS fails with terminal state.
	rw := NewWebSocketClient(932, "rw", "/", PC_WEB, clientConn, srvRW)
	defer rw.Close()
	supportSetStatus(rw, CONNECTED)
	rw.writerPoolSched.Store(sBatch)
	rw.writerPoolState.Store(int32(writerPoolTerminal))
	testSendEnqueue(rw, outboundMessage{messageType: websocket.TextMessage, data: []byte("x")})
	rw.runPoolWriter(0)
	// line 1118: empty queue and CAS fails with terminal state.
	rw2 := covNewClient(933, nil, srvRW)
	rw2.writerPoolState.Store(int32(writerPoolTerminal))
	rw2.runPoolWriter(0)
	// line 1102: closed pool + drain failure.
	rw3 := covNewClient(934, nil, srvRW)
	rw3.closedCh = make(chan struct{})
	close(rw3.closedCh)
	rw3.inFlightFinalized = true
	rw3.writerPoolState.Store(int32(writerPoolRunning))
	testSendEnqueue(rw3, outboundMessage{messageType: websocket.TextMessage, data: []byte("x")})
	rw3.runPoolWriter(0)
}

func TestExtraHeartbeatAndProtocolBranches(t *testing.T) {
	// queueHeartbeatRearm fallback cap when config is nil.
	srvNilCfg := &Server{}
	srvNilCfg.queueHeartbeatRearm(&Client{ID: 5}, 3)
	srvNilCfg.heartbeatRearmMu.Lock()
	req, ok := srvNilCfg.heartbeatRearmPending[5]
	srvNilCfg.heartbeatRearmMu.Unlock()
	if !ok || req.epoch != 3 {
		t.Fatal("queueHeartbeatRearm fallback entry missing")
	}

	// runIndexModeScan due reinsert false -> reevaluate latest due path.
	fake := clock.NewFake(time.Unix(22000, 0))
	srv := newHBIndexServer(t, "index", 4, 1000, 5, 5, fake)
	forceHBIndexQualified(srv)
	now := srv.heartbeatNow()
	c := registerHBClient(t, srv, 811, true)
	idx := srv.heartbeatIdx
	sh := idx.shardFor(c.ID)
	token := c.connState.RegistrationToken()
	authEpoch := c.connState.AuthEpoch()
	entry := &heartbeatEntry{
		id: c.ID, token: token, kind: heartbeatEntryHeartbeat, authEpoch: authEpoch, deadlineRel: 0,
	}
	other := &heartbeatEntry{id: c.ID, token: token, kind: heartbeatEntryHeartbeat, authEpoch: authEpoch, deadlineRel: 100}
	width := idx.cfg.fp.BucketWidthNs
	if width <= 0 {
		width = int64(minHeartbeatBucketWidth)
	}
	key := floorDiv(0, width)
	sh.mu.Lock()
	b := &heartbeatBucket{key: key}
	entry.bucket = b
	entry.bucketKey = key
	b.head = entry
	b.tail = entry
	b.count = 1
	sh.buckets[key] = b
	sh.heap = append(sh.heap, b)
	b.heapIndex = len(sh.heap) - 1
	sh.bucketsN++
	sh.entries[c.ID] = other
	sh.mu.Unlock()
	future := heartbeatNowInfo{wall: fake.Now(), rel: now.rel + int64(time.Hour), origin: now.origin}
	srv.runIndexModeScan(idx.cfg, future)
	if srv.Stats().HeartbeatIndexDue == 0 {
		t.Fatal("index scan did not mark due")
	}

	// protocol auto inbound lock race: external lock wins with v2 while v1 decodes.
	p := newConnProtocol("auto", false)
	frame, err := protocol.CodecV1{}.EncodeFrame(HEARTBEAT, []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	done := make(chan struct {
		protoErr bool
		err      error
	}, 1)
	go func() {
		_, _, pe, derr := p.decodeInbound(frame, 0)
		done <- struct {
			protoErr bool
			err      error
		}{pe, derr}
	}()
	waitForCondition(t, time.Second, func() bool {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		s := string(buf[:n])
		return strings.Contains(s, "lockAutoInbound") && strings.Contains(s, "sync.(*Mutex).Lock")
	}, "decodeInbound did not block in lockAutoInbound")
	p.state.Store(&connProtocolState{codec: protocol.CodecV2{}, version: protocol.CodecVersionV2, locked: true})
	p.mu.Unlock()
	got := <-done
	if !got.protoErr || got.err == nil || !strings.Contains(got.err.Error(), "protocol") {
		t.Fatalf("decodeInbound mismatch = %+v", got)
	}
}
