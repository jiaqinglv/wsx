# 专项 profile 评审确认记录（2026-12-29）

> 状态：**仓库内自动评审记录，正式独立评审仍待外部**。本文对 [`testdata/bench/profiles/MANIFEST.txt`](../../testdata/bench/profiles/MANIFEST.txt) 的 10 组 profile（2026-12-24 5 组 + 2026-12-27 5 组）做文件完整性校验与覆盖项复核，记录校验结果、口径边界与评审结论。**不伪造外部 reviewer 签名，不伪造 PASS/数值**；本记录不是 CI 固定门禁基线或正式签核。

- 日期：2026-12-29
- 范围：10 组 profile（`heartbeat_scan_modes`、`space_shared_frame`、`callback_control`、`sharded_pool_submit_parallel`、`server_clients`、`framepool`、`stop_notify`、`connect_async_wait`、`auth_slot_saturation`、`broadcast_batch`）及其配套 `*.pprof` / `*.top.txt` / 汇总 `testdata/bench/*-2026-12-27.txt`。
- 口径（统一限定）：均为**本地 N100 / 4 线程 / loopback（适用处）短采样**，pprof 为 `-benchtime=300ms -count=1`（`stop_notify` 为 `1s -count=1`；`broadcast_batch` 为 `300ms -count=3`），**不是 `ubuntu-latest` + `go.mod` Go 版本的 CI 固定门禁基线**；mem profile 包含 benchmark setup/测试构造分配，不能直接当作稳态 per-op 分配；`*.top.txt` 为派生摘要，不参与门禁。原始基准汇总见 [`../performance/p6_profiling.md`](../performance/p6_profiling.md) §10 及 `testdata/bench/framepool-gc-2026-12-27.txt`、`stop_notify-profile-2026-12-27.txt`、`connect_async_wait-profile-2026-12-27.txt`、`auth_slot_saturation-profile-2026-12-27.txt`、`broadcast_batch-2026-12-27.txt`。
- 上游评估/签核清单引用：[`post_v2_release_readiness_2026-12-27.md`](post_v2_release_readiness_2026-12-27.md) §0/§6（专项 profile 建议评审确认或记录豁免）、[`release_signoff_v2.1.0.md`](release_signoff_v2.1.0.md) §3 与 [`release_signoff_preprod_gray_soak_2026-12-28.md`](release_signoff_preprod_gray_soak_2026-12-28.md)（仅本地证据，非外部签核）。

## 1. MANIFEST 字节数与 sha256 校验

### 1.1 校验方法（实际执行）

读取 `testdata/bench/profiles/MANIFEST.txt` 中形如 `<文件名>\t<字节数>\t<sha256>` 的 40 条清单行（每行按 tab 分隔），对 `testdata/bench/profiles/` 下对应文件计算实际字节数与 `sha256sum` 并逐条比对：

```bash
python3 - <<'EOF'
import hashlib, os
manifest='testdata/bench/profiles/MANIFEST.txt'
for line in open(manifest, encoding='utf-8'):
    line=line.strip()
    if not line or line.startswith('#') or line.startswith('##'):
        continue
    parts=line.split('\t')
    if len(parts)==3 and parts[1].isdigit() and len(parts[2])==64:
        name,size,sha=parts
        p=os.path.join('testdata/bench/profiles', name)
        data=open(p,'rb').read()
        ok=(len(data)==int(size) and hashlib.sha256(data).hexdigest()==sha)
        print(('OK' if ok else 'MISMATCH'), name)
EOF
```

`MANIFEST.txt` 自身 SHA-256：`ed8607f16422ca565a68517294afed268eba528ce24e1b954f69b84d1eae09a8`（12546 字节，mtime `2026-12-27 15:57:01 +0800`）。

### 1.2 校验结果汇总

- 清单条目总数：**40**（10 组 × 4 文件：`*.cpu.pprof`、`*.mem.pprof`、`*.cpu.top.txt`、`*.mem.top.txt`）。
- **一致（字节数 + sha256 均匹配）：21 条**
  - **全部 20 个 `.pprof` 二进制文件一致**（10 组 × CPU/内存各 1）；这是 profile 本体证据，校验通过。
  - `callback_control.cpu.top.txt` 一致（1707 字节，sha256 `a8f020e9…7b0020`）。
- **不一致：19 条，全部为 `*.top.txt` 派生摘要文件**（字节数与 sha256 均变化；内容经抽样核对与 MANIFEST 关键摘要一致，见 §1.3）。
- 结论：**pprof 二进制证据完整性可确认**；`.top.txt` 清单记录存在漂移（派生摘要文件在磁盘 mtime 为 `2026-12-28 21:25` 被重新生成，而 `MANIFEST.txt` 最后修改于 `2026-12-27 15:57`；匹配的 `callback_control.cpu.top.txt` mtime 为 `2026-12-24 06:37`）。本次评审**未修改** `MANIFEST.txt` 或任何 profile 文件，按“记录豁免（派生摘要清单待后续在文档/清单窗口刷新）”处理；不将其误报为 pprof 本体篡改。

#### 1.2.1 19 个不一致 `.top.txt` 明细（MANIFEST 值 vs 磁盘实际值）

| 文件 | MANIFEST 字节 | 磁盘字节 | MANIFEST sha256 | 磁盘实际 sha256 |
|---|---:|---:|---|---|
| `callback_control.mem.top.txt` | 2503 | 2613 | `d843b3d3d54a9c049fe4e45029bc32b4ed04744536577c8d545d094b69e62a4c` | `29d3535aebb0f753f5137f8dfc9556a263f04986f8065b3e2db74fc2e2c4d337` |
| `heartbeat_scan_modes.cpu.top.txt` | 1915 | 1945 | `2ed30838526b1938a5277723335d0989a2a92a0f38cee2ce626721a5929ff11d` | `ca4bf990a999bd8009efc1377c009ae44a6b1bfad138f19965272177c18b2ba7` |
| `heartbeat_scan_modes.mem.top.txt` | 1977 | 2097 | `256404d7d05a2af7002cdadd106ec0cf3920610673906dec21f8bbdbd7909add` | `6665e39d16cbe2121f16dbcf225c5ab9b7162e14ddbed1df24762079ca979a56` |
| `server_clients.cpu.top.txt` | 2317 | 2352 | `c4656ff9f9c9a3197e277b0ea3301941d568bab0c10c0bf1efe5f25382068df1` | `687df21750d8904d5c5e8c9b89076b3664a312a4dd403ce312c1dc25b6cca0c8` |
| `server_clients.mem.top.txt` | 2394 | 2444 | `ca59c7a0dec1f73fac98e3f65c58bace20dd6907706bfe0d7bb52fc8741d80f3` | `f7a594ec1004a2a30db9c0dd73e784f9f1b3a13abb79de64cc437be7869a930b` |
| `sharded_pool_submit_parallel.cpu.top.txt` | 1902 | 1917 | `9df8fd8cac513637f6d0016c3b39950935438c30edec207040f48b73346a298a` | `a8ea17d16295ce8fad8d2fdb00c4bb824d8471a079f35f0bad64d929d4f59c3f` |
| `sharded_pool_submit_parallel.mem.top.txt` | 2258 | 2338 | `cb0860798692013b4cabbace381f926b1f1dd7817cb41f02439068e98ecc817f` | `21c6bcdd286a01e51f6fba8235d0da0a323b24d3429d5a038bd9bc7f73000062` |
| `space_shared_frame.cpu.top.txt` | 1796 | 1801 | `6ea36ede38a5f477e1f67b81b00bca358e684bdba277e8ab4f665528974bc209` | `2db4a3a0414a15ddabc12d1debf91ef77aea90baaa9139d27eb79471c9bb3a40` |
| `space_shared_frame.mem.top.txt` | 2815 | 2980 | `c947e35aa0a0d00cec06e3fbf9549ac148a2d7540e044eb1e9706a977b02c2fa` | `0560912c21b9f2e1654200d3561c4005fb3db0f9f9291b45c5084b03b94c5fde` |
| `framepool.cpu.top.txt` | 1771 | 1786 | `c9823e50f14ef529f3b8eb94d8e2bc01993ec7dbd03b5c774da21c39f3ab93d2` | `946cb37cbfe0231db911bdc89bc02386011f1aff5933e0f82af3ede8409e056d` |
| `framepool.mem.top.txt` | 920 | 940 | `318104dabb5e52069b5088816e8d127d0681f2cc31d9fa18e820f84d547451f6` | `536bf3369f402455968f98b425e6da6ac32f63d999fc0ec27f1bc21d264d7125` |
| `stop_notify.cpu.top.txt` | 1634 | 1639 | `79c7ceec5d6e5e5cd93ee943fadee9e8bd38076375f95ef2a90e3713396988ca` | `37754e560f838c46d1d6557809c0a306bcb6cf172ada8946a959654a4ac67514` |
| `stop_notify.mem.top.txt` | 2685 | 2845 | `40ff84fcaf85c942d8b1fe7015ae981bc1e40da2d82917fa0011b7b23494c74a` | `beb70c4218815e8439a34b4aa39e08745b364864ce42b510733ec637250dfdb1` |
| `connect_async_wait.cpu.top.txt` | 1869 | 1889 | `5c21d0dc6d07f47f3514d09f2e7f98802b432f19121bf8d0e5d9b17ed9b38490` | `b02f995e5a53001813a6cf6663a3919ac72a48ff1cb0fee8ef862b09eae9ceac` |
| `connect_async_wait.mem.top.txt` | 2279 | 2354 | `09812e3c0966b569bffe43f91c54c6b482e5821e5b3d66302b657cd8334139e2` | `a18b59741a0dfd21a8a8ec6f1db9dac2b44ce9c829e50aeeaa410ec1a4a103b1` |
| `auth_slot_saturation.cpu.top.txt` | 1642 | 1652 | `085e8ce25a6fe00bbb42d82da95ebf474a5c26a01cc0cbb29655ebe8e94b2e70` | `44762a531e4be2e0fcae3eebae2c690363cbfece50a5bc99673a9d2a1a1dcebd` |
| `auth_slot_saturation.mem.top.txt` | 2473 | 2593 | `f186ea1f0e1f2be44fd4adf410554974eb7b6c7b58b7655b43ad7c195934d27a` | `c43d309945932f17231cf3e8647c6fce3da6a309d0e707ba008f66335733184a` |
| `broadcast_batch.cpu.top.txt` | 2364 | 2444 | `08548fa30e8ed5d1beb391e730ee7bc6027fd73bdbbebd689836b6fcb18c5223` | `72d84feea71a54f7637394f55e3afcfcd1130d8ed1c7c316ae000c1a7da17a2c` |
| `broadcast_batch.mem.top.txt` | 3166 | 3391 | `56dcae551a9aad511c962ebb170ac64a48b37ce34058829b39810c9869dc722e` | `c07e46b4172ee65d779532edfd287b25f935b44253fd31c650a9f87fd9fe9866` |

### 1.3 内容一致性抽查

对 10 组当前磁盘 `*.top.txt` 的总耗时/总量与 flat 头部逐项抽查，均与 `MANIFEST.txt` 的“关键 top 摘要”一致（例：`heartbeat_scan_modes` CPU total 1.50s / `sync/atomic.(*Int32).Add` 18.67%、mem 347.60MB / `NewOutboxQueue` 283.73MB；`space_shared_frame` CPU 2.29s / `Add` 15.72%；`callback_control` CPU 1.23s / `runtime.pcvalue` 13.82% 与 `runtime.traceback2` cum 56.10%；`sharded_pool_submit_parallel` CPU 4.30s / `spinLock.Lock` 6.05%；`server_clients` CPU 5.38s / `Add` 43.49%；`framepool` CPU 12.03s / `memclrNoHeapPointers` 23.19%、mem 7.57GB；`stop_notify` CPU samples 6.08s / `futex` 7.07%、mem 3098.44MB / `NewOutboxQueue` 80.92%；`connect_async_wait` CPU 2.15s / `Syscall6` 42.79%；`auth_slot_saturation` CPU 1940ms / `futex` 8.25%、mem 130.54MB / `submitSpaceBroadcast` 27.21%；`broadcast_batch` CPU 16.79s / `Add` 12.57%）。未发现 pprof 本体（20 个二进制）哈希异常或内容与摘要矛盾。

### 1.4 20 个 `.pprof` 本体校验通过记录（实际字节数 + sha256）

| 文件 | 字节 | sha256 | 结果 |
|---|---:|---|---|
| `heartbeat_scan_modes.cpu.pprof` | 8446 | `86c300c7224fa7e72d2c0e08645ab6a7c6a5c79961e97f7130f6cf3e5a6fa5fe` | 一致 |
| `heartbeat_scan_modes.mem.pprof` | 3930 | `f012ac0cd03fe3f9d8527d07a85172b4549ea83b74c2512bea17983e0c2cac56` | 一致 |
| `space_shared_frame.cpu.pprof` | 13285 | `97b9411e9c0a43c89c89d6f18ddd081167d18f5b777d3945ebee64b1ae95b193` | 一致 |
| `space_shared_frame.mem.pprof` | 5970 | `fafa3aa33b7d2e57e3e633fcc9f7637c8e80ff54e7d277a2c00b13947aaeb2bf` | 一致 |
| `callback_control.cpu.pprof` | 9291 | `82a0e3148b9109cedcd415332221537efa1947900205039c6604626457bcd9a9` | 一致 |
| `callback_control.mem.pprof` | 5027 | `1dae12b125602a926d0ee22004e02fa57b586b2d48eb642d2598baed76fa1ebe` | 一致 |
| `sharded_pool_submit_parallel.cpu.pprof` | 14924 | `c8bf11418c223a5d7fa51b41d4552da35c24ab7730719615848624f3e6518375` | 一致 |
| `sharded_pool_submit_parallel.mem.pprof` | 3655 | `d91875c377311b7d2ff3b1c9b9384f014c160374322279558127c7f5678ff28a` | 一致 |
| `server_clients.cpu.pprof` | 7792 | `3f81dacc460cfc8d6abdf2652cb7ba9c5d2ac4e42800dc6b464ad20e7b5ee8ae` | 一致 |
| `server_clients.mem.pprof` | 3398 | `8854d11ff1b26ee652340b955653cf0092d298606d94f5d719670e188caa8179` | 一致 |
| `framepool.cpu.pprof` | 21038 | `d508a1a5993632a6e07fa808ea99590a304e6b98c123a25a3abcf0d160de2c6d` | 一致 |
| `framepool.mem.pprof` | 2891 | `7e7b4a728974c6998f48f2456122bb3f287d32b43299de3412bb43cd6f0638e5` | 一致 |
| `stop_notify.cpu.pprof` | 33057 | `05752bbda6135704b1b7c23ac459650440a2646aa6af303917f2a62858fe67d8` | 一致 |
| `stop_notify.mem.pprof` | 8306 | `78a408b4722a6b18b91cfa9fbfa7e3da04f8d3d0a3a405138806d5dca249321a` | 一致 |
| `connect_async_wait.cpu.pprof` | 12816 | `9f35a0f55a431084410ce20bbec3296af06ccd448e8e0aad0ca0cabb6b802578` | 一致 |
| `connect_async_wait.mem.pprof` | 4475 | `d805841a2552e70f0e0ee2a701692ee08ab467c2b3300d20913a4f5843d7726d` | 一致 |
| `auth_slot_saturation.cpu.pprof` | 17726 | `e00e917635d128639d2e014b5a7ff3eb080cb7200224e21d10c7d765ac85f6d0` | 一致 |
| `auth_slot_saturation.mem.pprof` | 6402 | `9c5ab61de1bacbe8c7bb9780ec34185bf39b1ca1bdc175ab5e48d46e85b2995c` | 一致 |
| `broadcast_batch.cpu.pprof` | 32840 | `cd17ef79df158d5ac551a51b7ddfc456f21beb16bf4974c55277bc4f5800c26a` | 一致 |
| `broadcast_batch.mem.pprof` | 7230 | `01f1b14ccf4df8c9a5ee3d0c048e35fc5b186c3c7a1970fd4632a12de37fb97a` | 一致 |

### 1.5 配套基准汇总 txt 哈希（不在 MANIFEST 40 条内，本次补充记录）

| 文件 | 字节 | sha256 |
|---|---:|---|
| `testdata/bench/framepool-gc-2026-12-27.txt` | 6835 | `0f972679b370e6b376c1791249a4e27b1cf352a31bd02ef3f4dbc547878c7725` |
| `testdata/bench/stop_notify-profile-2026-12-27.txt` | 3628 | `7036e5f6d5ab6c53f43571aeaa52405365ffad5c44e3bd5bf572cf48da003e83` |
| `testdata/bench/connect_async_wait-profile-2026-12-27.txt` | 613 | `1001027872637bc28a6da97050ed785dd9c4ad35b2d1394dc3cb1a18e317134b` |
| `testdata/bench/auth_slot_saturation-profile-2026-12-27.txt` | 4483 | `c27ffbf0c7640f9fc0c57a73453cdef22843a8430f3e5b1dadca05e12cd6f2fe` |
| `testdata/bench/broadcast_batch-2026-12-27.txt` | 3166 | `2db6c721a0332f950b9d6f0b5fe7febdc0e4d2cb1eeac23eda07d6aecfb22382` |

## 2. 10 组 profile 覆盖项逐项评审

> 结论统一口径：以下均“**确认作为本地证据/记录豁免**”（本地短采样，非 CI 固定门禁基线；相关能力保持 opt-in/默认不改变），且为**仓库内自动评审记录，正式独立评审仍待外部**。

| # | 组 / 日期 | 证据文件（MANIFEST 路径前缀 `testdata/bench/profiles/`） | 采样命令口径 | 覆盖项与关键结论 | 校验与评审结论 |
|---|---|---|---|---|---|
| 1 | `heartbeat_scan_modes`（2026-12-24，基线 `a7528e0`+工作区改动） | `heartbeat_scan_modes.{cpu,mem}.pprof`、`*.top.txt`；汇总见 MANIFEST 第一段 | root `GIN_MODE=release GOMAXPROCS=4 go test -run '^$' -bench '^BenchmarkHeartbeatScanModes$' -benchmem -benchtime=300ms -count=1 -cpuprofile ... -memprofile ... .` | 覆盖心跳 legacy/shadow/index 三模式扫描：CPU 1.50s，flat `sync/atomic.(*Int32).Add` 18.67%、`maps.(*Iter).Next` 10.67%、`scanLegacyHeartbeat.func1` 7.33%（cum 35.33%）；mem 347.60MB 主要为基准构造 1000 客户端（`NewOutboxQueue` 283.73MB）与 `heartbeatHealthCheck` 33.50MB（含 setup）。确认扫描/原子热点形态与人工分析一致。 | pprof 2/2 一致；top.txt 2/2 不一致（§1.2 记录豁免）；**确认作为本地证据/记录豁免** |
| 2 | `space_shared_frame`（2026-12-24） | `space_shared_frame.{cpu,mem}.pprof`、`*.top.txt` | root `... -bench '^(BenchmarkSpaceSendAllLogicalEnqueue100\|BenchmarkSpaceSendAllSingleCharge100\|BenchmarkSpaceSendAllSingleCharge1000)$' -benchmem -benchtime=300ms -count=1 ... .` | 覆盖共享帧 logical vs single-charge 入队/排序/计费：CPU 2.29s，flat `atomic.Add` 15.72%、`sort.partition_func` 7.42%、`runtime.scanObject` 6.99%、`enqueueQueuedLocked` 2.18%；mem 554.05MB 含构造（`NewOutboxQueue` 272.21MB）、`enqueueQueuedLocked` 111.01MB、`ScopedSpaceKey` 64MB。确认为共享帧计费/排序分配热点证据（计费口径差异仍归 v2 迁移）。 | pprof 2/2 一致；top.txt 2/2 不一致；**确认作为本地证据/记录豁免** |
| 3 | `callback_control`（2026-12-24） | `callback_control.{cpu,mem}.pprof`、`*.top.txt` | root `... -bench '^BenchmarkCallbackControlInbound$' -benchmem -benchtime=300ms -count=1 ... .` | 覆盖回调边界控制 disabled/enabled 入站热路径：CPU 1.23s，`runtime.pcvalue` 13.82%（cum 34.15%）、`readvarint` 10.57%、`futex` 8.13%、`step` 8.13%，`runtime.traceback2` cum 56.10%，与回调路径 goroutine ID/栈获取开销一致；mem 88.46MB 主要为 JSON 解码、回调执行容器与 `CurrentGoroutineID`。确认开销形态。 | pprof 2/2 一致；cpu.top 一致 / mem.top 不一致；**确认作为本地证据/记录豁免** |
| 4 | `sharded_pool_submit_parallel`（2026-12-24） | `sharded_pool_submit_parallel.{cpu,mem}.pprof`、`*.top.txt` | `./internal/pkg/pool` `GOMAXPROCS=4 go test -run '^$' -bench '^BenchmarkShardedPoolSubmitParallel$' -benchmem -benchtime=300ms -count=1 ...` | 覆盖分片 Pool 并行 Submit（shards=1/2/8/64）：CPU 4.30s，`ants spinLock.Lock` 6.05%、`procyieldAsm` 4.88%、`casgstatus` 4.65%、`taskGuard.run` 3.26%；mem 379.18MB 主要 `SubmitGuarded` 214.01MB、`newAdmitWaiter` 83.01MB、`newTaskGuard` 60MB。确认锁竞争与任务准入分配热点；Pool 分片仍 opt-in、未接入 `Server.Task`。 | pprof 2/2 一致；top.txt 2/2 不一致；**确认作为本地证据/记录豁免** |
| 5 | `server_clients`（2026-12-24） | `server_clients.{cpu,mem}.pprof`、`*.top.txt` | root `... -bench '^BenchmarkServerClients(MixedReadWrite\|Lookup)$' -benchmem -benchtime=300ms -count=1 ... .` | 覆盖 `Server.clients` 查询/混合读写与分片对照：CPU 5.38s，`atomic.Add` 43.49%、`Map.Get` 8.36%（cum 60.04%）、`SnapshotTransform.func1` 4.28%、`concurrentmap.Range` cum 32.16%；mem 37.85MB 主要为 benchmark 准备与 pprof 开销（稳态 MixedReadWrite/Lookup 0 alloc）。确认读锁/原子与快照分配形态。 | pprof 2/2 一致；top.txt 2/2 不一致；**确认作为本地证据/记录豁免** |
| 6 | `framepool`（2026-12-27，基线 `c14d6bf`+工作区改动） | `framepool.{cpu,mem}.pprof`、`*.top.txt`；汇总 [`framepool-gc-2026-12-27.txt`](../../testdata/bench/framepool-gc-2026-12-27.txt) | `./internal/framepool` `GOMAXPROCS=4 go test -run '^$' -bench '^(BenchmarkFramePoolReuseVsFresh\|BenchmarkFramePoolParallelAcquirePut\|BenchmarkFramePoolGCPressure\|BenchmarkFramePoolCapacityPressure)$' -benchmem -benchtime=300ms -count=1 ...` | 覆盖 FramePool GC/内存：CPU 12.03s，`memclrNoHeapPointers` 23.19%（`ClearOnPut` 全容量清零）、`Mutex.Unlock` 9.98%、`Pool.Put` 7.07%、`Pool.Acquire` 5.15%、GC 扫描（`scanblock`+`scanObject` 9.31%）；mem 7.57GB 集中于 fresh 对照分支。基准+GODEBUG=gctrace 显示 reuse 稳态 0B/0 alloc、无自动 GC，fresh 1MB GCPressure ≈306µs vs reuse ≈37µs；`ClearOnPut` 1MB CPU ≈38µs；容量压力丢弃 ≈19–72ns/op。 | pprof 2/2 一致；top.txt 2/2 不一致；**确认作为本地证据/记录豁免** |
| 7 | `stop_notify`（2026-12-27） | `stop_notify.{cpu,mem}.pprof`、`*.top.txt`；汇总 [`stop_notify-profile-2026-12-27.txt`](../../testdata/bench/stop_notify-profile-2026-12-27.txt) | root `GIN_MODE=release GOMAXPROCS=4 go test -run '^$' -bench '^BenchmarkStopNotifyClose$\|^BenchmarkStopNotifyProfile' -benchmem -benchtime=1s -count=1 ... .` | 覆盖阻塞 `OnClosed` / 异步慢回调 / 超时残留：CPU samples 6.08s，`futex` 7.07%、`step` 5.26%、`scanblock` 4.28%、`pcvalue` 4.11%（cum 12.99%），阻塞等待与 goroutine 栈采集为主；mem 3098.44MB 80.92% 来自每 op 构造 Client 的 `NewOutboxQueue`（含基准构造开销），StopNotify 路径分配占比较小。行为对照：同步阻塞 `OnClosed` 时 `Close` 不返回、释放后返回 nil；异步超时返回 `ErrStopCallbacksPending` 且 `StopCallbacksPending=1`/`StopCallbackWaitTimeout` 递增，释放后残留归零；并行小队列允许 `QueueFull` 但无 pending/timeout 残留。 | pprof 2/2 一致；top.txt 2/2 不一致；**确认作为本地证据/记录豁免** |
| 8 | `connect_async_wait`（2026-12-27） | `connect_async_wait.{cpu,mem}.pprof`、`*.top.txt`；汇总 [`connect_async_wait-profile-2026-12-27.txt`](../../testdata/bench/connect_async_wait-profile-2026-12-27.txt) | `./connect` `GOMAXPROCS=4 go test -run '^$' -bench '^BenchmarkClientConnectAsyncSendWait' -benchmem -benchtime=300ms -count=1 ...` | 覆盖 SendQueue Wait/慢消费者/取消/超时：CPU 2.15s，`Syscall6` 42.79%、`lock2`/`futex`/`selectgo` 等等待路径；mem 331.27MB 主要 `enqueueDataWaitLocked` 112.51MB 与 `time.NewTimer`/`newTimer` 113.01/50.51MB。基准：EnqueueWorker 8120ns/776B/5 allocs、SlowConsumer 11714ns/989B/6、Cancel 856.3ns/600B/6、Timeout 1.136ms/488B/5；行为约定 FIFO/超时/取消释放 waiter 名额与字节预算、worker 退出无残留。 | pprof 2/2 一致；top.txt 2/2 不一致；**确认作为本地证据/记录豁免** |
| 9 | `auth_slot_saturation`（2026-12-27） | `auth_slot_saturation.{cpu,mem}.pprof`、`*.top.txt`；汇总 [`auth_slot_saturation-profile-2026-12-27.txt`](../../testdata/bench/auth_slot_saturation-profile-2026-12-27.txt) | root `GIN_MODE=release GOMAXPROCS=4 go test -run '^$' -bench '^BenchmarkSpaceBroadcastAuth(SlotSaturation\|TimeoutConvergence)$' -benchmem -benchtime=300ms -count=1 ... .` | 覆盖异步认证槽饱和/超时收敛：CPU 1940ms samples（85.00%），`futex` 8.25%、`unlock2` 7.22%、`pcvalue` 5.67%、`procyieldAsm` 5.15%、`lock2` 4.64%，`workerLoop` cum 12.89%；mem 130.54MB，`submitSpaceBroadcast` flat 35.51MB / cum 65.02MB（含 harness 构造/任务/错误样本分配）。workers=1/4/8：capreject=1/4/8、enq=2/8/16、fail=1/4/8、queuefull=1；超时 fail-closed 后 `AuthActive/AuthResidual=0`、槽位可复用、goleak 无残留；未发现生产缺陷。 | pprof 2/2 一致；top.txt 2/2 不一致；**确认作为本地证据/记录豁免** |
| 10 | `broadcast_batch`（2026-12-27） | `broadcast_batch.{cpu,mem}.pprof`、`*.top.txt`；汇总 [`broadcast_batch-2026-12-27.txt`](../../testdata/bench/broadcast_batch-2026-12-27.txt) | root `GIN_MODE=release GOMAXPROCS=4 go test -run '^$' -bench '^BenchmarkSpaceBroadcastBatchProfile$' -benchmem -benchtime=300ms -count=3 ... .` | 覆盖广播批处理 batchSize=1/8/16/64：1000 成员约 18.7–25.2ms/op、3.27MB/1330 allocs；5000 成员约 147.9–196.3ms/op、16.4MB/5347 allocs，未观察到批处理对总 fanout 成本的稳定收益；CPU 16.79s，`sync/atomic.(*Int32).Add` 12.57%、`sendPreparedForSpaceAsync` flat 9.47%（cum 50.74%）、`scanObject` 8.76%、`chansend` 5.42%；mem 6499.84MB 主要为构造客户端（`NewOutboxQueue` 61.76%）。结论支持默认保持 `batchSize=1`、P1-2 原尾延迟目标仍需架构级优化。 | pprof 2/2 一致；top.txt 2/2 不一致；**确认作为本地证据/记录豁免** |

## 3. 评审结论与边界

1. **校验结论**：`MANIFEST.txt` 40 条中 21 条完全一致（含全部 20 个 `.pprof` 二进制），19 条 `.top.txt` 派生摘要因 2026-12-28 重新生成而与清单字节数/sha256 不一致；当前磁盘摘要内容与 MANIFEST 关键数值一致。所有 20 个 `.pprof` 本体完整性获确认。
2. **逐项确认**：10 组 profile 覆盖心跳扫描、共享帧计费、回调控制、分片 Pool、`Server.clients` 分片、FramePool GC/内存、阻塞 `OnClosed`/超时残留、SendQueue Wait/慢网络、认证槽饱和、广播批处理；均与对应基准/行为测试及文档结论一致，**确认作为本地证据/记录豁免**。
3. **记录豁免**：19 个 `.top.txt` 清单漂移作为派生摘要元数据问题**记录豁免**（不阻塞本地证据使用；建议后续在允许修改清单的文档窗口刷新 `MANIFEST.txt` 的 `.top.txt` 字节数/sha256，或由执行者复核后更新）。本次未修改 MANIFEST 与 profile 文件。
4. **口径边界**：所有 profile 为本地短采样，非 CI 固定门禁基线；mem profile 含 setup；无生产长期观测、无 `ubuntu-latest` benchstat 正式基线；相关 opt-in 能力均未因此默认开启。
5. **声明**：本文为**仓库内自动评审记录，正式独立评审仍待外部**；不伪造外部 reviewer 签名或正式签核结论。
