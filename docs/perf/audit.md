# PicoActor 性能审计（lane B）：有没有"复杂度错了两个数量级"的路径

> 任务：不改功能的前提下找性能空间。本文件只交付 **测量 + 结论**，`src/` 一个字节都没改（`git diff --stat src` 为空）。
> 基准代码新增在 `tests/PicoActor.EventStore.Jsonl.Tests/Performance/StorePathPerf.cs` 与
> `tests/PicoActor.Tests/Performance/CommandPathPerf.cs`，全部 `[Explicit, Category("Performance")]`
> —— 理由：需要 `InternalsVisibleTo` 才能读到 `DirectoryScans` / `FilesOpened` / `IdOnlyPathFor` 这些
> **无噪声证据**（打开次数、目录扫描次数），并且与本仓既有 `ScanPerf.cs` / `FileNameFormatPerf.cs` 同一套写法。

## 0. 结论先行

| # | 结论 | 决定性数字 |
|---|---|---|
| 1 | **`InMemoryEventStore` / `Mailbox` 没有任何复杂度问题** | append 0.60 µs / 114 B；`Send` 0.36 µs / 111 B；`AskAsync` 5.77 µs 里 3.21 µs 是裸 `TaskCompletionSource` 的固有成本 |
| 2 | **Jsonl append 的稳态确实是 O(1)**（v2026.12.0 的 tail-only 修复**是真的**） | 10 / 1 000 / 100 000 行流上同为 528–588 µs、**B/op 6 304–6 313 逐字节相同**（AOT） |
| 3 | **`FileNameFormat.IdOnly` 的枚举/恢复扫描是唯一一个"两个数量级"：每流 1 次 open + 64 KiB 读 + 67 KB 分配，而同样答案在 `TypePrefix` 是 0 次 open** | 4 600 流：**851.25 ms vs 7.61 ms（112×）**，分配 **68 105 B/流 vs 963 B/流**（AOT）；JIT 同向 124–156× |
| 4 | **`TypePrefix` 每个"新 id"都重扫整个目录并排序**（`ResolveTypeMiss → ScanTypeMap → ScanRoot` 的 `OrderBy`） | 1 200 流目录里 append 一个新 id：**3.46 ms vs IdOnly 0.90 ms（+74%）**，分配 **1 642 043 B vs 6 798 B（242×）**，且随 N 线性 |
| 5 | **恢复/重建是干净的 O(n)**：双 pass 只占 drain 的 4.7%，无 O(n²) | 100 000 事件 drain：AOT 48.46 ms（485 ns/事件），JIT 358–421 ms（3.6–4.2 µs/事件） |
| 6 | **没有"100 倍"可以靠改代码拿回来**；能拿回来的是 #3 的 3–5×、#4 的 ~4× | 见 §5 |

一句话：**本仓已经存在一条比现状快 112 倍的路径（TypePrefix 枚举），问题是 IdOnly 布局选了慢的那条；
真正"复杂度错了"的地方只有两处（#3 的 64 KiB/流的读取粒度、#4 的每新 id 一次全目录排序扫描），
其余全是这台机器的 syscall 常数项，砍不动。**

## 1. 测量纪律，以及这台机器到底能测什么

### 1.1 协议

- **一个数字 = 中位数（min, max）+ 轮数**。每个 `[Test]` 内部：1 次预热 + **5 个计时样本**，每样本
  前做一次完整 `GC.Collect` + `WaitForPendingFinalizers`，样本内 N 次调用合并计时后除以 N。
- **一个进程跑一个测试类，类内 `[NotInParallel]` 串行**。第一版没加的时候 6 个测试并行跑，
  同一操作在**同一个进程内**给出 620 µs / 895 µs / 4 884 µs（差 8 倍）—— 那测的是调度器，不是代码。
  这份文件里所有数字都是串行后的。
- **两臂交替**：`Append_NewIdResolutionPerLayout` 在每个目录尺寸上按 `IdOnly, TypePrefix` 交替跑，
  且先跑小尺寸；没有一臂独占进程冷启动。
- **<10% 不报**（本文件里最小的报出的差值也 ≥74%，见 #4）。

### 1.2 这台机器的现实（决定了我敢说什么）

- **跨进程噪声 ≫ 任何微优化**。同一条 `open/seek/write/flush/close` 控制臂，三轮分别在
  814 µs / 713 µs / 368 µs，`FileStream open+close` 在 797 / 615 / 259 µs。**单次 `File.Exists` 甚至要 37–192 µs**
  （典型开发机 2–5 µs）——这台机器有 I/O 过滤器（杀毒/虚拟盘一类）。
- 所以本报告的**骨架证据是"计数"，不是"微秒"**：一次操作打开几个文件（`FilesOpened`）、
  扫几次目录（`DirectoryScans`）、分配多少字节（`GC.GetTotalAllocatedBytes`）。
  计数在同机同轮次里逐字节复现（`6 304` vs `6 313` vs `6 305`），microsecond 不复现。
- **页缓存状态：全部是热的，而且必须说清楚**。所有流都由本进程在测量前几秒刚写出，
  100 000 行流（3.4 MB）留在 OS 页缓存里。**本报告没有一个数字来自"磁盘冷读"**；
  `first append after a cold start` 的"cold"指的是**store 实例冷**（缓存里没有行数，要扫文件），
  不是页缓存冷。所以所有 `µs` 都应读作"页缓存命中下的 CPU + syscall 成本"。

### 1.3 AOT 与 JIT 分开，并踩到一个坑

- **JIT 轮次**：`dotnet run -p:PublishAot=false`（CoreCLR，分层 JIT）。
- **AOT 轮次**：`dotnet publish -c Release -r win-x64 --self-contained` 后跑 native exe
  （24.8 MB，`PicoActor.EventStore.Jsonl.Tests.exe`）。**两个模式从不出现在同一个数字/比值里**，
  §3 每条都并列给出。
- **坑**：本仓 `Directory.Build.targets` 给所有 `net11.0` 项目设了 `PublishAot=true`，于是
  `runtimeconfig.json` 里 `System.Runtime.CompilerServices.RuntimeFeature.IsDynamicCodeSupported=false`
  —— **这个开关只表示"编进了 AOT 特性开关"，不表示这个进程是 native 的**。
  按它来判断"我在跑 AOT"会得到完全错误的结论；`dotnet run` 跑的是 677 KB 的 IL + apphost，是 JIT。
  判断依据只能是"我跑的是 `publish/` 下的 exe 还是 `bin/` 下的 dll"。
- 两种模式的**方向可以不一样**（本仓 `picohex-perf` §2.3 记的就是这个）：本文里最典型的是
  `JsonSerializer.SerializeToUtf8Bytes` —— **AOT 71.9 ns vs JIT 636.3 / 2 712.1 ns**（两轮，9–38×，AOT 快），
  而 `LoadAsync` 100 000 事件 **AOT 64.24 ms vs JIT 343–450 ms**（5–7×，AOT 快）。
  方向一致但**幅度不能互相换算**，所以 §3 的每个比值都标了模式。

## 2. 候选表（按"实测占总成本比例 × 可回收比例"降序）

| 序 | 位置 | 复杂度判断 | 实测（AOT） | 实测（JIT，两轮） | 在总成本中的占比 | 理论天花板（修好最多省） | 功能风险 |
|---|---|---|---|---|---|---|---|
| **C1** | `src/PicoActor.EventStore.Jsonl/JsonlEventStore.cs:1404`（IdOnly 枚举 → `PeekFirstAsync:698`）→ `JsonlLineScanner.cs:14`（`new byte[64*1024]`） + `src/PicoActor/ActorSystem.cs:1200`（**又 peek 一遍**） | **O(N) 次 open，每次读 64 KiB 却只用 ~40 B**；应用复杂度 O(N) 次"读首行" | 4 600 流：**851.25 ms / 68 105 B/流**（= 313 MB/次枚举）vs TypePrefix **7.61 ms / 963 B/流** | 1 470–1 645 ms vs 9.4–13.2 ms | IdOnly 部署里 `ListAggregateIdsAsync`／`FindAggregateIds`／`ResumeInterruptedSagasAsync` 的 **100%** | **内存 ~70×**（67 KB→0.9 KB）；**时间上限是每流一次 open**（本机 open+close 259–797 µs 已 ≳ 185 µs 的实测 peek，故时间只能省 ~3–5×，且要靠复用句柄，风险大） | 低（只改读取粒度，行规则/ torn-tail 语义不变）；`ActorSystem` 那次重复 peek 是纯删除 |
| **C2** | `JsonlEventStore.cs:1513` `ResolveTypeMiss` → `:2053` `ScanTypeMap` → `:1771` `ScanRoot`（`EnumerateFiles().OrderBy(...)`） | **每新 id O(N log N)**（枚举+全排序）⇒ 建 N 个流 **O(N² log N)** | 1 200 流目录 append 新 id：**3.46 ms vs IdOnly 0.90 ms（+2.56 ms = 74%）**，分配 **1 642 043 B vs 6 798 B（242×）** | 3.93–3.99 ms vs 1.01–1.09 ms | 该次 append 的 **74%** 时间 / **99.6%** 分配 | 新 id 的类型 `events[0].GetType().Name` **本就在手里**，只需一次冲突探测 ⇒ 省 ~74% 时间、~242× 分配；`FileNameFormatPerf` 的 4 600 流播种 **42.2 s → ~10 s** | **中**：`first name wins` / 冲突登记 / 负缓存 miss 语义有测试钉住（B1c/B9），必须原样保留 |
| **C3** | `JsonlEventStore.cs:465` `File.Exists`、`:487` `Directory.CreateDirectory`、`:489` `new FileStream(...)`、`:515/517` write+flush | O(1)，**纯 syscall 常数项** | RAW append 368.08 µs vs store append 486.68 µs ⇒ store 自身 **118.60 µs (24%)**；`Directory.CreateDirectory` 29.61、`File.Exists` 37.03、open+close 259.22 | 713–814 vs 895–931 µs ⇒ 81–217 µs (9–23%) | append 的 **76%（AOT）/ 77–91%（JIT）是 open/seek/write/flush/close 本身** | **~1.2×**（把 `CreateDirectory`+`File.Exists` 从每次 append 拿掉）；句柄池化能到 ~2×，但要动并发语义 | **高**：句柄复用改变跨进程可见性与并发边界 → **不建议动**（这不是复杂度错误，是本机的 I/O 税） |
| **C4** | `JsonlEventStore.cs:662` `LoadAsync` / `:770` `OpenAsync` + `JsonlCursor.cs:57` + `DeserializeLine:2412` | **O(n)，无 O(n²)** | drain 100 000 事件 **48.46 ms = 485 ns/事件、128 B/事件**；`GetVersionAsync` 单 pass 2.26 ms（占 drain **4.7%**） | 358–421 ms = 3.6–4.2 µs/事件、128–307 B/事件 | 重建一个 100 000 事件聚合的 **100%** | 双 pass 已只占 4.7%；每事件残留是 1 次 `List<byte>`+`ToArray`（128–307 B）与 JSON parse。**上限 ~1.5×**，不是数量级 | 低 |
| **C5** | `JsonlEventStore.cs:698` `PeekFirstAsync`（单列，C1 的单元成本） | O(1) 时间、**64 KiB 分配/调用** | 首行 147.89–158.34 µs、**67 422 B/op**（1 行与 100 000 行文件同价） | 215.68 / 835.85 µs（r1）、417.77 / 425.43 µs（r2），均 67 KB/op | C1 的每一份 | 分配 ~70×；时间被 open 支配 | 低 |
| **C6** | `src/PicoActor/ActorSystem.cs:996` `AskAsync`、`Actor.cs:397` `Post` | O(1)，无锁、无 O(n) | — | `Send` **0.36 µs / 111 B**；`AskAsync` **5.77 µs / 532 B**；裸 `TaskCompletionSource` 控制臂 **3.21 µs / 451 B** | `AskAsync` 的 **56% 是裸 TCS + 线程跳转**，邮箱自身 ~0.36 µs/81 B | **0**（两个数量级不在邮箱里） | — |
| — | `InMemoryEventStore.cs:38` / `:54` | O(1) / O(n) 复制 | — | append **0.60 µs / 114 B**（= 一次 `SemaphoreSlim` gate + `AddRange`）；`LoadAsync` 17.63 µs / 80 080 B | 事件存储契约的**地板** | 0 | — |

**读法**：C1 与 C2 是"复杂度错了"（可以改代码拿回来）；C3/C4/C6 是"常数项本来就该这么贵"
（改了不值或改不了）；C5 是 C1 的一个组成单元。

## 3. 候选详情

### C1 — `IdOnly` 枚举/恢复：每流一次 open + 64 KiB 读 + 67 KB 分配

**位置**：`JsonlEventStore.cs:1404`（`ListAggregateIdsAsync` 的 IdOnly 分支）→ 每流 `PeekFirstAsync`
（`:698`）→ `:704` `OpenRead` + `:705` `new JsonlLineScanner(stream)` → `JsonlLineScanner.cs:14`
`private readonly byte[] _buffer = new byte[64 * 1024]`；`JsonlLineScanner.cs:42` `Current = _line.ToArray()`。

**这条路径被谁用**：`ActorSystem.FindAggregateIds`（`:1199`）与 `ActorSystem.ResumeInterruptedSagasAsync`
（`:1216`，**每次 boot 都跑**）都先 `ListAggregateIdsAsync`、再**对每个 id 再 peek 一次**（`:1208`/`:1236`），
所以一次 boot 的代价是 **2 × N 次 open + 2 × 64 KiB × N**。

**复杂度判断**：`O(N)` 次文件打开；每次打开读取 `min(64 KiB, 文件大小)` 字节，而需要的只是第一行的
~40 字节。这不是 O(N²)，但**每单位的常数错了 ~1600×**（64 KiB / 40 B），而分配是每次都新租 64 KiB。

**实测（AOT，native exe，串行，页缓存热）**：

| 目录规模 | `IdOnly` 枚举 | 每流 | 分配/流 | `TypePrefix` 枚举 | 每流 | 分配/流 | 比值 |
|---|---|---|---|---|---|---|---|
| 100 流 | 19.88 ms | 198 788 ns | 68 060 B | 341.73 µs | 3 417 ns | 921 B | **58×** |
| 1 000 流 | 193.19 ms | 193 189 ns | 68 011 B | 1.45 ms | 1 449 ns | 880 B | **133×** |
| 4 600 流 | **851.25 ms** | 185 055 ns | 68 105 B | **7.61 ms** | 1 655 ns | 963 B | **112×** |

`FilesOpened` 计数（同一进程内，**逐次精确复现**）：IdOnly 臂 **73 600 次 = 4 600 流 × 16 次调用**；
TypePrefix 臂 **0 次**。这就是"两个数量级"的硬证据 —— 它不依赖任何微秒。

JIT 同向：4 600 流 **1 470.10 ms / 1 644.99 ms** vs **9.42 ms / 13.22 ms**（两轮，124–156×），
分配 68 051 / 68 054 B/流 vs 963 B/流。**两种模式同向、同量级**。

单列 `PeekFirstAsync`（AOT）：1 行文件 **147.89 µs**、100 000 行文件 **158.34 µs**（**同价**）、两次都是 **67 422 B**
—— 证明它没读全文件，但也证明它把 64 KiB 租下来只为首行。

**在总成本中的占比**：在 IdOnly 部署上，一次 `ResumeInterruptedSagasAsync` 的 100% 就是它
（`GetAsync` 之后的 rebuild 是另一笔账，见 C4）。4 600 个 saga ⇒ **一次 boot 1.7 s 与 626 MB 垃圾**。

**理论天花板**：读首行只需 ~128 B ⇒ 分配从 67 KB/流降到 ~0.2 KB/流（**~70×** 少分配）；
时间上限受"每流一次 open"约束（本机 open+close 实测 259–797 µs，已经 ≥ 实测 peek 的 185 µs），
所以**只靠改缓冲不够，要复用句柄才能到 3–5×**，而复用句柄是 C3 里那条高风险动作。
**诚实结论：这条路径的时间天花板 ~3–5×，分配天花板 ~70×。**

**功能风险**：低。改的是"读多少字节来取第一行"，行规则（`\n` 终止、空白行、torn tail）不变；
`ScanEquivalenceTests` 就是这类改动的护栏。`ActorSystem` 的第二次 peek 是纯删除（枚举已经 peek 过）。

### C2 — `TypePrefix` 每个新 id 重扫整个目录（并全排序）

**位置**：`JsonlEventStore.cs:464` `AppendingPathFor` → `:1471` → `:1513` `ResolveTypeMiss`
（**`lock (_lazyScanGate)` 内**）→ `:1533` `ScanTypeMap` → `:1771` `ScanRoot`
（`root.EnumerateFiles().OrderBy(static f => f.Name, StringComparer.Ordinal)`）。

**复杂度判断**：`ScanRoot` 物化全部目录项 + **O(N log N) 排序** + 每项 `JsonlNames.Classify`（逐名字符串处理）；
`ScanTypeMap` 再对每项 `LearnPrefix`。**每个"目录里没有的新 id"付一次** ⇒ 建 N 个流总共 **O(N² log N)**。
不是"每次 append 都扫"（稳态 append 一次也不扫，见 C3），是**每个新 id 扫一次**。

**实测（AOT，同进程、两臂交替、页缓存热）**：

| 目录规模 | IdOnly 新 id append | TypePrefix 新 id append | 差值 | 分配 IdOnly | 分配 TypePrefix | 分配比值 |
|---|---|---|---|---|---|---|
| 100 流 | 1.23 ms | 2.26 ms | +1.03 ms | 6 775 B | 719 664 B | **106×** |
| 400 流 | 0.98 ms | 2.48 ms | +1.50 ms | 6 948 B | 1 030 875 B | **148×** |
| 1 200 流 | 0.90 ms | **3.46 ms** | **+2.56 ms = 74%** | 6 798 B | **1 642 043 B** | **242×** |

JIT 两轮同向且**分配逐字节相同**（719 658 / 1 030 811 / 1 642 045 B）：
1.59/2.33、4.22/0.99、3.93/1.01 ms（第一轮）、10.39/3.29、2.49/1.30、3.99/1.09 ms（第二轮）。
JIT 第二轮 100 流 TypePrefix 那一格 10.39 ms 是 outlier（max 26.46 ms），但**分配不撒谎**。

**另一个进程的同窗口观察（既有 `FileNameFormatPerf`，不是我新写的）**：
4 600 流目录 `first append x2000 — fresh TypePrefix directory` = **10 072.2 ms**（≈ **5.0 ms/次**，
目录从 0 长到 2 000），而 `seed: 4600 streams × 3 events` = **IdOnly 9 992 ms / TypePrefix 42 159 ms（4.2×）**
—— 正是 `O(N² log N)` 的形状（IdOnly 的 2.17 ms/append 里没有目录扫描）。

**在总成本中的占比**：1 200 流目录里，**74% 的时间与 99.6% 的分配**在一次新 id append 上。
它随 N 线性增长，所以在 4 600 流的真实部署里这个比例只会更高（上面 5.0 ms vs 稳态 ~0.5 ms）。

**理论天花板**：新 id 的**类型 `events[0].GetType().Name` 在调用点就已经在手**
（`JsonlEventStore.cs:453`），目录扫描不是为"知道名字"而是为"查这个 id 有没有别的前缀在抢"。
一次 O(1) 的冲突探测（或一次 `Directory.EnumerateFiles(root, "*-<id>.jsonl")`）就够
⇒ 省 ~74% 时间、**242× 分配**；4 600 流播种 42.2 s → IdOnly 那个 10 s 的量级。
**这是本报告里第二处真正的复杂度错位。**

**功能风险**：**中**。可以动的是"怎么查冲突"，不能动的是语义：`first name wins`、重复前缀登记
（`RecordConflictingPrefix`）、读路径的负缓存（`_missingTypes`）与 append **不信**负缓存这两条
（`ResolveTypeMiss(trustRememberedMiss: false)`）都各有测试钉着（B1c/B9 在注释里点名）。
另外 `lock (_lazyScanGate)` **横跨整个目录扫描（本机 3.5–5 ms）**：N 个并发的新 id append 会串行在
这把全局锁上 —— 这是"锁内做 I/O"，也是 C2 的放大器。

### C3 — 稳态 append：O(1) 是真的，贵的是 syscall，不是 store

**位置**：`JsonlEventStore.cs:465`（`File.Exists`）、`:487`（`Directory.CreateDirectory(_root)`，**每次 append**）、
`:489`（`new FileStream(..., OpenOrCreate, ReadWrite)`）、`:498`（`stream.Length`）、`:515/517`（write+flush）、
`:527`（`entry.Seed`）。

**复杂度判断**：`O(1)`。**这里没有 bug** —— 但"append 一次 660 µs"这个数字需要拆开看，
否则会误以为 store 里有巨大的浪费。

**实测（AOT）**：稳态 1 事件 append 在 **10 / 1 000 / 100 000 行**流上分别
**579.27 / 587.77 / 528.35 µs**，`B/op` **6 313 / 6 305 / 6 304**（逐字节相同）。
⇒ **没有随文件增长的任何工作**，v2026.12.0 的 tail-only 修复**是真的**（我不是采信 release notes，
是把三种尺寸各跑了一遍；JIT 两轮同为 729/622/660 与 1 540/1 110/1 260 µs，`B/op` 同样恒定 6 259–6 273）。

拆解（AOT，同一文件、同一进程）：

| 臂 | 耗时 | 占一次 append |
|---|---|---|
| `Directory.CreateDirectory`（已存在） | 29.61 µs | 6% |
| `File.Exists`（真实文件） | 37.03 µs | 8% |
| `FileStream open+close`（ReadWrite） | 259.22 µs | 53% |
| **RAW append**（open/seek/write/flush/close，40 B） | 368.08 µs | **76%** |
| **`AppendAsync`（1 事件，同一文件）** | 486.68 µs | 100% |
| ⇒ store 自身（gate + 版本校验 + encode + 计数器） | **118.60 µs** | **24%** |
| `AppendAsync` + `FlushToDisk=true` | 1 240.86 µs | **2.5×** ⇒ 默认路径**没有** fsync ✔ |

JIT 同一张表：`CreateDirectory` 92.71–130.41、`File.Exists` 106.38–191.83、open+close 615.07–797.19、
RAW 713.32–814.13、store append 930.57–895.20 ⇒ store 自身 81.06–217.25 µs（9–23%）。

**占比**：**76%（AOT）/ 77–91%（JIT）的一次 append 是这台机器的 syscall，不是 PicoActor 的代码。**
`FlushToDisk=true` 的 2.5× 也顺带回答了任务书里的"每次 append 是否 fsync" —— **默认不 fsync**
（`JsonlEventStoreOptions.FlushToDisk` 默认 `false`，实测差值就是 fsync 的价钱）。

**理论天花板**：把每次 append 的 `CreateDirectory` + `File.Exists` 去掉、句柄复用，
最多到 **~1.2×（去掉那两步）** 或 **~2×（句柄池化）**。**这不是数量级。**
**功能风险**：高（句柄复用改变跨进程语义）⇒ 建议**不动**。

### C4 — 恢复/重建：O(n)，双 pass 只占 4.7%

**位置**：`JsonlEventStore.cs:662` `LoadAsync`、`:770` `OpenAsync`（`:790` `ScanStream` 一次 pass）
+ `JsonlCursor.cs:57` `MoveNextAsync` + `JsonlLineScanner.cs:36`（每行 `List<byte>` 再 `ToArray()`）
+ `:2412` `DeserializeLine`（每行 `Encoding.UTF8.GetString` 取 `$type`）。

**复杂度判断**：`O(n)`，**没有 O(n²)**：`OpenAsync` 的扫描（找 `End` 与 offset）+ 之后顺序读，两遍都是线性的；
`DrainAsync` 只是 `List.Add`。

**实测**：

| 臂 | AOT | JIT 轮 1 | JIT 轮 2 |
|---|---|---|---|
| `GetVersionAsync`（纯计数 pass，100 000 行） | 2.26 ms（21 ns/行） | 6.73 ms | 5.19 ms |
| `OpenAsync + drain`（100 000 事件） | **48.46 ms**（485 ns/事件） | 358.11 ms（3.58 µs/事件） | 420.76 ms（4.21 µs/事件） |
| `OpenAsync + drain`（1 000 事件） | 0.61 ms | 3.27 ms | 4.12 ms |
| `LoadAsync`（100 000 事件，全量返回） | 64.24 ms（0.64 µs/事件） | 342.77 ms | 450.43 ms |
| `LoadSnapshotAsync`（无快照） | 17.28–18.68 µs | 25.37–63.72 µs | 30.55–42.03 µs |

**占比**：**双 pass 的计数遍只占一次 drain 的 4.7%**（2.26 / 48.46）⇒ "tail rebuild 要扫两遍"不是问题。
每事件残留 = 一次 `List<byte>` + 一次 `ToArray` + 一次 JSON parse（按 `GC.GetTotalAllocatedBytes` 读作
128–307 B/事件；**JIT 轮 1 在同一臂上读出 1 155 B/事件，与另两轮不一致，故分配一栏不给结论**，
只作方向参考 —— 物化 100 000 元素时进程级分配计数器不稳定）。
`LoadAsync` 比 `drain` 贵 33%（AOT）是它把整个流物化成一个 `List` 再返回。

**理论天花板**：每事件 485 ns（AOT）已经是"一次 source-generated JSON parse + 2 次小分配"的量级；
把这些合并掉乐观 ~1.5×。**不是数量级。** AOT 比 JIT 快 7.4×（0.485 vs 3.58 µs/事件），
这本身就是"JIT 层还有 7×"的证据 —— 但那不是本仓代码能选的（生产就是 AOT）。

### C5 — `PeekFirstAsync`：64 KiB 分配，只为一行

见 C1。单列数字（AOT）：1 行文件 **147.89 µs**、100 000 行文件 **158.34 µs**，两次都是 **67 422 B** ——
**时间 O(1) ✔**（没有读全文件），**分配是常数的 64 KiB**（`JsonlLineScanner._buffer`），
`Current` 再叠一层 `List<byte>`→`ToArray`。功能风险低。

### C6 — 邮箱：没有锁、没有 O(n)，一半成本在 `TaskCompletionSource`

**位置**：`ActorSystem.cs:982` `Send` / `:996` `AskAsync`、`Actor.cs:397` `Post`、`Actor.cs:381`
`_mailbox.Reader.ReadAllAsync`。

| 臂（JIT，单进程，5 样本） | 中位数（min, max） | 分配 |
|---|---|---|
| `Send`（fire-and-forget） | **0.36 µs**（0.34, 4.31） | **111 B** |
| `AskAsync<int>` 往返 | **5.77 µs**（5.05, 13.80） | **532 B** |
| **裸 `TaskCompletionSource` 往返（控制臂：`Task.Run` + await，无 actor 无邮箱）** | **3.21 µs**（3.07, 4.03） | 451 B |
| `InMemoryEventStore.AppendAsync`（1 事件） | 0.60 µs（0.59, 0.80） | 114 B |
| `InMemoryEventStore.LoadAsync` | 17.63 µs（16.97, 22.86） | 80 080 B（= 10 000 事件 `ToList` 复制） |

**占比**：`AskAsync` 的 **3.21 / 5.77 = 56%** 是一次裸 TCS + 线程跳转的固有成本；
邮箱自身（`Envelope` 分配 + `Channel.TryWrite` + loop 派发 + `Volatile.Write`×2）≈ **0.36 µs / 81 B**。
`Send` 的 111 B = 一个 `Envelope` + 一个 `ProbeIncrement`。**Channel 是无界的、`TryWrite` 无锁、
`ReadAllAsync` 不分配每消息状态机** —— 这条路径没有可回收的两个数量级，也没有同步点。
（附注：`Actor.Touch()` 在 `TrackIdleActivity == 0` 时直接 return，所以 `DateTime.UtcNow` 不在热路径上 ✔）

## 4. 检查过但没有问题的路径

任务书要求这一节：否则无法判断覆盖范围。逐条列出"我读了代码、并（多数）测了"但不构成候选的地方。

| 路径 | 位置 | 判断 | 证据 |
|---|---|---|---|
| **append 不扫全文件**（v2026.12.0 的 tail-only 修复） | `JsonlEventStore.cs:496–506`（`entry.Seeded` 才扫，否则只读 `stream.Length`） | **O(1)，属实** | 10 / 1 000 / 100 000 行稳态 append 同为 528–588 µs、B/op 6 304–6 313；冷实例首 append 才 O(n)：100 000 行 **2.85 ms（AOT）/ 4.50–7.31 ms（JIT）**，≈23–70 ns/行 |
| **append 不 fsync** | `JsonlEventStoreOptions.FlushToDisk`（默认 `false`）、`:517` | 默认不落盘 | `FlushToDisk=true` 1 240.86 vs 486.68 µs（**2.5×**，AOT） |
| **快照保存 O(1)** | `:1235` `SaveSnapshotAsync` → `:1301` `CaptureCalibration` → `:1131` `CoveredPrefixWitness` | **O(1)**：固定 64 + 4 096 B 的两次 positional read，然后原子写 | 代码为定长窗口，非全前缀校验和（注释与代码一致） |
| **快照加载 O(快照)** | `:941` `LoadSnapshotAsync`（`:952` `File.ReadAllBytes`） | 同步 I/O（在 `ValueTask` 签名里），但**每 N 个事件一次**，不在 append/命令热路径 | `LoadSnapshotAsync` 无快照时 17.28–63.72 µs（一次 `File.Exists`） |
| **offset 快路径校验 O(1)** | `:890` `IsLineStart`（seek + 1 byte）、`:941` 的 calibration 校验 | **O(1)**，index 校验不读全文件 | — |
| **`ScanStream`/`JsonlLines.Scan` 本身** | `JsonlLines.cs:80` | 已经是向量化版本；本机既有基准 `ScanPerf` 实测 byte loop 2.00 ms → vectorized **0.48 ms（4.17×）** / 50 000 行 | 本次重跑确认（同窗口） |
| **`JsonlLockTable` 不持锁做 I/O** | `JsonlLocks.cs:60–110` | `lock (_table)` 内只有算术与字典操作，**从不跨 gate wait** ✔ | 代码审读 |
| **`LearnPrefix` / `ForgetMissingType` 在 append 热路径** | `:1887`、`:1573` | `ConcurrentDictionary.TryAdd`/`TryRemove`，**无全局锁** | 代码审读 + `NegativeCacheInvalidations` 计数器 |
| **无 `foreach` 里再 `foreach`** | 全 `src/` grep | 没有嵌套遍历；`OtherLayoutPathsFor`（`:2001`）是**一次**目录遍历但只在"目录里已见过另一种布局"时触发（`ForeignFormatFiles` 单调门） | `grep -n "foreach" src/` 逐条读 |
| **无每命令 `ToList()`/`ToArray()` 在 append 热路径** | `EventSourcedActor.cs:425`（`_events.ToList()`） | 每 flush **一次**（复制这一批），O(batch)，且只在装了 publisher 时 | 代码审读 |
| **无热路径正则 / 每事件重建字典** | `EventTypeBindings`（`:328`）| 绑定表在构造时 `Frozen`，每行只做一次 `FrozenDictionary` 查找 + 一次 `Encoding.UTF8.GetString`（tag 字符串，~40 B） | `DeserializeLine:2412` 审读 |
| **无 `string.Format` 在热路径** | 全 `src/` grep | 命中全部在日志/异常构造里，不在 append/枚举/恢复循环内 | grep |
| **无阻塞式同步等待** | 全 `src/` grep：`.Result` / `Thread.Sleep` / `.Wait()` **零命中**；唯一一处 `GetAwaiter().GetResult()` 在 `Actor.cs:101`，位于 `task.IsCompleted` 已成立的分支（同步重抛创建命令的异常，**不阻塞**） | grep + `Actor.cs:90–110` 审读 |
| **`InMemoryEventStore` 无 O(n²)、无全局锁** | `InMemoryEventStore.cs:38,54,191,199` | `ConcurrentDictionary` + 每 actor 一个 `SemaphoreSlim`；`ListAggregateIdsAsync` 是 O(N) 次 gate 等待，`GetOrAdd` 的 lambda 无捕获（静态缓存委托） | append 0.60 µs / 114 B；load 17.63 µs / 80 080 B |
| **`ActorSystem` 重建路径无 O(n²)** | `ActorSystem.cs:432` `RebuildFromReaderAsync`、`:615` `FullReplayAsync`、`:647` `DrainAsync` | 每路径一次 drain + 一次 `ReplayEvents`，线性 | 代码审读 |
| **`StopAllAsync` 的 `_registry.Keys.ToList()`** | `ActorSystem.cs:1141` | 每轮一次快照，最多 10 轮，**只在关闭时** | 代码审读，非热路径 |
| **`PicoMediator.Publish`** | 另一仓库 | **按更正作废**：那 5.3 µs 是我方测量顺序造成的 JIT 预热假象，不在本审计范围内 | — |

**没测到、但从代码审读判断不算候选的**（明确标注，避免被当成本报告的结论）：
- `ActorSystem.SweepIdleActorsAsync`（`:1316`）的空闲回收 tick 成本 —— **未测**：需要真实 actor 池 + 时钟推进，
  与本任务的核心路径（存储/恢复/邮箱）不重叠。
- 冻结的 `EventTypeBindings` 在多绑定（>10 tag）下的查找常数 —— **未测**：`FrozenDictionary` 是 O(1)，
  需要构造多 tag 语料才有意义，优先级低于 C1/C2。
- 快照**命中**时的重建（offset 快路径 vs scan 路径）端到端对比 —— **未测**：需要构造带 calibration 的
  快照并能读回，本报告只测了两条路径各自的组成件（`OpenAtOffsetAsync` 的校验是 O(1)，drain 是 C4）。

## 5. 对"100 倍"的判断

**问：本仓有没有任何路径存在 100 倍空间？**

**答：有，但它不是"某段代码慢"，而是"同一条需求存在两条路径，一条贵 112 倍，而 IdOnly 布局选的是贵的那条"。**

**最有说服力的那个数字**（AOT，同一目录、同一语料、同一个必须给出的答案"4 600 个
`SSnapshotAdded` 开头的事件流的 id 列表"）：

```
IdOnly     ListAggregateIdsAsync:  851.25 ms   73 600 opens   68 105 B/流  (313 MB)
TypePrefix ListAggregateIdsAsync:    7.61 ms        0 opens      963 B/流  ( 4.4 MB)
                                   ─────────            ──────   ────────
                                   112×                  ∞        71×
```

两个臂都来自真实的 store（不是我手搓的形状）、都在一个窗口内、都串行、页缓存热；
`FilesOpened` 的 73 600 与 0 是计数器给的精确值，不是微秒。
JIT 同向 124–156×（1 470 / 1 645 ms vs 9.42 / 13.22 ms）。

而**能通过改代码回收的比例**没有 100×：

| 路径 | 实测占该路径总成本 | 可回收（乐观） | 回收后剩余的下限 |
|---|---:|---:|---|
| C1 IdOnly 枚举/恢复 | 100%（相对 TypePrefix） | **时间 3–5×**（受"每流一次 open"约束：本机 open 259–797 µs ≳ 实测 peek 185 µs）；**分配 ~70×** | 每流一次 open + 首行 parse |
| C2 新 id 解析 | **74%**（1 200 流）/ 更高（4 600 流） | **~4×** | 一次 O(1) 冲突探测 |
| C3 append syscall | 76%（AOT）/ 77–91%（JIT） | 1.2–2× | OS 的 open/close/flush |
| C4 恢复每事件 | 双 pass 4.7%；每事件 485 ns（AOT） | ~1.5× | 一次 JSON parse |
| C6 邮箱 | `AskAsync` 的 56% 是裸 TCS | 0 | `TaskCompletionSource` |

**所以：**
1. **"不改变功能、性能提升 100 倍"作为全仓目标不成立** —— 唯一有 100× 之差的地方，是 C1 里
   **布局选择**带来的差，而不是"同一份工作被做了 100 倍次"。把 IdOnly 的 peek 改快，天花板是 3–5×，
   因为剩下的是每流一次文件打开（本机 259–797 µs）。
2. **可回收的量级（按"占总成本 × 可回收比例"排序）**：
   - **C2：一次新 id append 的 74% 时间 + 242× 分配**（真实部署里播种/首次接触每个聚合都走它）
   - **C1：一次 boot 扫描的 3–5× 时间 + 313 MB→4.4 MB 的分配**
   - C3/C4/C6：加起来不到 2×，且都有功能风险或根本不是本仓能选的
3. **唯一我建议动手的是 C2**（收益最大、风险中等、有测试护栏），**其次是 C1 的
   `ActorSystem` 重复 peek**（纯删除，无风险，省一半）。

### 特别说明：本报告没有主张任何"少了分配所以更快"

按 `picohex-perf` §2.3：C1/C2 的分配数字（313 MB/次、242×）是**已被实测的时间差**的旁证，
不是独立结论。C3 那条 `AppendAsync` 只比 RAW 多 118.60 µs、`B/op` 只有 6.3 KB —— 它**没有**被报成"可以优化"。

## 6. 附录：轮次登记与原始输出

### 6.1 轮次登记（一个数字一行，绝不合并）

| 轮 | 模式 | 进程 | 结果 |
|---|---|---|---|
| JIT-1 | CoreCLR 分层 JIT（`dotnet run -p:PublishAot=false`） | `/tmp/perf-serial1.log` | 6/6 通过，3m19s |
| JIT-2 | 同上，独立进程 | `/tmp/perf-serial2.log` | 6/6 通过，3m01s |
| AOT-1 | NativeAOT（`publish -r win-x64 --self-contained`，24.8 MB exe） | `/tmp/perf-aot1.log` | 6/6 通过，1m30s |
| （作废） | JIT 并行污染轮 | `/tmp/perf-run1.log` | 6 个测试**并行**跑，同操作 620 µs ↔ 4 884 µs；**不出现在本报告任何结论里** |
| JIT-3 | 同上，独立进程，**只跑了 `Serialization_PerEventCost`** | 本文件 §6.3 末 | 5/6 未跑：只用于给"跨进程噪声"再补一个点 |
| （未完成） | JIT-4（全套） | — | 后台启动失败（日志未落盘），**没有第三轮全套**；JIT 一栏除标注外一律 n=2 |

**AOT 只有一轮**（n=1）。它的 min/max 明显紧于 JIT（见附录 6.2，例如 append 538–591 µs），
但按纪律它仍是**一个样本**：C1/C2 的方向性结论之所以敢下，是因为**两臂在同一轮内**且
`FilesOpened` / `Bytes` 这两个计数在三种轮次里逐字节复现，不是因为 AOT 的微秒。

### 6.2 AOT-1（native exe，串行，页缓存热）

```
append 1 event → stream of 10 lines (warm cache): 579.27 µs (min 551.07, max 631.20), 6,313 B/op
  first append after a cold start, same 10-line stream: 699.83 µs (min 629.57, max 766.53), 19,269 B/op
  GetVersionAsync over that stream (count pass, no parse): 195.25 µs, 821 B/op
  LoadAsync over that stream: 691.80 µs (69.18 µs/event)
append 1 event → stream of 1,000 lines (warm cache): 587.77 µs (min 538.01, max 590.91), 6,305 B/op
  first append after a cold start, same 1,000-line stream: 636.87 µs (min 621.07, max 734.10), 19,152 B/op
  GetVersionAsync over that stream (count pass, no parse): 179.53 µs, 821 B/op
  LoadAsync over that stream: 1.02 ms (1.02 µs/event)
append 1 event → stream of 100,000 lines (warm cache): 528.35 µs (min 509.84, max 538.23), 6,304 B/op
  first append after a cold start, same 100,000-line stream: 2.85 ms (min 2.77, max 2.92), 19,258 B/op
  GetVersionAsync over that stream (count pass, no parse): 2.26 ms, 826 B/op
  LoadAsync over that stream: 64.24 ms (0.64 µs/event)
IdOnly     root of   100 streams → append a new id: 1.23 ms (min 992.80 µs, max 1.34 ms), 6,775 B/op
TypePrefix root of   100 streams → append a new id: 2.26 ms (min 1.50 ms, max 2.53 ms), 719,664 B/op
IdOnly     root of   400 streams → append a new id: 984.53 µs (min 962.76 µs, max 997.61 µs), 6,948 B/op
TypePrefix root of   400 streams → append a new id: 2.48 ms (min 1.88 ms, max 3.17 ms), 1,030,875 B/op
IdOnly     root of 1,200 streams → append a new id: 901.79 µs (min 893.25 µs, max 996.40 µs), 6,798 B/op
TypePrefix root of 1,200 streams → append a new id: 3.46 ms (min 3.27 ms, max 4.14 ms), 1,642,043 B/op
IdOnly     ListAggregateIdsAsync:  19.88 ms (198,787.7 ns/stream, 68,060 B/stream,  1,600 open(s) over 6 samples)
TypePrefix ListAggregateIdsAsync: 341.73 µs (  3,417.3 ns/stream,    921 B/stream,      0 open(s))
PeekFirstAsync x100:               18.90 ms (188,977.0 ns/stream, 67,235 B/stream)
IdOnly     ListAggregateIdsAsync: 193.19 ms (193,188.5 ns/stream, 68,011 B/stream, 16,000 open(s))
TypePrefix ListAggregateIdsAsync:   1.45 ms (  1,448.9 ns/stream,    880 B/stream,      0 open(s))
PeekFirstAsync x1,000:            182.09 ms (182,091.7 ns/stream, 67,218 B/stream)
IdOnly     ListAggregateIdsAsync: 851.25 ms (185,055.4 ns/stream, 68,105 B/stream, 73,600 open(s))
TypePrefix ListAggregateIdsAsync:   7.61 ms (  1,655.0 ns/stream,    963 B/stream,      0 open(s))
PeekFirstAsync x4,600:            905.04 ms (196,747.7 ns/stream, 67,223 B/stream)
GetVersionAsync (count 1,000 lines):  154.99 µs (154.99 ns/line)
OpenAsync + drain  (1,000 events):    610.80 µs (610.80 ns/event, 188 B/event)
PeekFirstAsync      (first line of 1,000): 147.89 µs (67,422 B/op)
LoadSnapshotAsync    (no snapshot exists):  18.68 µs
GetVersionAsync (count 100,000 lines):  2.14 ms (21.38 ns/line)
OpenAsync + drain  (100,000 events):   48.46 ms (484.59 ns/event, 128 B/event)
PeekFirstAsync      (first line of 100,000): 158.34 µs (67,422 B/op)
LoadSnapshotAsync    (no snapshot exists):  17.28 µs
JsonSerializer.SerializeToUtf8Bytes (1 event):  71.9 ns/op, 40 B/op
AppendAsync batch of 1:        533.1 µs/append (6,316 B/op)
AppendAsync batch of 1 000:    780.5 µs/append (321,670 B/op)
  ⇒ per-event encode+write:      0.25 µs/event (316 B/event)
Directory.CreateDirectory (exists):         29.61 µs
File.Exists (a real stream):                37.03 µs
FileStream open+close (ReadWrite):         259.22 µs
RAW append (open/seek/write/flush/close):   368.08 µs
AppendAsync (1 event, same file):           486.68 µs (6,306 B/op)
  ⇒ store overhead over the raw floor:      118.60 µs
AppendAsync with FlushToDisk=true:        1,240.86 µs (⇒ 默认路径 2.5× 便宜，即默认不 fsync)
```

### 6.3 JIT-1 / JIT-2（同一份代码，两个独立进程，页缓存热）

```
                                                JIT-1                    JIT-2
append 1 event, 10-line stream              729.52 µs / 6,266 B     1.54 ms / 6,273 B
append 1 event, 1,000-line stream           622.11 µs / 6,259 B     1.11 ms / 6,259 B
append 1 event, 100,000-line stream         659.64 µs / 6,259 B     1.26 ms / 6,259 B
first append, cold instance, 100,000 lines  4.50 ms / 18,066 B      7.31 ms / 18,018 B
GetVersionAsync, 100,000 lines              6.73 ms                 5.19 ms
LoadAsync, 100,000 events                   342.77 ms (3.43 µs/ev)  450.43 ms (4.50 µs/ev)
IdOnly     append new id,   100-stream root 1.59 ms / 6,730 B       3.29 ms / 6,730 B
TypePrefix append new id,   100-stream root 2.33 ms / 719,648 B     10.39 ms / 719,658 B
IdOnly     append new id,   400-stream root 988.58 µs / 6,903 B     1.30 ms / 6,903 B
TypePrefix append new id,   400-stream root 4.22 ms / 1,030,811 B   2.49 ms / 1,030,811 B
IdOnly     append new id, 1,200-stream root 1.01 ms / 6,753 B       1.09 ms / 6,753 B
TypePrefix append new id, 1,200-stream root 3.93 ms / 1,642,043 B   3.99 ms / 1,642,045 B
IdOnly     ListAggregateIdsAsync,   100 st. 54.00 ms                34.85 ms
TypePrefix ListAggregateIdsAsync,   100 st. 346.33 µs               483.37 µs
IdOnly     ListAggregateIdsAsync, 1,000 st. 174.03 ms               402.45 ms
TypePrefix ListAggregateIdsAsync, 1,000 st. 1.73 ms                 3.18 ms
IdOnly     ListAggregateIdsAsync, 4,600 st. 1,470.10 ms             1,644.99 ms
TypePrefix ListAggregateIdsAsync, 4,600 st. 9.42 ms                 13.22 ms
PeekFirstAsync x4,600                       1,342.60 ms             1,984.78 ms
OpenAsync + drain, 1,000 events             3.27 ms                 4.12 ms
OpenAsync + drain, 100,000 events           358.11 ms (3.58 µs/ev)  420.76 ms (4.21 µs/ev)
JsonSerializer.SerializeToUtf8Bytes          2,712.1 ns / 40 B       636.3 ns / 40 B
AppendAsync batch 1 / 1,000                 4,884.8 / 4,175.1 µs    1,259.1 / 2,917.5 µs
  ⇒ per-event encode（batch1000-batch1)     −0.71 µs (不可测)        1.66 µs / 316 B
Directory.CreateDirectory                    130.41 µs               92.71 µs
File.Exists (real stream)                    191.83 µs               106.38 µs
FileStream open+close                        797.19 µs               615.07 µs
RAW append                                   814.13 µs               713.32 µs
AppendAsync (1 event)                        895.20 µs / 6,262 B     930.57 µs / 6,261 B
  ⇒ store overhead                           81.06 µs                217.25 µs
AppendAsync + FlushToDisk=true               1,634.38 µs             1,690.01 µs
```

> **`⇒ per-event encode` 在 JIT-1 上是负数**（batch of 1 000 比 batch of 1 慢不了，4 175 vs 4 885 µs）：
> 在这个噪声水平下，JIT 侧**测不出** 999 个事件的编码差，本报告因此不据此下任何结论；
> AOT 那一行（533.1 → 780.5 µs，0.25 µs/事件）与两轮的 `316 B/event` 分配一致，是可用的方向性数字。

> JIT-1 与 JIT-2 之间**同一条臂差到 2.1×**（`append 10-line stream` 729.52 µs → 1.54 ms）。
> 这正是 §1.2 说的：跨进程比值不可用，**只有同轮内的两臂比较可用**。
> 而 `B/op`（6,266 vs 6,273；1,642,043 vs 1,642,045）几乎逐字节相同 —— 这就是本报告把结论压在分配与计数器上的原因。

**邮箱（`CommandPathPerf`，JIT，一个进程，5 样本）**

```
runtime: dynamic code compiled=False, supported=False, cpus=16    ← 见 §1.3：这是 AOT 特性开关，不是 native 进程
Send (fire and forget):                       0.36 µs (0.34, 4.31),  111 B/op
AskAsync<int> round trip:                     5.77 µs (5.05, 13.80), 532 B/op
raw TaskCompletionSource round trip (control): 3.21 µs (3.07, 4.03), 451 B/op
InMemoryEventStore.AppendAsync (1 event):     0.60 µs (0.59, 0.80),  114 B/op
InMemoryEventStore.LoadAsync:                17.63 µs (16.97, 22.86), 80,080 B/op
```

**JIT-3（只跑了序列化那一项，独立进程）** —— 这一行不是结论，是噪声尺度的证据：

```
JsonSerializer.SerializeToUtf8Bytes (1 event): 336.6 ns/op, 40 B/op     (JIT-1: 2,712.1 ns, JIT-2: 636.3 ns)
AppendAsync batch of 1:      617.6 µs/append  (6,286 B/op)             (JIT-1: 4,884.8 µs, JIT-2: 1,259.1 µs)
AppendAsync batch of 1 000: 2,654.8 µs/append (321,619 B/op)
  ⇒ per-event encode+write:  2.04 µs/event (316 B/event)
```

同一个 `AppendAsync batch of 1` 在三个 JIT 进程里是 **617.6 / 1,259.1 / 4,884.8 µs（7.9×）**，
而 `B/op` 是 **6,286 / 6,273 / 6,285**。**这就是为什么本报告的所有结论都压在计数与两臂比值上。**

### 6.4 另一个进程的同窗口观察（既有基准，非本次新增）

`tests/PicoActor.EventStore.Jsonl.Tests/Performance/FileNameFormatPerf.cs` 原样运行（同一 worktree、同一天）：

```
seed: 4,600 streams x 3 events — IdOnly 9,992 ms, TypePrefix 42,159 ms   (4.2×)
ListAggregateIdsAsync — IdOnly (<id>.jsonl):            median 1,128.8 ms
ListAggregateIdsAsync — TypePrefix (<type>-<id>.jsonl): median     7.1 ms
first append x2,000 — fresh TypePrefix directory:       median 10,072.2 ms   (≈5.0 ms/次)
```

这三行与本报告 C2 是同一件事的另一个尺度（4 600 流）：**播种 4.2× 差距 = 每个新 id 的目录扫描**，
**首 append 5.0 ms vs 稳态 append 0.5–0.6 ms**。

### 6.5 复现

```powershell
# JIT（CoreCLR）
dotnet build tests/PicoActor.EventStore.Jsonl.Tests/PicoActor.EventStore.Jsonl.Tests.csproj -c Release
dotnet run --project tests/PicoActor.EventStore.Jsonl.Tests/PicoActor.EventStore.Jsonl.Tests.csproj -c Release --no-build -p:PublishAot=false -- --treenode-filter "/*/*/StorePathPerf/*" --output Detailed

# AOT（native）—— 同一份测试代码、同一套断言
dotnet publish tests/PicoActor.EventStore.Jsonl.Tests/PicoActor.EventStore.Jsonl.Tests.csproj -c Release -r win-x64 --self-contained
tests/PicoActor.EventStore.Jsonl.Tests/bin/Release/net11.0/win-x64/publish/PicoActor.EventStore.Jsonl.Tests.exe --treenode-filter "/*/*/StorePathPerf/*" --output Detailed

# 邮箱 + 内存存储
dotnet run --project tests/PicoActor.Tests/PicoActor.Tests.csproj -c Release --no-build -p:PublishAot=false -- --treenode-filter "/*/*/CommandPathPerf/*" --output Detailed
```

> 跑之前确认机器是空的（本机跨进程噪声 ≫ 微优化收益）；`[NotInParallel]` 只能挡住同进程内的并行，
> 挡不住另一个终端里的新一轮测试。
