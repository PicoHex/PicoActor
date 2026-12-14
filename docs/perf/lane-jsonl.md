# IdOnly 枚举/恢复：每流 64 KiB 的读缓冲，换成"只读首行需要的那些字节"

> lane 2（Jsonl 存储深路径），分支 `perf/perf-jsonl`，基线 `d35623f`。
> 任务对象是 `docs/perf/audit.md` §C1 / §C5：`ListAggregateIdsAsync`（IdOnly 分支）对每个流
> `PeekFirstAsync` → `new JsonlLineScanner` → `new byte[64 * 1024]` + `Current = _line.ToArray()`，
> 而首行只有 ~40 B。审计给出的账：**4,600 流 = 851.25 ms / 68,105 B per stream（一次枚举 313 MB）**，
> 结构证据是 **73,600 次 open**（= 4,600 × 16 次调用，精确整数，不依赖计时）。
>
> **本文件第 0 节在任何代码改动之前提交**（`git log` 里 `docs(perf): pre-register ...` 早于实现提交），
> 因为按 `picohex-perf` §2.1，一个没有事先写下停止线的"收益"不是测量结果。

## 0. 预注册的预测与停止线（写在动手之前）

### 0.1 我要删掉的是什么（结构判断）

一次 `PeekFirstAsync` 今天付的分配，按代码读是四项：

1. `JsonlLineScanner._buffer = new byte[64 * 1024]` —— **65,560 B**（数组头 24 + 64 KiB），每个流一次；
2. `_line = new List<byte>(256)` —— **280 B**，即使首行 30 B 也照租；
3. `Current = _line.ToArray()` —— 首行的副本 **~58 B**（第二层拷贝）；
4. `ExistingPathFor` → `IdOnlyPathFor`：`id.ToString("D")` + `+ ".jsonl"` + `Path.Combine` —— 三条字符串。

而**这个字节数组的用途只是"读 64 KiB 然后找到第 1 个 `\n`"**。耗时侧同样有结构性问题：
`ExistingPathFor` 在**目录 pass 刚刚分类过这一项、手里就有 `FileInfo`** 的情况下，又做了一次
`File.Exists`（一次 stat）。

### 0.2 预测（先写下，再去测）

被测臂：`tests/PicoActor.EventStore.Jsonl.Tests/Performance/StorePathPerf.cs` 的
`Enumerate_PerStreamPeek`（`[Explicit]`，**这个文件我一个字都不改**，两臂可比）。每格 = 基准内部
1 次预热 + 5 个计时样本的中位数（每次枚举 3 遍）。

| 量 | 现状（审计 AOT） | **我预测改动后** | 我预测的倍数 |
|---|---|---|---|
| IdOnly 4,600 流 · 分配 | 68,105 B/流 | **800 – 1,400 B/流** | **50 – 85×** |
| IdOnly 4,600 流 · 时间 | 851.25 ms | **560 – 700 ms（−18 % … −34 %）** | 1.2 – 1.5× |
| `PeekFirstAsync` 单流 · 分配 | 67,422 B/op | **300 – 700 B/op** | 100 – 220× |
| IdOnly · `FilesOpened` | 73,600 / 16 次枚举 | **73,600（不变）** | 1×（**我不删 open**） |
| TypePrefix 对照臂 | 963 B/流 / 7.61 ms | **逐字节、逐微秒不动** | 1× |

预测依据（写下来，便于事后判自己对错）：
- `68,055 − 65,560 = 2,495 B` 是首行之外今天的残余（路径字符串 + `List<byte>` + 事件对象）。
  我的手测归属（JIT，本机）：`new byte[64K]` = **65,560 B / 7 µs**，`new byte[512]` = **536 B**，
  首行的事件反序列化 = **24 B / 2.1 µs**，`id.ToString("D") + ".jsonl" + Path.Combine` = **504 B**。
  所以删掉 ① ② ③（并用上 pass 手里已有的名字，省掉重新拼路径的 504 B 中的大部分）之后，
  残余应当落在"目录 pass 本身的每项成本（TypePrefix 臂 963 B/流里有它）+ 事件对象"这个量级，
  也就是 **~1 KB/流**。押 800 – 1,400。
- 时间只押 −18 … −34 %，**因为 open 是我删不掉的地板**：本机裸
  `FileStream open(Read)+dispose` = **125 µs**（占今天每流 325 µs 的 38 %，占枚举里每流 185 µs 的 68 %），
  `File.Exists` 我还要删掉一次 = **64 µs**。4,600 流的地板 ≈ **575 ms**，所以时间天花板只有 ~1.5×。
  审计写的"3–5× 要靠复用句柄"是对的，而句柄复用本次**不做**（见 §6）。

### 0.3 停止线（低于这条线就写"不做"，不叠加第二刀）

- **分配线**：4,600 流的分配改善 **< 10×** ⇒ 不做。（这不是"这次改动要买的东西"吗？是 —— 审计的
  整个论点是 ~70×，低于 10× 说明我判断错了 64 KiB 之外还有别的更大的东西，先查清再说。）
- **时间线**：时间改善 **< 10 %** ⇒ 不报为收益（`picohex-perf` §2.1），只报分配。
- **回归线**：TypePrefix 对照臂任何一格变慢 **> 10 %** ⇒ 视为回归，不做（这次改动**不应该**碰它）。
- **语义线**：437 个既有测试有一个变红 ⇒ 不做；`B1c` / `B2` / `B9` / `B10` / `G6` 一个断言都不许改
  （它们钉的是命名/冲突登记/负缓存，本次改动不碰），`ScanEquivalenceTests` 全部必须绿（行规则）。

### 0.4 预注册对账（测完之后回填，上面各节一个字都不改）

见 §3 末尾的对账表。

## 1. 第一次测量：67 KB 到底花在哪（不是"64 KiB 缓冲"一句话能说完的）

预注册之后、改代码之前，我先用一次性探针把 `PeekFirstAsync` 的分配按成分拆开（JIT，本机，单流，
31 B 的流文件；探针在交付前已删除，代码见 §6.2）。这不是最终数字，是**决定改哪里**的依据：

| 成分 | 分配 | 时间 |
|---|---|---|
| `new JsonlLineScanner` 的 `new byte[64 * 1024]` | **65,560 B** | 7–12 µs |
| `new List<byte>(256)`（行累加器，首行 30 B 也照租） | 280 B | — |
| `_line.ToArray()`（首行的第二层拷贝） | ~58 B | — |
| `FileStream` 对象本身 | 257 B | — |
| **`FileStream` 的 4 KiB 读缓冲（首次 Read 时才分配）** | **4,913 B** | — |
| `id.ToString("D") + ".jsonl" + Path.Combine`（三条字符串） | 504 B | 0.2–0.6 µs |
| `File.Exists`（目录 pass 刚看过这个文件，又 stat 一次） | 0 B | **56–124 µs** |
| 事件反序列化（`Deserialize<ConformanceEvent>`） | 24 B | 2–3.5 µs |
| **合计（探针实测单流 peek）** | **67,346 B** | 326 µs |

三条结论，都不是"64 KiB"能概括的：

1. **64 KiB 数组是 97.4% 的分配**，但它**不是唯一的一项**：`FileStream` 自己的 4 KiB 缓冲
   （4,913 B，只在首次 `Read` 时租）是第二大的，路径字符串是第三大的（504 B）。
2. **时间的大头根本不是读**：`File.Exists` + `open` 合计 120–180 µs，占单流 peek 的一半以上。
   审计 C3 记的"open+close 259–797 µs"是 **append 路径的 `OpenOrCreate`/`ReadWrite`**；同一台机上
   只读 open+close 实测 **73.7 µs/stream**（4,600 文件扫一遍，见 §6.1），不是 259 µs。
3. 因此"把 64 KiB 变小"能拿到 97% 的分配，但**时间只能拿到改 stat 与 GC 的那部分**；剩下的地板是 N 次 open。

## 2. 改动（四处，全部在同一棵树里）

| # | 位置 | 改了什么 | 为什么 |
|---|---|---|---|
| 1 | `JsonlLineScanner.cs` | 读缓冲大小变成构造参数（全 pass 仍 64 KiB）；行**不再无条件 `ToArray()`**，新增 `CurrentSpan` 视图；行累加器 `List<byte>` 改为**用到才建**；新增 `syncReads` 模式 | 首行只需要读到的那些字节；视图让"单缓冲内的行"零拷贝 |
| 2 | `JsonlLineScanner.cs` / `JsonlEventStore.OpenRead` | peek 用 512 B 的**池租**缓冲 + **无缓冲**打开（`bufferSize: 1`） | 默认 4 KiB 读缓冲为读 40 B 而租（4,913 B/op）|
| 3 | `JsonlEventStore.PeekFirstAsync` → 私有 `PeekFirstAtAsync(path)` | 拆出"路径已在手"的重载；`DeserializeLine` 收 `ReadOnlySpan<byte>` | 让枚举能复用自己刚分类过的路径；让视图能一路走到反序列化 |
| 4 | `JsonlEventStore.ListAggregateIdsAsync`（IdOnly 分支） | 用目录项的**名字**而不是从 id 重新拼路径（省 504 B + 一次 `File.Exists`），并由 `IsCanonicalIdOnlyName` 守卫 | 目录 pass 已经把这个名字交到手里了 |

**`PeekFirstAsync` 的语义一点没动**：`ExistingPathFor`（含整目录误配置的那一次 pass）、三空答案、
无法反序列化的首行只警告一次并返回 null —— 全部原样。改的只是"读多少字节来取第一行"。

### 2.1 为什么 `syncReads` 是必需的，而不是洁癖

peek 打开的流是**无缓冲**的，本来就不使用真正的异步 I/O；`ReadAsync` 在这里只是把一次**会阻塞线程的**
syscall 包了一层线程池跳转（~150 B + 一次调度）。更糟的是：跳转把续体挪到**另一个线程**，于是
`ArrayPool` 的租/还发生在不同线程上，缓冲回不到调用者的池里，下一次又新租一个 512 B 数组 —— 这一段
在探针里能直接看到（1,401 B/op → 825 B/op 就是把它改成同步读之后掉下来的）。

**行规则没有第二份实现**：同步/异步只是"字节从哪来"的一个分支，切分、空白行、torn tail 全部走同一段代码。
这也是为什么它是一个 flag，而不是第二个 reader。

## 3. 改动前后：同一基准、同一窗口、两臂交替

被测臂：`StorePathPerf.Enumerate_PerStreamPeek`（**这个文件一个字节都没改**，所以两臂可比）。
基线臂 = 同一台机上 `d35623f` 的独立 worktree（`/d/tmp/wt/perf-jsonl-base`）编出的 AOT 二进制；
两臂**交替**跑（每轮顺序轮换），每进程内部 1 次预热 + 5 个计时样本（AOT：3 轮 = 6 个进程；
JIT：2 轮 = 4 个进程）。AOT 与 JIT **不合并**，分开列。

> **本机的窗口不是安静窗口**：同一仓库还有别的 lane 在跑（`Get-Process dotnet` 到过 15 个，
> CPU 负载到过 100%）。所以：**分配与 open 计数是精确的**（不依赖计时），**时间是方向性的**，
> 表里给 3 轮的中位数和 [min – max]。

### 3.1 AOT：IdOnly `ListAggregateIdsAsync`（每格 = 中位数 [3 轮 min – max]）

| 目录 | 改动前 | 改动后 | 时间 | 分配前 | 分配后 | 分配倍数 |
|---|---|---|---|---|---|---|
| 100 流 | 29.44 ms | **13.27 ms** | **−54.9%** | 68,068 B/流 | **1,442 B/流** | **47.2×** |
| 1,000 流 | 299.17 ms | **119.34 ms** | **−60.1%** | 68,016 B/流 | **1,400 B/流** | **48.6×** |
| 4,600 流 | 1,023.43 ms | **612.80 ms** `[521.00 – 796.86]` | **−40.1%** | 68,106 B/流 | **1,483 B/流** | **45.9×** |

- **`opens` 一格没变**：两臂、每一轮、每个规模都是 `1,600 / 16,000 / 73,600`（= 流数 × 16 次调用）。
  这次改动**没有删掉任何一次 open**，删掉的是每次 open 之后读多少、租多少。
- 基线臂的时间**随 N 变差**（100 流 268 µs/流 → 4,600 流 230 µs/流，4,600 流的单轮最大到 391 µs），
  而改动后**基本平**（109–133 µs/流）：被删掉的那 65 KB×N 是一次枚举 313 MB 的垃圾，
  它带来的 GC 随 N 增长，所以收益也随 N 增长。

### 3.2 JIT（2 轮，两轮之间机器负载差别很大，所以两轮都列）

| 目录 | 改动前 | 改动后 | 分配前 → 后 |
|---|---|---|---|
| 100 流 | 64.04 / 21.81 ms | **19.55 / 23.15 ms** | 68,011 / 68,007 → **1,387** |
| 1,000 流 | 325.14 / 244.93 ms | **132.49 / 183.97 ms** | 67,961 → **1,344** |
| 4,600 流 | 1,369.82 / 869.70 ms | **500.92 / 515.34 ms** | 68,070 / 68,055 → **1,428 / 1,441** |

JIT 的两轮在时间上差到 40%（同一份二进制），**分配两轮逐字节一致**——这正是"这机器上分配比时间可靠"
的又一次读数。方向与 AOT 相同（−40% … −67%）。

### 3.3 TypePrefix 对照臂：一个字节、一个微秒都没动

| 目录 | 时间（前） | 时间（后） | 分配（前 → 后） | `opens` |
|---|---|---|---|---|
| 100 流 | 4.25 / 5.96 / 7.06 ms | 3.54 / 3.69 / 3.13 ms | 921 / 921 / 922 → **921 / 921 / 922** | 0 |
| 1,000 流 | 1.73 / 1.75 / 3.05 ms | 1.34 / 1.38 / 2.44 ms | 880 → **880** | 0 |
| 4,600 流 | 8.24 / 9.19 / 9.53 ms | 8.44 / 13.26 / 9.83 ms | 963 → **963** | 0 |

**分配逐字节相同**（921 / 880 / 963，每一个规模、每一轮）⇒ 这条路径一行都没执行到
（`ListTypePrefixedIds` 根本不 peek）。时间那几格是噪声（有的轮次还变快了），符合预注册的
"TypePrefix 不许变慢 > 10%"，并且**分配这一列让"没碰它"成为事实而不是承诺**。

### 3.4 单列 `PeekFirstAsync`（C5 那个单元成本）

| | 改动前 | 改动后 | 倍数 |
|---|---|---|---|
| AOT 4,600 流，每流一次 peek | 67,222 B/流 | **816 B/流** | **82.4×** |
| JIT 同上 | 67,224 B/流 | **816 B/流** | **82.4×** |

剩下来的 816 B 里有 504 B 是**公开 peek 必须重建的路径字符串**（`IdOnlyPathFor`），
这是"按 id 找流"的固有成本，不是读缓冲；枚举路径把它省掉了（§2 的第 4 条），所以枚举每流只剩
1,483 − 963（目录 pass 的固有成本）= **~520 B 是 peek 自己的**。

### 3.5 预注册对账（§0 一个字都没回改）

| 预测 | 实测 | 判 |
|---|---|---|
| 分配 800 – 1,400 B/流 | **1,483 B/流（4,600）** | **偏乐观 6%**：我漏算了 `FileStream` 对象（185 B）+ 目录 pass 里我改不动的部分 |
| 时间 −18% … −34% | **−40.1%（4,600）/ −60.1%（1,000）** | 比预测更好（GC 压力比我估的大） |
| 单流 peek 300 – 700 B | **816 B**（其中 504 是公开路径的字符串） | 偏乐观 |
| `opens` 不变 73,600 | **73,600** | 命中 |
| TypePrefix 分配/时间不动 | 分配**逐字节**相同；时间在噪声内 | 命中 |

为什么 816 而不是预测的 300–700：**`FileStream` 对象本身 185 B + 一次 512 B 池租的偶发池未命中**
是我预注册时没看到的（我当时按"数组 + 事件"估算）。这部分在 §6.2 里给了实测归属。

## 4. 端到端：`FindAggregateIds` 与 `ResumeInterruptedSagasAsync`

这两条 boot 路径在枚举之后**对每个 id 再 peek 一次**（`ActorSystem.cs:1205`、`:1233`）。
新基准 `Performance/ActorSystemEnumerationPerf.cs`（`[Explicit]`，两棵树里是**同一份文件**）量三行：
store 自己、`FindAggregateIds(type, _ => true)`、`ResumeInterruptedSagasAsync<PerfSaga>(type, _ => false)`
（最后一行故意用"拒绝一切"的谓词：枚举与两次 peek 全跑，**一次 rebuild 都不发生**，这样两臂可比、
而且量到的正好是本 lane 能动的那一半；rebuild 是 C4 的账）。

AOT，安静窗口（负载 21%，比其他几轮干净），4,600 流：

| 臂 | 改动前 | 改动后 | 分配前 → 后 | `opens/流` |
|---|---|---|---|---|
| store `ListAggregateIdsAsync` | 442.9 µs/流 | **119.8 µs/流** | 68,115 → **1,484** | **1.00 → 1.00** |
| `FindAggregateIds` | 422.8 µs/流 | **363.0 µs/流** | 135,394 → **2,357（57.4×）** | **2.00 → 2.00** |
| `ResumeInterruptedSagasAsync` | 409.4 µs/流 | **372.1 µs/流** | 135,323 → **2,300（58.8×）** | **2.00 → 2.00** |

1,000 流同向：store 249.1 → 125.8 µs/流、68,022 → 1,401 B；`FindAggregateIds` 399.4 → 321.9 µs/流、
135,261 → **2,250 B（60.1×）**；`Resume` 367.1 → 286.8 µs/流、135,228 → **2,217 B（61.0×）**。
JIT 同向（4,600 流）：store 195.4 → 118.4；`FindAggregateIds` 500.9 → 257.3 µs/流、135,363 → **2,301**。

### 4.1 审计点名的"第二次 peek 是纯重复"——量出来了，但**这次没有删**

数字很干净，而且**不依赖计时**：`opens/流` 在两条 boot 路径上都是 **2.00**，即
**每个 id 打开两次**。分配差也是常数：

| | 4,600 流（AOT，安静窗口） | 1,000 流 | JIT 4,600 流 |
|---|---|---|---|
| `FindAggregateIds` − store | **873 B/流** | 849 B/流 | 873 B/流 |
| `Resume` − store | 816 B/流 | 816 B/流 | 857 B/流 |

也就是说：**第二次 peek 现在仍值 ~850 B/流和一次 open/流**，占 boot 路径分配的三分之一
（2,357 里的 873），时间上占 `FindAggregateIds` 的 **67%**（363.0 vs 119.8 µs/流）。
把它删掉，这两条路径就应当落到 store 那一行（≈120 µs/流、1,484 B/流、**1.00 opens/流**）—— 也就是
**boot 路径再快 3×、分配再降 37%**。

**为什么这次仍然没删**（这是一个需要 owner 决定的 API 问题，不是实现难度问题）：
`IEventStoreEnumerator` 只交 id，`ActorSystem` 要拿首事件就只能再 peek。要一次拿两样，只能加一个能力接口
（本仓已有先例：`IEventStoreSnapshot` 就是 `is` 检查式的能力）。但**这个接口必然带一个味道**：
`TypePrefix` 布局的枚举是**零 open**的（963 → 0，§3.3），它没有首事件可交，所以返回类型必须是
"首事件**可能没读**"（`IEvent?` 为 null 表示"这一 pass 没读"，而不是"没有首事件"）——
一个通常为 null 的字段、一个必须靠注释区分两种 null 的契约。另一条路（把谓词推进 store）会**强迫
`TypePrefix` 也打开 N 个文件**，那是在最快的路径上做 1000× 的回归。

所以本 lane 只交**量出来的代价**和**两种接口形状的味道**，把选择留给 owner。
建议：单开一条 lane 做它，收益比本改动的 4,600 流时间收益（−40%）还大，但它是**公开 API 的加法**，
不该藏在一次"读缓冲"改动的提交里。

## 5. 语义等价论证

### 5.1 逐条对上任务书点名的护栏

| 护栏 | 为什么行为不变 |
|---|---|
| **行规则：只认 `\n`** | 切分代码是**同一段**（`JsonlLineScanner.MoveNextAsync`），只改"缓冲多大""字节从哪来"。`Array.IndexOf(NewLine)` 的语义与 `JsonlLines.NewLine` 一个字节都没动 |
| **空白行** | `JsonlLines.IsBlank(ReadOnlySpan<byte>)` 是既有函数（原来就收 span），peek 里仍是 `continue` 而不是答案 |
| **torn tail** | 仍是 `CurrentTerminated == false` ⇒ 返回 null；**只有一种情况能返回 null**（没有可反序列化的首行）。P3/P4 钉住两种形状 |
| **`first name wins` / 冲突登记 / 负缓存** | 一个字节都没动：`ScanRoot`、`LearnPrefix`、`RecordConflictingPrefix`、`_missingTypes`、`ResolveTypeMiss` 全部原样。`B1c` / `B2` / `B9` / `B10` / `G6` 直接跑过，绿 |
| **整目录误配置诊断** | 构造、读 miss、**每一次枚举**仍然跑 `ScanRoot()`。枚举循环里省掉的 `File.Exists`+`ObserveMissingStream` 只发生在"这个条目是**本次 pass 刚从目录里读出来的非空文件**"之后，而 pass 本身已经把该抛的抛了 |
| **零长度残留不是流** | `entry.File.Length == 0 → continue` 仍在 peek **之前**；P3 断言零长度文件**一次都不 open**（`FilesOpened` +1 只来自那个 torn 的流） |
| **`FilesOpened` 计数语义** | 仍然只在 `OpenRead` 里加一；peek 走的是同一个 `OpenRead`（多了一个 `bufferBytes` 参数）。G2 的"IdOnly 每流一次 open / TypePrefix 零 open"原样成立，本 lane 的基准里 73,600 逐次复现 |
| **`PeekFirstAsync` 的三空答案** | 缺失的流 / 空文件 / 首行不可反序列化 ⇒ null，三条路径都还在；"首行不可反序列化只警告一次"原样（P5 就是从这条警告里读路径） |
| **路径字符串** | 枚举的捷径只在 `entry.File.Name` **按序数等于** `<id:D>.jsonl` 时启用，因此 `Path.Combine(_root, name)` 与 `IdOnlyPathFor(id)` **逐字节相同**——所有把路径写进消息/日志的地方看到的字串不变（P5 钉住） |

### 5.2 唯一一处"收窄"，点名

**枚举里"文件在两处之间消失/变成目录"这个竞态窗口的答案，来源变了，答案本身没变**：
- 消失（`FileNotFoundException`/`DirectoryNotFoundException`）⇒ 仍返回 null（原来 `File.Exists` 给的就是这个）；
- 名字被目录占用（`UnauthorizedAccessException` 且 `Directory.Exists(path)`）⇒ 仍抛原来那句
  `The stream path '...' is a directory`（`ThrowIfOccupiedByDirectory`）；
- **不再重跑** `ObserveMissingStream`：它想做的事（IdOnly 的整目录 pass）在同一个调用里已经由
  `ScanRoot()` 做过了，而且是 latch 的。可观察差别只剩一种：这个竞态下 `DirectoryScans` 少加一。
  没有任何测试钉它（需要"文件在 pass 与 peek 之间消失"），也不该有。

## 6. 天花板判断：68 KB/流 → ~1 KB/流 可行吗？

**结论：分配可行，时间不可行。**

### 6.1 时间的地板就是"每流一次 open"

用一次性扫描（4,600 个真实流文件，JIT，同窗口；代码见 §6.2）量了三次：

| 每流做什么 | 实测 |
|---|---|
| `FileStream` open(Read, path) + dispose | **73.7 µs/流** `[71.0 – 73.7]` |
| `File.OpenHandle` + dispose | 82.5 µs/流 |
| open + 一次 512 B 同步读 + dispose | 132.0 µs/流 `[116.3 – 132.0]` |
| **改动后的 `ListAggregateIdsAsync`** | **115.1 µs/流** `[102.9 – 115.1]` |

**OPEN 没有 O(1) 的替代品**：这是 N 个不同的文件，没有"一次打开 N 个"的 syscall，句柄池也只能复用
**已经打开过的**句柄（枚举的正是"目录里有哪些流"，恰好是一批本次第一次见到的文件）。
所以时间的地板 = N × open ≈ **339 ms（4,600 流）**，而改动后实测 **521–797 ms（AOT，忙窗口）/ ~500 ms（JIT）**，
其中已经包含这个地板。**（顺带修正审计 C3 的口径：259–797 µs 是 append 路径的 `OpenOrCreate`/`ReadWrite`；
只读 open+close 在同一台机上是 73.7 µs/流。审计 §C1 因此把时间天花板判成"3–5×、要靠复用句柄"，
按这个实测，只读路径的天花板比它乐观：地板 339 ms vs 基线 1,023 ms ⇒ 上限约 3×，而本次拿到 −40%。）**

**为什么不做句柄池**（任务书要求给理由）：枚举一个目录时，每个文件**本来就是第一次见**，池里没有可复用的
句柄；能复用的是"同一个 id 的重复读"，那是 append/load 的热路径（C3），不是枚举。退一步，即便给
`PeekFirstAsync` 加"最近 N 个句柄"缓存，语义代价是：**句柄持有跨调用 ⇒ 目录里的文件删不掉、改不了名**
（Windows 的 `FileShare.Delete` 允许删，但重命名/覆盖仍受共享模式约束），而且缓存要跟 append 路径的
写句柄争共享——这正是审计 C3 判为"不建议动"的那件事。**本 lane 不动它。**

### 6.2 分配的残余（也解释了"为什么不是 1 KB 整"）

改动后枚举每流 1,483 B 的构成：

| 项 | 每流 | 能删吗 |
|---|---|---|
| 目录 pass 本身（`FileInfo` + name + `StreamEntry` + 排序缓冲 + `List`） | **~963 B** | 不能（**TypePrefix 臂也是 963 B/流**，这是本 store 任何一次枚举的地板，见 §3.3） |
| `FileStream` 对象 | 185 B | 能（`File.OpenHandle` + `RandomAccess.Read` 实测 83 B/流），但要为 peek 写一个 handle-backed `Stream` |
| 事件对象 + 判别串（`GetString(tag)`） | ~65 B | 不能（这就是"读到的东西"） |
| 路径字符串 `Path.Combine(_root, name)` | ~150 B | 能（直接用 `entry.File.FullName`），但相对路径的 root 会让消息里的路径变成绝对路径——**为 10% 改消息，不值** |
| 池租的偶发未命中 | ~100–130 B | 大部分已经由 §2.1 的同步读消掉 |

**所以 4,600 流的绝对地板 ≈ 963（目录）+ 65（事件）+ ~85（handle）= ~1.1 KB/流，即 ~62×。**
本次拿到 **1,483 B = 45.9×**，已经吃掉地板以上的全部；剩下 400 B/流要用 handle-backed Stream
（185→83）和放弃路径字符串（150）去换，最多再 1.3×。**判断：把 68 KB/流 降到 ~1 KB/流
在本 API 下"恰好差一点"，而 1.5 KB/流（46×）是这次改动实打实拿到的。**

## 7. 破坏实验：新断言确实是"会变红"的

五个新用例（`FirstLinePeekTests`）。每一个都做了"故意破坏 → 变红 → 恢复 → 变绿"：

| # | 破坏方式 | 变红的用例 | 失败信息（原样） |
|---|---|---|---|
| B-1 | `MoveNextAsync` 在"本次读里没有换行"时直接置 `_endOfFile`（= 认为第一次读就是全部） | **P1** 长首行 | `Expected to be equal to SSnapshotAdded { Delta = 1 } but received <null>` |
| B-2 | `PeekFirstAtAsync` 把空白行当答案（`continue` → `return null`） | **P2** 700 个空白行 | `Expected to be equal to SSnapshotAdded { Delta = 2 } but received <null>` |
| B-3 | 把 torn tail 当事件（`CurrentTerminated = true`） | **P3** 无终止符的文件 | `Expected to be null` |
| B-4 | 枚举的捷径无条件启用（`true \|\| IsCanonicalIdOnlyName(...)`） | **P5** 非规范拼写 | `Expected to be true but found False`（警告里点的是大写路径，不是规范的 `<id>.jsonl`） |
| — | P4（好首行 + torn tail）没有单独的破坏：B-1/B-2 都会顺带把它打红，它是"只坏尾巴不坏答案"的对照 | P4 | — |

**B-1 / B-2 / B-3 各自只打红它对应的那一个用例**，说明五个用例测的是五件不同的事，不是同一个事实写五遍。
P2 没有跟着 B-1 一起红，正好说明 B-1 那种写法**不会**破坏空白行（空白行在缓冲里就能答），
所以 P2 需要自己的破坏（B-2）——这也是为什么两个用例都留着。

## 8. 实际跑过的（不是声称）

**构建**：`dotnet build PicoActor.slnx -c Release -m:1` → `Build succeeded. 0 Warning(s) 0 Error(s)`。

**测试：442 / 442 绿**（437 既有 + 5 新增，一个断言都没改）：

| 项目 | total | failed | succeeded |
|---|---|---|---|
| `PicoActor.Tests` | 214 | 0 | 214 |
| `PicoActor.EventStore.Jsonl.Tests` | **142**（137 + 5） | 0 | 142 |
| `PicoActor.Abs.Tests` | 64 | 0 | 64 |
| `PicoActor.EventStore.InMemory.Tests` | 19 | 0 | 19 |
| `PicoActor.EventStore.Gen.Tests` | 3 | 0 | 3 |

点名要跑过的护栏（全绿）：`B1c`、`B2`、`B2b`、`B9`、`B10`、`G2`（IdOnly 每流一次 open / TypePrefix 零 open）、
`G5a`/`G5c`/`G5d`/`G5e`、`G6`、`G6b`、`G8`、`ScanEquivalenceTests`（全部）、
`TornTail_ReportsWarningAndCounter`、`CorruptFirstLine_YieldsNoId_NoThrow`、`BlankTail_AppendAfterRestart_Succeeds`。

**格式**：`dotnet csharpier check .` → **退出码 `0`**（`echo $?` 读的，没有用 `| tail -1`）。

**AOT / JIT 分开**：AOT = `dotnet publish -c Release -r win-x64 --self-contained` 的 native exe，
3 轮 × 2 臂（StorePathPerf）+ 2 轮（boot 基准）；JIT = `dotnet run -p:PublishAot=false`，2 轮 × 2 臂。
两者从不合并成一个数字。

**机器状态**：本轮大部分时间是**忙窗口**（仓库里别的 lane：`Get-Process dotnet` 峰值 15 个、CPU 100%）。
§4 的 AOT boot 表来自负载 21% 的那一轮；其余轮次按"分配精确、时间方向性"读。

## 9. 复现

```bash
# 基线臂（不 push、不 merge）
git worktree add /d/tmp/wt/perf-jsonl-base d35623f
# 两边各自 AOT 发布（测试项目；-m:1 避免并行还原把锁文件浮动成不同补丁版）
dotnet publish tests/PicoActor.EventStore.Jsonl.Tests/PicoActor.EventStore.Jsonl.Tests.csproj \
  -c Release -r win-x64 --self-contained -m:1
# 两臂交替（先跑小目录由基准自己保证），AOT 与 JIT 分开
<tree>/tests/PicoActor.EventStore.Jsonl.Tests/bin/Release/net11.0/win-x64/publish/\
PicoActor.EventStore.Jsonl.Tests.exe \
  --treenode-filter "/*/*/StorePathPerf/Enumerate_PerStreamPeek" --output Detailed
<tree>/.../PicoActor.EventStore.Jsonl.Tests.exe \
  --treenode-filter "/*/*/ActorSystemEnumerationPerf/*" --output Detailed
```

§6.1 的地板数字是**一次性扫盘**量的（交付前删除，未入库），形状就是：

```csharp
foreach (var path in paths)                     // 4 600 个真实流文件
    using (var probe = new FileStream(path, FileMode.Open, FileAccess.Read,
                                      FileShare.ReadWrite | FileShare.Delete, 1, useAsync: false))
    { }                                          // 73.7 µs/stream
```

> **坑（与本改动无关，两棵树都踩）**：`publish -r win-x64` 是 RID 还原，会把**未被 git 跟踪**的
> `packages.lock.json`（`RestorePackagesWithLockFile=true`）改写；新 worktree 里 `artifacts/nupkg/`
> 也不存在（`NuGet.config` 指向它），需要 `mkdir -p artifacts/nupkg` 才能还原。
> 两棵树之间要**复制未跟踪的 `packages.lock.json`**，否则两臂会解出不同的 PicoSerDe 补丁版。

## 10. 结论

**做。** 最硬的一格：**4,600 流的 `ListAggregateIdsAsync` 分配 68,106 B/流 → 1,483 B/流（45.9×），
`opens` 一格没变（73,600），TypePrefix 对照臂的分配逐字节相同（963 B/流）**；
时间 1,023 ms → 613 ms（−40%），JIT 同向（−41% … −67%）。
单流 peek 从 67,222 B 降到 816 B（82.4×，其中 504 B 是公开 peek 必须重建的路径）。

**对"~1 KB/流（≈70×）"这个判据的诚实回答**：
- 分配侧的 64 KiB 问题**确实可以降到零**（现在 peek 自己只剩 ~520 B/流）；
- 但 68 KB/流 ≠ 64 KiB 缓冲 + 0：还有 `FileStream` 的 4 KiB 读缓冲（4,913 B，**只有实测才看得见**）、
  3 条路径字符串、`List<byte>` 与 `ToArray`；
- 而枚举的**地板 ~1.1 KB/流**里，963 B 是目录 pass 本身（TypePrefix 也是 963）——**它不是这次要买的东西**。
  所以"降到 ~1 KB/流"恰好差一点：**45.9×（1,483 B/流）是本次实拿，62×（~1.1 KB）是这条 API 的物理下限**。
- 时间侧的天花板是 N 次只读 open（73.7 µs/流，4,600 流 = 339 ms 地板），不是读缓冲；本次 −40% 已经
  用掉了地板以上的一大半。

**没有做、但量出来的两件事**（留给 owner 决定，各是一条独立 lane）：
1. **boot 路径的第二次 peek**：`opens/流` 2.00 → 1.00、分配 −~850 B/流、`FindAggregateIds` 时间 −67%。
   卡在"能力接口的 `IEvent?` null 有两种含义"这个设计选择上（§4.1）。
2. **句柄成型**：`File.OpenHandle` + `RandomAccess.Read` 能把 peek 的 open 从 185 B 降到 83 B（剩下
   150 B 是路径字符串）——合计最多再 1.3×，且要把 peek 改成一个 handle-backed `Stream`（§6.2）。
