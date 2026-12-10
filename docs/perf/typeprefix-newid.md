# TypePrefix 新 id 解析：把"每新 id 一次全目录扫描 + 全排序"换成"一次按 id 的定向目录探测"

> lane C，分支 `perf/typeprefix-newid`，基线 main `c135fae`。
> 任务对象是 `docs/perf/audit.md` §C2：`ResolveTypeMiss → ScanTypeMap → ScanRoot` 的
> `root.EnumerateFiles().OrderBy(...)`，**每个"目录里没见过的新 id"付一次 O(N log N)** ⇒ 建 N 个流
> 总共 **O(N² log N)**。
>
> **本文件的第一节是在写任何代码之前提交的**（`git log` 里那条 `docs(perf): pre-register ...` 提交
> 早于实现提交），因为按 `picohex-perf` §2.1 的纪律，一个没有事先写下停止线的"收益"不是测量结果。

## 0. 预注册的预测与停止线（写在动手之前）

### 0.1 我要删掉的是什么（结构判断，不是数字）

新 id 的一次解析，今天付出的是：

1. `DirectoryInfo.EnumerateFiles()` 物化 **N 个 `FileInfo`**（每个还带一条 name 字符串）；
2. `OrderBy(static f => f.Name, StringComparer.Ordinal)` 再物化一个 **N 元素的缓冲区**并**全排序**；
3. 对每一项做 `JsonlNames.Classify`（字符串切分 + `Guid.TryParseExact`）；
4. 把每一项 `LearnPrefix` 进 `id → type` 字典（其中 N−1 项与本次要解析的 id **毫无关系**）。

而这一次解析**只回答一个问题**：*这个 id 在目录里有没有已经存在的名字，前缀是什么？*
答案只可能在"名字以 `-<id:D>.jsonl` 结尾"的条目里 —— 因为 `JsonlNames.TrySplitTypePrefix` 用
`Guid.TryParseExact(span, "D")` 解析 id，**配置格式下能成为该 id 的 `ConfiguredMatch` 的名字，
形状是被唯一确定的**。所以可以做**按 id 的定向目录探测**：让文件系统过滤，我们只对极少数命中项做分类。

### 0.2 预测（先写下，再去测）

被测臂：`tests/PicoActor.EventStore.Jsonl.Tests/Performance/StorePathPerf.cs` 的
`Append_NewIdResolutionPerLayout`（`[Explicit]`，main 上已有，我一个字都不改它）。
每格 = 1 次预热 + 5 个计时样本的中位数，两臂交替，先跑小目录。

| 目录规模 | 臂 | 现状中位时间（审计 AOT-1） | **我预测改动后** | 预测分配（现状 → 改动后） |
|---|---|---|---|---|
| 100 流 | TypePrefix | 2.26 ms | **1.2 – 1.6 ms** | 719,664 B → **≤ 20 KB** |
| 400 流 | TypePrefix | 2.48 ms | **1.1 – 1.5 ms** | 1,030,875 B → **≤ 20 KB** |
| 1,200 流 | TypePrefix | 3.46 ms | **0.95 – 1.35 ms** | 1,642,043 B → **≤ 20 KB** |
| 三个规模 | IdOnly（对照臂） | 1.23 / 0.98 / 0.90 ms | **不动**（±10% 内） | 6.7–6.9 KB → 不动 |

预测的依据（写下来，便于事后判自己对错）：TypePrefix 臂的一次新 id append 里，**除目录扫描之外**
的工作（路径解析、encode、`Directory.CreateDirectory`、open/write/flush/close）与 IdOnly 臂相同，
审计 C3 给它的地面价是 0.90–1.23 ms；所以改动后的 TypePrefix 应当**贴近 IdOnly 那一格**，
只剩"一次定向探测"的差价，我把它押在 **+0.05 … +0.35 ms**。

### 0.3 停止线（低于这条线就写"不做"，不叠加第二刀）

- **时间线**：1,200 流 TypePrefix 臂的中位时间改善 **< 15%** ⇒ **不做**（`picohex-perf` §2.1 的停止规则）。
- **分配线**：1,200 流 TypePrefix 臂的分配改善 **< 10×** ⇒ **不做**。
  理由：审计 §C2 的整个论点是 **242× 分配**与 O(N² log N) 的形状；"省了一半分配"不是这个改动要买的东西，
  而本机跨进程噪声 ±40%，分配数字比时间可靠（审计 §1.2）。
- **回归线**：IdOnly 臂任何一格变慢 **> 10%** ⇒ 视为回归，不做（这次改动**不应该**碰 IdOnly 路径）。
- **语义线**：437 个既有测试有一个变红，或 `B1c` / `B9` / `B10` / `G6` / `G5e` 需要改断言 ⇒ 不做。
  **一个测试都不许改。**

### 0.4 预注册对账（测完之后回填，上面两节一个字都没改）

| 预测 | 实测（3 轮中位） | 判 |
|---|---|---|
| 100 流 → 1.2–1.6 ms | **1.04 ms** | 比预测更好 |
| 400 流 → 1.1–1.5 ms | **1.16 ms** | 命中 |
| 1,200 流 → 0.95–1.35 ms | **1.42 ms** | **偏乐观**：比区间上沿还高 5% |
| 分配的 3 格 → ≤ 20 KB | 8,633 / 8,636 / 8,375 B | 命中（而且**与 N 无关**） |
| IdOnly 对照臂 ±10% | −1.0% / +2.1% / −6.4%（且分配逐字节相同） | 命中（没碰） |

预测偏低的那 5% 有一个具体原因，写下来免得下一个人重犯：我以为"一次定向探测"接近免费，
但**它仍然是一次 O(N) 的内核目录走查**（1,200 项上单独量到 360 µs），我只是去掉了用户态的
`FileInfo` 物化、排序和逐项分类。所以本改动的形状不是 O(1)，是
**O(N log N)（用户态分配 + 排序 + 分类）→ O(N)（纯内核，用户态零分配）**。§2 的 `x-floor` 一列就是这个残余。

## 1. 一个发现：B2 把"全目录分类"钉在 miss 路径上，所以本改动换过一次形状

**第一版做错了，记在这里而不是删掉。** 我最初的实现是：`ResolveTypeMiss` 的**两个调用者**都只做按 id 的
定向探测（读和 append 一样）。跑测试：**136/137，`B2_TypePrefix_RivalPrefixAfterTheMap_IsFoundByTheNextScan` 红**。

读 B2 原文（`FileNameFormatTests.cs:1431`）它钉的是一件我漏掉的事：

> "The NEXT pass is where the rival is discovered — here, the miss of an id nobody has."

即：**对一个完全陌生的 id 的一次 miss，必须顺带发现"另一个已经知道的 id"的对手前缀**。B2 的步骤是
`GetVersionAsync(已知 id)` 不付费 → `AppendAsync(已知 id)` 不付费 → `LoadAsync(陌生 id)` 付费一次并**发现对手** →
此后那个 id 的 append 被拒。这条语义**只有在"一次 miss = 一次全目录分类"时成立**，而它正是审计 §C2 想删掉的那件事。

所以本仓库里 **§C2 的天花板（−74% 时间 / 242× 分配）不可达**：它假设"每个新 id 只查自己"，但 B2 要求
"每次 miss 顺带复查整个目录"。审计没有走到 B2，这一条是本轮补上的。

**最终形状：两个调用者问的是两个问题，所以付两种 pass。**
- **READ**（`trustRememberedMiss: true`）→ 仍然 `ScanTypeMap()` 全目录分类。B2 走的就是这条路，**一个字节没动**。
- **APPEND**（`trustRememberedMiss: false`）→ `ScanOneId()` 按 id 定向探测。append 要防的叉子只有一种：
  **给这个 id 造出第二个名字**；而探测看到的是"所有可能声称这个 id 的名字"，对这个问题是**完整**答案。

**这是一处语义收窄，必须点名**（§3 逐条展开）：append 的 miss 不再顺带
①统计别的文件/别的布局、②复述整目录误配置诊断、③发现**其他 id**的对手前缀。这三件事仍然发生在
构造、每一次读 miss、每一次枚举上。**没有任何测试钉住 append 侧那三件事**；B2 钉的是读侧，读侧原样保留。

## 2. 改动前后同一基准的数字表

**同一台机、同一个窗口、同一份基准代码**（`Append_NewIdResolutionPerLayout`，`tests/.../StorePathPerf.cs`，
**未修改一个字**），两臂**交替**（每个进程内部本来就是 `IdOnly, TypePrefix` 交替、先跑小目录），
**AOT**（`publish -c Release -r win-x64 --self-contained` 的 native exe；AOT 与 JIT 从不合并）。
基线臂 = 同一台机上 `c135fae` 的独立 worktree 编出的 exe；每进程 1 次预热 + 5 个计时样本（基准内部），
**3 轮交替 = 6 个进程**，下表 = 3 轮中位数；`[min – max]` = 3 轮里出现过的最小/最大值。

### 2.1 TypePrefix：append 一个全新 id

| 目录 | 改动前 | 改动后 | 净收益 | 分配前 | 分配后 | 分配倍数 |
|---|---|---|---|---|---|---|
| 100 流 | 1.58 ms `[1.19 – 1.98]` | **1.04 ms** `[943 µs – 1.17]` | **−31.6%** | 719,664 B | **8,633 B** | **83×** |
| 400 流 | 2.01 ms `[1.53 – 2.85]` | **1.16 ms** `[1.04 – 1.71]` | **−40.4%** | 1,030,875 B | **8,636 B** | **119×** |
| 1,200 流 | 3.05 ms `[2.50 – 4.77]` | **1.42 ms** `[1.23 – 1.65]` | **−56.7%** | 1,642,043 B | **8,375 B** | **196×** |

三条结论从这张表里能读出来，而单格微秒读不出来：

1. **收益随 N 增长**（−32% → −40% → −57%）：被删掉的是一项**与新 id 无关却随目录线性增长**的工作，
   不是常数项优化。
2. **分配与 N 无关了**：8,633 / 8,636 / 8,375 B 三格几乎相等，而改动前是 719 KB → 1.03 MB → 1.64 MB
   （1,200 流时摊到每条流 1,368 B；100→400 与 400→1,200 的边际是 1,037 B/条与 764 B/条，
   不是一条干净的直线——`FileInfo` 与字符串的 GC 装箱档位在作怪，但量级毫无疑问随 N 长）。**这是本改动最可靠的证据**，也是"O(N log N) 形状消失"的直接读数。
3. **噪声被 `x-floor` 一列按住**。同一窗口里 1,200 流的 `IdOnly` 地面价在 813–868 µs 之间；把
   TypePrefix 臂除以**同进程同目录**的 `IdOnly` 臂，机器的情绪就被约掉了：
   **1,200 流 3.51× → 1.71×**，400 流 2.43× → 1.44×，100 流 1.83× → 1.24×。

### 2.2 IdOnly：对照组，证明我没碰它

| 目录 | 改动前 | 改动后 | 分配 |
|---|---|---|---|
| 100 流 | 866.52 µs | 874.95 µs（+1.0%） | 6,775 → **6,775** B/op |
| 400 流 | 802.24 µs | 819.03 µs（+2.1%） | 6,948 → **6,948** B/op |
| 1,200 流 | 868.45 µs | 812.75 µs（−6.4%） | 6,798 → **6,798** B/op |

分配**逐字节相同** ⇒ 这条路径一行都没执行到（`PathFor` 在 `IdOnly` 下根本不进 `ResolveTypeMiss`）。

### 2.3 "pass 的次数"没有变，变的只是每次 pass 的价格

两个臂都打印同一句：`the directory was re-read 800 time(s) while ... new ids were appended`
（基线 **800**，改动后 **800**）。`DirectoryScans` 的**计数语义没变**——这正是 `B1c` / `B9` / `B10`
的算术仍然是 `+1` 的原因，也是为什么这次改动只需要动"一次 pass 做什么"，不需要动任何断言。

### 2.4 第 4 轮：用最终二进制复核（机器在这轮变忙了，反而更有信息）

改完格式（CSharpier 只要求删一个空行）之后重新 publish 再跑一轮，基线臂恰好撞上机器变忙：

| 目录 | 基线 | 改动后 | 基线 / 地面价 | 改动后 / 地面价 |
|---|---|---|---|---|
| 100 流 | 1.95 ms | 1.17 ms | 1.61× | 0.96× |
| 400 流 | 3.00 ms | 1.16 ms | 2.91× | 1.30× |
| 1,200 流 | **6.91 ms** | **1.34 ms** | **5.20×** | **1.61×** |

机器越忙，旧实现的 O(N log N) pass 掉得越狠（1,200 流 3.05 → 6.91 ms，而同进程 `IdOnly` 只从 0.87 → 1.33 ms）：
**被删掉的那项工作在压力下放大**。这一轮不作为主数字（它不是安静机器），只作为方向与稳健性的复核。

## 3. 语义等价论证

### 3.1 逐条对上审计点名的护栏

| 护栏 | 为什么行为不变 |
|---|---|
| **`first name wins`** | 探测把命中项**按 `Name` 的 Ordinal 排序**后才逐个 `LearnPrefix`。`ScanRoot` 之所以排序，是因为文件系统顺序不可移植（Windows 字典序、Linux 不是）；一个集合的 Ordinal 序**就是**全目录 Ordinal 序限制在它上面。所以"同一个 id 由两个前缀声称时谁赢"逐字相同。 |
| **`RecordConflictingPrefix`** | 探测用的是**同一个 `LearnPrefix`**，不是 `TryAdd`。命中 2 个以上时，第 2 个起走 `TryAdd` 失败分支 → 已知前缀 ≠ 新前缀 → `RecordConflictingPrefix(id, PrefixedPathFor(id, type))`。`PrefixedPathFor` 重建出的路径与磁盘上的名字逐字符相同（`Classify` 只在该名字**恰好**是 `type + "-" + <id:D> + ".jsonl"` 时才返回 `ConfiguredMatch`）。 |
| **读路径的负缓存 `_missingTypes`** | `RememberMissingType` 仍然只在 `trustRememberedMiss == true` 下调用，仍然在 gate 内。append 仍然**既不读也不写**它；`ForgetMissingType` 一行没动。 |
| **append 不信负缓存** | `AppendingPathFor` 仍传 `trustRememberedMiss: false`，因此 append 的 miss 仍然**一定**跑一次 pass（现在是定向探测）。缓存里有没有这个 id 的"缺席"记录，都照样跑。 |
| **B1c / B9** | 直接跑过，绿（见 §5）。B1c 的 `afterMiss + 1` 与"第二次 append 付 0 次 pass"、B9 的"记住的缺席不算答案、一条 `ConcurrencyException(0,1)`、`afterMiss + 1`"全部成立——因为**计数没变**，而探测对**本次要解析的这个 id**给出的答案是完整的。 |
| **零长度的残留不算流** | 探测保留 `file.Length == 0 → continue`，与 `ScanTypeMap` 同一行规则：一次失败的 append 留下的空文件不携带类型、不能占住它占的名字。 |
| **`firstEventType` / 枚举语义** | 未触及：`ScanRoot` 与两条枚举调用（`:1387`、`:1412`）一个字都没改。 |
| **根不存在 / 根是文件** | 探测复述了 `ScanRoot` 的同一对答案（不存在 = 空 store，不建目录；是文件 = 抛 `RootIsAFile` 的 `IOException`），并且**先加计数再抛**，与 `ScanRoot` 同序。 |
| **整目录误配置诊断** | 构造时仍然跑（`G6` 钉住，绿），读 miss 仍然跑，每次枚举仍然跑。**append 的 miss 不再跑**——这一条是 §1 说明的收窄，见 3.2。 |

### 3.2 唯一收窄的地方，点名（不是一个测试能盖住的，所以写清楚）

**`TypePrefix` 的 append 在"目录里没有这个 id"时，不再分类整个目录。** 可观察到的差别只有三种，
且都只在"另一个 id / 整个目录"上，不在"本次要写的这个 id"上：

1. 另一个 id 的对手前缀：`Rival-<别的id>.jsonl` 出现后，**读**一次或枚举一次仍然会登记冲突（B2 绿）；
   只靠 append 则不会。
2. `SkippedFileNames` / `ForeignFormatFiles` 这两个计数器：append 的 miss 不再为别的文件/别的布局加一。
3. 整目录误配置：一个在**构造之后**被整体迁移成另一套布局的目录，如果此后只有 append，就报不出来
   （新名字会建在旁边）。**construct 时一定报**（`G6`），读一次或枚举一次也一定报。

**为什么敢收窄**：append 要防的"叉子"是"**给这个 id** 造出第二个名字"，而按 id 的探测对这个问题的答案
是**完备的**（`JsonlNames.TrySplitTypePrefix` 用 `Guid.TryParseExact(..., "D")` 解析 id ⇒ 能成为该 id
`ConfiguredMatch` 的名字形状被唯一确定 ⇒ `*-<id:D>.jsonl` 不漏）。目录整体形状的诊断属于"观察这个 store"
的操作，那是读/枚举/构造的职责。

**若这个收窄不可接受**：还有一条**零语义变化**的路，我也量了它的上限（树外模型，同机同轮，1,200 项）：
全量 `2032 µs / 656 KB` → 去掉 `OrderBy` 排序 `1278 µs`（排序占 37%）→ 再去掉 `FileInfo` 物化
（`FileSystemEnumerable<(name,length)>`）`1184 µs / 231 KB`。折到端到端大约 **−31% 时间 / 2.8× 分配**，
**低于我预注册的 10× 分配停止线**，所以没有实现、也没有端到端数字。要走这条，就得接受"形状不变、只是常数小一点"。

### 3.3 探测用的 pattern 为什么不会漏（这一条被单独测过）

`*-<id:D>.jsonl` 是**超集**，不是精确集，所以每个命中项仍然过一遍**同一个 `JsonlNames.Classify`**：

- `Type-With-Hyphens-<id>.jsonl` 会被 pattern 命中，但 `Classify` 在**第一个** `-` 处切分，得到
  `UnparseableId` ⇒ 被跳过（与全目录 pass 的结论一致）。✔ 实测过。
- 零长度的 `Empty-<id>.jsonl` 会被命中，`Length == 0` ⇒ 跳过。✔ 实测过。
- 大写十六进制 id 的名字：Windows 上 pattern 匹配**大小写不敏感**（实测：大写 pattern 命中 3 个文件），
  所以 `Guid.TryParseExact` 能接受的大写写法不会漏。✔ 实测过。

## 4. 锁范围：`lock (_lazyScanGate)` 里现在做什么、多久

**锁的边界没有动**（`ResolveTypeMiss` 里同一行 `lock`，同一个单飞语义），动的是**锁内的工作量**。

| | 改动前（锁内） | 改动后（锁内） |
|---|---|---|
| 做什么 | `EnumerateFiles()` 物化 N 个 `FileInfo` → `OrderBy(Ordinal)` 全排序 → 逐项 `Classify` → 逐项 `LearnPrefix` | 一次 `EnumerateFiles("*-<id:D>.jsonl")`（内核过滤）→ 对 ≤ 数个命中项 `Classify` → 按 Ordinal 排序这些小集合 → `LearnPrefix` |
| 用户态分配 | 1.64 MB @1,200 | 8.4 KB，**与 N 无关** |
| 数据结构 | N 个 `FileInfo` + N 元排序缓冲 + N 项 `List<StreamEntry>` + N 次字典写 | 一个 `List<(string,string)>`（典型 0 项，不分配后备数组） |

**锁内耗时**（同进程同目录，`TypePrefix 臂 − IdOnly 臂`，3 轮中位；减去地面价即是被锁住的增量）：

| 目录 | 改动前锁内 | 改动后锁内 | |
|---|---|---|---|
| 100 流 | 713 µs | **165 µs** | 4.3× 更短 |
| 400 流 | 1,208 µs | **341 µs** | 3.5× 更短 |
| 1,200 流 | **2,182 µs** | **607 µs** | **3.6× 更短** |

**并发安全论证**（约束 7 要求）：

- **谁在读 / 谁在写**：锁内只**读**目录（`EnumerateFiles`）和**写**两个进程内结构——`_typeById`
  （`ConcurrentDictionary`，锁内 `TryAdd`/`TryGetValue`）、`_conflictingPrefixes`（每 id 一个 `List`，自带
  `lock`）。文件系统上一个字节都不写：路径解析发生在任何 `FileStream` 打开之前（`AppendAsync` 的第 3 步，
  写在第 6–10 步）。
- **能否看到半写的目录**：能，而且改动前后**一样**。目录可能被另一个进程、或被本进程另一个 id 的
  append（它在**自己的** per-id gate 里，不持 `_lazyScanGate`）改动。两次实现都是"枚举一次、看到某一个瞬时快照"：
  - 改动前看到 N 项并全量学习；
  - 改动后只看到**声称这个 id 的**那几项。若一个对手文件在枚举中途落地，两种实现都可能漏掉它——
    但**对本 id 的后果相同**：漏掉就按新 id 建名字，下一次 pass（读/枚举）会登记冲突，B2 描述的就是这个窗口。
- **为什么锁内只剩 O(1) 量的分类不会破坏单飞**：并发读同一个未知 id 的 8 个线程仍然串行在这把锁上，
  第一个跑一次探测，其余在锁内查 `_typeById` / `_missingTypes` 直接得到答案——`B1` 断言
  `before + 1`，绿。并发 append 的新 id 各自不同，本来就各付自己的一次 pass（这是 `ResolveTypeMiss`
  文档里写明的"per DISTINCT unknown id"），而现在每次只有 165–607 µs，而不是 713–2,182 µs。
- **append 的 miss 不写负缓存**，所以探测不会把"锁内 + 缓存写"叠在一起；`ForgetMissingType` 依旧在锁外。

## 5. 实际跑过的东西（不是声称，是跑过的）

**构建**（`-m:1`）：`dotnet build PicoActor.slnx -c Release -m:1` → **`Build succeeded. 0 Warning(s) 0 Error(s)`**。

**测试：437 / 437 绿**，拆分与任务书给的完全一致：

| 项目 | total | failed | succeeded |
|---|---|---|---|
| `PicoActor.Tests` | 214 | 0 | 214 |
| `PicoActor.EventStore.Jsonl.Tests` | 137 | 0 | 137 |
| `PicoActor.Abs.Tests` | 64 | 0 | 64 |
| `PicoActor.EventStore.InMemory.Tests` | 19 | 0 | 19 |
| `PicoActor.EventStore.Gen.Tests` | 3 | 0 | 3 |

点名要跑的护栏用例（**全部在 `PicoActor.EventStore.Jsonl.Tests` 里，全部绿，一个断言都没改**）：
`B1_TypePrefix_ConcurrentMisses_ShareOnePass`、`B1b_TypePrefix_RepeatedMiss_ScansOnce`、
`B1c_TypePrefix_AppendClearsTheRememberedMiss`、`B2_TypePrefix_RivalPrefixAfterTheMap_IsFoundByTheNextScan`、
`B2b_AppendEncodingWindow_RivalPrefixIsRegisteredThroughLearnPrefix`、`B9_TypePrefix_AppendAfterRememberedMiss_RescansAndRefuses`、
`B10_TypePrefix_EmptyBatchAfterRememberedMiss_Rescans`、`G5a` / `G5c` / `G5d` / `G5e`、
`G6_TypePrefixOnlyDirectory_WithIdOnlyOptions_Throws`、`G6b_ZeroLengthConfiguredName_WithOtherFormat_Throws`、
`G8_NoEnumerationHost_LazyPass_ThrowsOnMisconfiguration`、`ScanEquivalenceTests`（全部）。

**格式**：`dotnet csharpier check .` → **退出码 `0`**（`echo $?` 读的，没有用 `| tail -1`）。

## 6. 复现

```bash
# 基线臂：同一台机上的 c135fae（不 push、不 merge）
git worktree add /d/tmp/wt/perf-c2-base c135fae

# 两臂各自的 AOT 二进制
dotnet publish tests/PicoActor.EventStore.Jsonl.Tests/PicoActor.EventStore.Jsonl.Tests.csproj \
  -c Release -r win-x64 --self-contained -m:1
# 两个 worktree 都做一次，然后交替跑（先跑小目录、两臂交替由基准自己保证）
<worktree>/tests/PicoActor.EventStore.Jsonl.Tests/bin/Release/net11.0/win-x64/publish/\
PicoActor.EventStore.Jsonl.Tests.exe \
  --treenode-filter "/*/*/StorePathPerf/Append_NewIdResolutionPerLayout" --output Detailed
```

跑之前 `dotnet build-server shutdown`，并确认没有别的测试在跑（`[NotInParallel]` 只挡同进程）。

> **一个会咬人的坑（本轮真踩了，与本改动无关）**：上面那条 `publish -r win-x64` 是 **RID 还原**，
> 它会把这个 worktree 里**未被 git 跟踪的** `packages.lock.json`（`RestorePackagesWithLockFile=true`，
> 这些文件不在 `c135fae` 里）改写成浮动的最高版本（`PicoSerDe.Core` 2026.18.2 → 2026.18.3）。
> 此后一次不带 RID 的 `PicoActor.Tests` 还原仍按旧的 lock 取 18.2，而 `PicoActor.TestSupport` 已是 18.3，
> 于是运行时 `TypeInitializationException: Could not load ... PicoSerDe.Core, Version=2026.18.3.0`。
> 这不是代码问题（不碰我的改动也能复现同样的报错），修法是删掉这些本地 lock + `obj/` 再整体重建。
> `Directory.Packages.props` 的浮动规则 `<year>.<x>.*` 决定了"最高可用补丁版"，
> 而国内 nuget.org 索引滞后会让不同轮次解出不同的补丁版 —— 与任务书提醒的正是同一件事。

## 7. 结论

**做。** 最有说服力的一格：**1,200 流目录里 append 一个全新 id，
分配 1,642,043 B → 8,375 B（196×，且从此与目录规模无关），
时间 3.05 ms → 1.42 ms（−56.7%），且在 3 个目录规模上收益单调增长（−32% / −40% / −57%）**；
`IdOnly` 对照臂的分配**逐字节不变**，437 个测试全绿、一个断言都没改。
代价是**一处已点名的收窄**（§3.2）：`TypePrefix` 的 append 在 miss 时只回答"我这个 id 有没有名字"，
不再顺带诊断整个目录——那三件事仍然发生在构造、读 miss 与每一次枚举上。
