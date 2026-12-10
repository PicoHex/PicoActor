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
