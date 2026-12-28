# browse-graph · 工作文件夹

> **项目三**：本地优先因果浏览图谱与开放格式记忆引擎
> **状态**：已立项（v3.4）·　**不依赖 Gate 0，可与 Gate 0 并行开工**　|　**Gate 1 第 2 项 ✔ 通过**（`c9d073f`）　|　**Gate 2 第 2 项 ✔ 通过**（2026-12-28）：双模检索 `p50 9.18ms / p95 10.55ms`、认证级域 ACL + 防注入只读 MCP、删库全量灾备重建，详 [`docs/gate2-探针清单.md`](docs/gate2-探针清单.md)　|　**Gate 3（browse-graph 侧）✔ 通过**（2026-12-28）：`text_simhash` 近重复聚类、`browse-graphd` 守护进程、Spool 混沌回归（截断/坏行/CRC 不越过 ack、`GAP_MARKER`、`producer_epoch` 回退、幂等重放）、MCP 只读聚合工具 `list_gaps`/`graph_stats`，详 [`docs/gate3-探针清单.md`](docs/gate3-探针清单.md)
> **立项书**：[立项说明书.md](立项说明书.md)　|　总书：[co-driving-browser/00-总书/个人人机共驾浏览器集群-立项总书-v3.4.md](https://github.com/xyykmkefke/co-driving-browser/blob/main/00-总书/个人人机共驾浏览器集群-立项总书-v3.4.md)

- **交付形态**：后台守护进程 `browse-graphd` + CLI `bg-cli` + 只读 MCP Server `browse-graph-mcp`
- **数据边界**：纯本地 `0700` 目录；零反向控制；只通过原子重命名写 `spool/ack/<stream_id>.ack`

## 目录约定（可先创建）

```text
crates/graph-ledger/   # Spool 消费者 / CRC32 / 原子 Ack / ledger.jsonl
crates/graph-dag/      # 偏序无环建图（VisitNode / RedactedNode / EdgeType / ProvenanceLog）
crates/graph-cas/      # URL 规范化 / SHA-256 + text_simhash / CAS / 墓碑 GC
crates/graph-index/    # jieba-rs + 代码分词 → SQLite FTS5 / 递归 CTE / 灾备重建 / 近重复聚类
crates/graph-ingest/   # Spool → ledger/CAS/index 消费管线（bg-cli 与 browse-graphd 共用）
crates/graph-mcp/      # 只读 MCP（域级 ACL / 审计 / 防注入定界标签 / 截断）
bin/browse-graphd/     # 守护进程（轮询 Spool → 自动 ingest → 原子 ack）
bin/bg-cli/            # 命令行（检索 / 导出 / 灾备 / 近重复）
```

## 最小端到端（2026-12-28 已跑通）

```
crates/graph-cas      # URL 规范化 + normalize_text + SHA-256 CAS（cas/sha256/<前2>/<hash>）
crates/graph-dag      # EdgeType 7 种 + LedgerRecord（visit/edge/provenance/gap_marker/purge_tombstone）+ 偏序键
crates/graph-ledger   # Envelope + CRC32 校验 + 原子 Ack + ledger.jsonl 追加 + 段扫描
crates/graph-index    # SQLite FTS5（预分词：CJK 二元组 / ASCII 词 / 驼峰）+ 递归 CTE 祖先·后代 + rebuild
bin/bg-cli            # ingest / search / branch / gaps / stats / rebuild / tail
docs/spool-format.md  # Spool 事件格式（先定下来的最小格式，待 servo-core 对齐）
samples/gen_spool.py  # 合成 Spool 样本生成（13 事件：2 stream）
docs/e2e-run.txt      # 端到端实跑输出
```

跑法（Windows/`build.bat` 只是 vcvars64 + cargo 的包装）：

```
build.bat build
sample: python samples/gen_spool.py samples/spool
bg-cli --root samples/data ingest samples/spool
bg-cli --root samples/data search 浏览器
bg-cli --root samples/data branch n-wv1-0002
bg-cli --root samples/data gaps
bg-cli --root samples/data rebuild      # 删 index.sqlite，从 ledger.jsonl + CAS 全量重建
```

实跑（`docs/e2e-run.txt`）：ingest 13 事件 → visits 8（含 1 redacted）、edges 7（**1 条反向边被拒**）、gap 1、purged 1、`ledger_seq=19`；
CJK 检索命中「浏览器」/ 驼峰「RenderingContext」；PURGE 后同词不再命中；重复 ingest 幂等（acked 跳过 13）；删库 rebuild 后检索仍命中、`missing_cas=0`。

**Gate 2 第 2 项（2026-12-28 已通过，详 [`docs/gate2-探针清单.md`](docs/gate2-探针清单.md)）**：

```text
crates/graph-index     # jieba-rs 双模分词（中文 jieba + 代码驼峰/符号拆分并保留原词）+ FTS5 unicode61/trigram/LIKE 三级检索 + 域级 ACL 过滤
crates/graph-mcp       # 只读 MCP Server（browse-graph-mcp）：search_graph / get_causal_branch / read_snapshot；令牌认证 + 域级 ACL + 审计 + 防注入定界/截断
bin/bg-cli             # 新增 bench 子命令：10,000 节点混合数据集 p50/p95 + 删库全量灾备重建演练
docs/gate2-run.txt     # 基准与 MCP stdio 实跑输出
```

实跑：10,000 节点 / 9,999 边，260 查询全部命中，`p50=9.184ms`、`p95=10.549ms`（目标 `p50<15ms` / `p95<30ms`，debug 构建）；删库后 `rebuild records=19999 nodes=10000 edges=9999 missing_cas=0`，重建后检索 3/3 命中；MCP 令牌 `tok-docs`（仅 `docs.rs`）检索只返回 `docs.rs` 命中，越权读取 `-32003` 并审计，伪造令牌 `-32001`，写工具 `-32602`。

**Gate 3（browse-graph 侧，2026-12-28 已通过，详 [`docs/gate3-探针清单.md`](docs/gate3-探针清单.md)）**：

```text
crates/graph-cas      # simhash64（64 位 SimHash）+ hamming_distance
crates/graph-index    # nodes.text_simhash（旧库自动 ALTER TABLE 迁移）+ near_duplicates + stream_watermarks
crates/graph-ingest   # 从 bg-cli 抽出的消费管线：坏行跳过、CRC 失败不越过 ack、水位兜底幂等重放
bin/browse-graphd     # 守护进程：--root / --spool / --interval-ms / --once / --max-rounds
bin/bg-cli            # 新增 dups <node_id> --max-distance N、export --out <dir>（开放格式 Markdown/JSONL/manifest）、verify（ledger/index/CAS 完整性校验）、search --domain <host> / --json
crates/graph-ingest/tests/chaos.rs  # 4 个混沌回归测试
crates/graph-mcp       # 新增只读工具 list_gaps（缺口列表）/ graph_stats（聚合计数），tools/list 共 5 个只读工具，认证 + 审计
```

实跑：`browse-graphd --once` 消费 13 事件 → `visits=8 redacted=1 edges=7 (rejected 1) gaps=1 purged=1 ledger_seq=19`，第二轮无输出（幂等）；坏 Spool（截断行 + 坏 CRC + 坏事件之后还有正常事件）→ `visits=2 crc_fail=1 bad_lines=1`，ack 停在坏事件之前（seq 2），修复后 `visits=3 skipped_acked=2`，ack 推进到 seq 5；`dups n-wv1-0002 --max-distance 24` 命中 `n-ag1-0001`（d=24）；`bg-cli export --out C:/tmp/g0-g3-export` 导出 3 节点（含 1 redacted）+ `edges/gaps/provenance.jsonl` + `manifest.json`（`format=browse-graph-export-v1`）；`bg-cli verify` 输出 `missing_cas=0 orphan_edges=0 redacted_leaks=0 purged_leaks=0 ledger_seq_mismatch=false → OK`；`browse-graph-mcp` `tools/list` 返回 5 个只读工具（`search_graph` / `get_causal_branch` / `read_snapshot` / `list_gaps` / `graph_stats`），`list_gaps`/`graph_stats` 无令牌 `-32001`、允许与拒绝均写审计。

**还没做的**：`servo-core` 侧 Gate 3 项（`browserd-mcp` 完整适配器、Handoff Dock、Split & Delegate、WPT 回归等）与 `human-shell` 侧项；真实浏览器长跑下 `kill -9` 进程级混沌。

## 下一步

1. **Gate 1 第 2 项 ✔ 通过**（`c9d073f`）：Spool 消费者 → `ledger.jsonl` → `bg-cli` 查询；双哈希 CAS、`PURGE_TOMBSTONE`、偏序无环建图。
2. **Gate 2 第 2 项 ✔ 通过**（2026-12-28）：`jieba-rs` 双模分词 + FTS5 检索（`p50 9.18ms` / `p95 10.55ms`）、认证级域 ACL 与防注入只读 MCP、删库后全量灾备重建。
3. **Gate 3（browse-graph 侧）✔ 通过**（2026-12-28）：`text_simhash` 近重复聚类、`browse-graphd` 守护进程、Spool 混沌回归（截断/坏行/CRC 不越过 ack、`GAP_MARKER`、`producer_epoch` 回退、幂等重放）。

> Spool 格式若 `servo-core` 尚未开写：按契约四自定即可（`(stream_id, producer_epoch, event_seq)` + CRC32 + `GAP_MARKER`）。

内容由AI生成

---
AIGC:
  Label: "1"
  ContentProducer: 001191340100MA8QP9WJ5400000
  ProduceID: cca8523b-7473-4501-a25b-4e8e18ed81ff:2f230ca4-fc74-4b0f-923c-f7b578e19941
  ReservedCode1: ""
  ContentPropagator: 001191340100MA8QP9WJ5400000
  PropagateID: cca8523b-7473-4501-a25b-4e8e18ed81ff:2f230ca4-fc74-4b0f-923c-f7b578e19941
  ReservedCode2: ""
---
