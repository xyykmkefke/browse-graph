# Changelog

browse-graph · 本地优先因果浏览图谱与开放格式记忆引擎（项目三）

## Unreleased

### CI

- 新增 `windows-tests.yml`（Windows `cargo test --workspace --locked`）与 `audit.yml`（`cargo audit`）；首次运行均 success。
- 新增 `release.yml`（tag `v*` / dispatch：Linux/Windows/macOS 构建 `bg-cli`/`browse-graphd` release 二进制并挂到 GitHub Release）与 `coverage.yml`（`cargo llvm-cov --workspace --locked --lcov --fail-under-lines 70`，上传 `lcov.info`）；coverage 行覆盖 **72.8%（1982/2721）**，release dispatch run 52900618136 success。

### Docs

- `docs/gate3-探针清单.md` 新增「真实数据集验证（2026-12-31）」：来自 `servo-core` 真实 11 站抓取（Spool 15 事件）→ `ingest events=15 visits=15`（623ms）、`stats nodes=15`、`verify → OK`（2ms）、`rebuild 512ms`、`export 19 files`（3ms）、真实语料 `search` p50 1.6ms / p95 1.7ms。

### Tests

- `graph-index` 新增 `tokenize_and_domain_edge_cases`（空/空白输入、`fts_tokens` 与 `tokenize` 一致、驼峰与符号拆分、`domain_of` 端口/空主机、`domain_allowed` 非法 URL）与 `search_empty_query_zero_limit_and_wildcard_escape`（空查询/零 limit/未命中/`%` 通配符转义、正常命中）。
- `bg-cli` 新增 `percentile_edges` 单元测试（空切片、单元素、`p=0/0.5/0.95/1/1.5/-1` 边界）。
- `cargo test --workspace`：**24 passed**；`cargo fmt --all -- --check` 0 差异、`cargo clippy --workspace --all-targets -- -D warnings` 0 警告（WSL2 与 Windows 原生各复跑）。

### Changed

- `graph-index::rebuild()`：逐条 `set_ledger_seq` / `set_stream_watermark` 改为内存归并后循环外各写一次，10,000 节点全量灾备重建 2960.5ms → 2399.7ms（同负载，约 -19%），空闲复测 1921.1ms。
- `bg-cli bench` 新增 `near_duplicates` 计时行：10k 节点 `max_distance=24` 9.4ms（命中 3359）；全表扫描已满足需求，暂不做分桶。

### Benchmarks

- 空闲复测 `bg-cli bench`：查询 `p50=8.908ms / p95=10.317ms` PASS；重建 1921.1ms；近重复 9.4ms。

## v1.0.0 — 2026-12-29

### Highlights

- **Gate 1 第 2 项（最小端到端）**：Spool 消费者（Envelope + CRC32 + 原子 Ack + `ledger.jsonl`）→ 双哈希 CAS（`cas/sha256/<前2>/<hash>`）→ 偏序无环建图（VisitNode / RedactedNode / EdgeType / ProvenanceLog）→ SQLite FTS5 索引 → `bg-cli ingest/search/branch/gaps/stats/rebuild/tail`；`PURGE_TOMBSTONE` 后同词不再命中；重复 ingest 幂等；删库 `rebuild` 后 `missing_cas=0`。
- **Gate 2 第 2 项（检索与 MCP）**：`jieba-rs` 双模分词（中文 jieba + 代码驼峰/符号拆分并保留原词）+ FTS5 `unicode61`/trigram/LIKE 三级检索；10,000 节点混合数据集 `p50=9.184ms` / `p95=10.549ms`（目标 `p50<15ms` / `p95<30ms`）；只读 MCP `browse-graph-mcp`（令牌认证 + 域级 ACL + 审计 + 防注入定界/截断）；删库全量灾备重建 `missing_cas=0`。
- **Gate 3（browse-graph 侧 T1–T8）**：`text_simhash`（64 位 SimHash）+ `hamming_distance` 近重复聚类；`browse-graphd` 守护进程（`--root`/`--spool`/`--interval-ms`/`--once`/`--max-rounds`）；Spool 混沌回归（截断行/坏 CRC/坏事件不越过 ack、`GAP_MARKER`、`producer_epoch` 回退、幂等重放）；开放格式导出 `bg-cli export --out <dir>`（Markdown/JSONL/`manifest.json`，`format=browse-graph-export-v1`）；`bg-cli verify` 完整性校验（`missing_cas=0 orphan_edges=0 redacted_leaks=0 purged_leaks=0 ledger_seq_mismatch=false → OK`）；MCP 只读聚合工具 `list_gaps` / `graph_stats`（共 5 个只读工具）。
- **测试与 CI**：`cargo test --workspace` 21 passed；`linux-tests.yml` 与 `macos-tests.yml` 均通过；`bg-cli bench` WSL2 复跑 `p50 10.813ms / p95 13.281ms` PASS。

### Tests

- graph-cas 3、graph-dag 3、graph-index 6、graph-ingest chaos 5（含 `redacted_disposition_and_search_acl`）、graph-ledger 1、graph-mcp 2 + gate2 1 = 21 passed（Windows 与 WSL2 Linux 一致）。
- 实跑：`docs/e2e-run.txt`（Gate 1 端到端）、`docs/gate2-run.txt`（基准 + MCP stdio）、`docs/gate3-探针清单.md`（T1–T8）。
