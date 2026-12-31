# Gate 3 探针清单（`browse-graph` 侧）—— 近重复聚类、守护进程与 Spool 混沌回归

> 对应：总书 **第五部分 Gate 3**（`browse-graph` 可独立验证部分）+ **2.4 双哈希与近重复聚类** + **契约四 Spool 中断安全**
> 前置：Gate 1 第 2 项（`c9d073f`）、Gate 2 第 2 项（`31e15ce`）已通过
> 规则：只写证伪；每条判据 0/1 机器可判。
> 状态：☑ **通过**（2026-12-28，browse-graph 侧 T1–T8）　☐ 不通过

---

## 0. 一句话目标

证明或证伪：`browse-graph` 在 Spool 写入中断（截断行 / 坏行 / CRC 失败）、`GAP_MARKER`、`producer_epoch` 回退与重复重放等混沌场景下不丢已 ack 事件、不越过坏事件推进 ack、不重复写账本；`text_simhash` 近重复聚类可用；`browse-graphd` 守护进程可独立轮询 Spool 完成消费。

## 1. 判据与探针表

| ID | 问的问题 | 0/1 判据 |
| --- | --- | --- |
| T1 | `text_simhash` 近重复聚类 | `graph_cas::simhash64`（64 位 SimHash，独立于 `text_content_hash`）+ `hamming_distance`；`nodes.text_simhash` 入库（旧库自动 `ALTER TABLE` 迁移）；`graph_index::near_duplicates(conn, node_id, max_distance)` 返回汉明距离 ≤ 阈值的其它节点（排除自身/已抹除/无指纹）；`bg-cli dups <node_id> --max-distance N` 可查 |
| T2 | `browse-graphd` 守护进程 | 独立二进制 `browse-graphd --root <dir> --spool <dir> [--interval-ms N] [--once] [--max-rounds N]`，轮询 Spool 自动 ingest 并原子推进 ack；`--once` 单轮退出；重复轮询无新事件时静默（幂等） |
| T3 | Spool 中断写入（截断行 / 坏行 / CRC 失败） | 截断/坏 JSON 行计入 `bad_lines` 并跳过；CRC 失败计入 `crc_failures` 并**立即停止该 stream 消费，不越过坏事件写 ack**；修复后再次 ingest 从 ack 之后继续，坏事件之后的事件在修复前不被消费 |
| T4 | `GAP_MARKER` 与 `producer_epoch` 回退 | `gap_marker` 事件写入 `gaps` 表（`stream_id, producer_epoch, from_seq, to_seq`）；producer 重启（epoch 递增、seq 归 1）后正常消费；迟到的旧 epoch 事件（order ≤ 当前水位）被幂等跳过，不污染图谱 |
| T5 | 幂等重放 | 同一 Spool 重复 ingest：`events=0`、`acked_skipped=N`、`ledger.jsonl` 行数与索引统计不变；**ack 文件丢失**时以索引内 `stream_watermarks` 兜底，重放仍幂等并恢复 ack 文件 |
| T6 | 开放格式导出（总书 2.6） | `bg-cli export --out <dir>` 写出 `nodes/<node_id>.md`（front matter + 正文；redacted/purged 不落正文）、`edges.jsonl`、`gaps.jsonl`、`provenance.jsonl`、`manifest.json`（`format=browse-graph-export-v1` + 计数 + `ledger_seq`） |
| T7 | 完整性校验（`bg-cli verify`） | 检测缺失 CAS 块、悬空边、redacted/purged 载荷泄漏、`ledger_seq` 与账本最大序号不一致；全部为 0 时输出 `OK` 并退出 0，否则 `FAIL` 并退出非 0 |
| T8 | MCP 只读聚合工具（`list_gaps` / `graph_stats`） | `tools/list` 暴露 5 个只读工具（新增 `list_gaps`、`graph_stats`）；`list_gaps` 返回 `gaps` 表全部缺口（`stream_id/producer_epoch/from_seq/to_seq`）；`graph_stats` 返回聚合计数（`nodes/edges/gaps/provenance/purged`），不含 URL/正文；两者均需有效令牌（无令牌 `-32001`），允许/拒绝均写审计 |

## 2. 结果记录

| 探针 | 结果 | 日期 | 证据 | 备注 |
| --- | --- | --- | --- | --- |
| T1 | ☑ **通过** | 2026-12-28 | `cargo test -p graph-cas`（`simhash_near_duplicates`）、`cargo test -p graph-index`（`near_duplicates_clusters_similar_text`）；`bg-cli dups` 实跑 | 近似文本汉明距离 ≤ 3，无关文本 > 10；`dups n-wv1-0002 --max-distance 24` 命中 `n-ag1-0001`（d=24） |
| T2 | ☑ **通过** | 2026-12-28 | `browse-graphd --once` 实跑（见 §3） | 13 事件 → `visits=8 redacted=1 edges=7 (rejected 1) provenance=1 gaps=1 purged=1 ledger_seq=19`；第二轮无输出（幂等） |
| T3 | ☑ **通过** | 2026-12-28 | `cargo test -p graph-ingest --test chaos`（`interrupted_spool_truncated_line_and_crc_failure_stop_ack`）；`browse-graphd` 混沌实跑（见 §3） | 坏 Spool：`visits=2 crc_fail=1 bad_lines=1`，ack 停在 `event_seq=2`（坏事件 seq 4 及之后的 seq 5 均未消费）；修复后 `visits=3 skipped_acked=2`，ack 推进到 seq 5 |
| T4 | ☑ **通过** | 2026-12-28 | `cargo test -p graph-ingest --test chaos`（`gap_marker_and_producer_epoch_rollover`） | `gaps=[("wv-2",1,3,5)]`；epoch 2 seq 1 正常消费并推进 ack；迟到 epoch 1 seq 6 被跳过（`visits=0`），节点 `stale` 不存在 |
| T5 | ☑ **通过** | 2026-12-28 | `cargo test -p graph-ingest --test chaos`（`idempotent_replay_does_not_duplicate_ledger_or_index`、`preexisting_ack_skips_already_consumed_events`） | 重放 `events=0 acked_skipped=3`，账本 4 行不变；删 ack 后重放仍 `acked_skipped=3` 且 ack 文件恢复为 `(1,3)` |
| T6 | ☑ **通过** | 2026-12-28 | `cargo test -p graph-index`（`export_writes_markdown_and_manifest`）；`bg-cli export` 实跑（§3） | 3 节点（含 1 redacted、1 purged）导出：purged 节点正文不落盘；`edges.jsonl`/`gaps.jsonl`/`provenance.jsonl`/`manifest.json` 齐全 |
| T7 | ☑ **通过** | 2026-12-28 | `cargo test -p graph-index`（`verify_detects_integrity_problems`）；`bg-cli verify` 实跑（§3） | 注入缺失 CAS / 悬空边 / redacted 泄漏后分别检出 1/1/1 且 `ok=false`；干净图谱 `verify: ... → OK` |
| T8 | ☑ **通过** | 2026-12-28 | `cargo test -p graph-mcp --test gate2`（`gate2_mcp_auth_acl_audit_and_anti_injection`） | `tools/list` 返回 5 个只读工具；`list_gaps` 返回 `s1 epoch=1 from=2 to=3`；`graph_stats` 返回 `nodes=2 edges=1 gaps=1 purged=0`；无令牌 `-32001`；审计含 `list_gaps`/`graph_stats` allow 记录 |

**结论**：☑ **通过**（T1–T8 全过，2026-12-28，`browse-graph` 侧）　☐ 不通过

---

## 3. 实测记录（2026-12-28）

**工作区测试（`build.bat test --workspace`）**

```text
graph-cas    3 passed  (含 simhash_near_duplicates)
graph-dag    3 passed
graph-index  6 passed  (含 near_duplicates_clusters_similar_text、export_writes_markdown_and_manifest、verify_detects_integrity_problems)
graph-ingest tests/chaos.rs  5 passed（含 redacted_disposition_and_search_acl：脱敏处置 + 搜索域 ACL）
graph-ledger 1 passed
graph-mcp    2 passed + tests/gate2.rs 1 passed（含 5 个只读工具：search_graph / get_causal_branch / read_snapshot / list_gaps / graph_stats）
合计 21 passed / 0 failed
```

**Linux 跨平台复测（WSL2 Ubuntu 24.04，2026-12-28）**：`cargo test --workspace` → 21 passed / 0 failed（与 Windows 一致）；Linux CI `linux-tests`（run 52444461952）success。

**macOS CI（`macos-tests`，run 52452762282，`macos-latest`，2026-12-29）**：`cargo test --workspace --locked` → **success**（32s）。

**`bg-cli verify` 实跑（`C:/tmp/g0-g3-root`）**

```text
verify: nodes=3 edges=0 gaps=0 provenance=0 purged=0 missing_cas=0 orphan_edges=0 redacted_leaks=0 purged_leaks=0 ledger_records=3 ledger_seq=3 ledger_seq_mismatch=false → OK
```

**`bg-cli export` 实跑（对 `browserd-mcp` 写入的 `C:/tmp/g0-g3-root`）**

```text
export: nodes=3 redacted=1 purged=0 edges=0 gaps=0 provenance=0 → C:/tmp/g0-g3-export
files: edges.jsonl gaps.jsonl manifest.json nodes/ provenance.jsonl
nodes/n-mcp-000001.md: front matter (node_id/stream_id/producer_epoch/event_seq/url/title/text_hash/actor/lease_epoch/redacted/purged)
  # Servo 文档
  Servo 渲染管线与沙箱隔离 password=[REDACTED]
manifest.json: {"format":"browse-graph-export-v1","ledger_seq":3,"nodes":3,"redacted":1,"purged":0,"edges":0,"gaps":0,"provenance":0}
```

**`browse-graphd --once` 端到端（`samples/gen_spool.py` 合成 Spool）**

```text
wrote 11 events to C:/tmp/bg-gate3-spool/wv-7d1 + 2 to C:/tmp/bg-gate3-spool/agent-9c2
browse-graphd: round 1 ingest: events=13 visits=8 redacted=1 edges=7 (rejected 1) provenance=1 gaps=1 purged=1 skipped_acked=0 crc_fail=0 bad_lines=0 unknown_kind=0 → ledger_seq=19
(round 2: 无输出 = 无新事件)
stats: nodes=9 edges=7 gaps=1 provenance=1 purged=1 ledger_seq=19
gaps: 1
  wv-7d1 epoch=2 from_seq=8 to_seq=9
dups n-wv1-0002 --max-distance 24: near-duplicates of n-wv1-0002 (hamming ≤ 24): 1
  d=24  n-ag1-0001
ack: {"stream_id":"agent-9c2","producer_epoch":1,"event_seq":2}
     {"stream_id":"wv-7d1","producer_epoch":2,"event_seq":13}
```

**Spool 混沌实跑（`C:/tmp/bg-gate3-chaos.py`：截断行 + 坏 CRC 事件 + 坏事件之后的正常事件）**

```text
round 1 (broken spool):
  browse-graphd: round 1 ingest: events=2 visits=2 ... crc_fail=1 bad_lines=1 ... → ledger_seq=2
  ack: {"stream_id":"wv-chaos","producer_epoch":1,"event_seq":2}   # 停在坏事件之前
  stats: nodes=2 ... ledger_seq=2
round 2 (repaired spool):
  browse-graphd: round 1 ingest: events=3 visits=3 ... skipped_acked=2 crc_fail=0 bad_lines=0 ... → ledger_seq=5
  ack: {"stream_id":"wv-chaos","producer_epoch":1,"event_seq":5}
  stats: nodes=5 ... ledger_seq=5
  search 第五条 → c5  第五条  —  https://docs.rs/c5
```

---

## 4. 未覆盖 / 边界（不虚报）

- 本清单只覆盖 `browse-graph` 侧。总书 Gate 3 的 `servo-core` 侧项（`browserd-mcp` 完整适配器、Handoff Dock、Split & Delegate、WPT 回归等）与 `human-shell` 侧项不在本清单范围。
- 混沌回归是确定性故障注入（截断行 / 坏 CRC / 乱序 / 重放 / ack 丢失），未做真实浏览器长跑下 `kill -9` 进程级混沌。
- `text_simhash` 的 `near_duplicates` 为全表扫描（10k 节点内可接受），未做分桶/LSH 加速。


## 真实数据集验证（2026-12-31，来自 servo-core 真实站点抓取）

- 来源：`servo-core/gate3/探针清单.md` §5——真实 Servo `WebView` 抓取 11 个真实站点 → 脱敏 Spool（15 事件 / 29739 字节）→ `bg-cli ingest`。
- 结果：`ingest events=15 visits=15 redacted=0 edges=0 rejected=0 gaps=0 crc_fail=0 bad_lines=0 → ledger_seq=15`（623ms）；`stats nodes=15 edges=0 gaps=0 provenance=0 purged=0 ledger_seq=15`；`verify → OK`（`missing_cas=0 orphan_edges=0 redacted_leaks=0 purged_leaks=0`，2ms）；`rebuild records=15 nodes=15 missing_cas=0`（512ms）；`export nodes=15 → 19 files`（3ms）；`search` 真实语料 15 查询 × 3 次 **p50=1.6ms / p95=1.7ms**（含 `bg-cli` 进程启动）。
- 说明：真实站点数据量小（11 页 / 15 事件），只用于验证 ingest/verify/rebuild/export/search 在真实内容上的行为与延迟量级；10k 节点检索基准仍以 `bg-cli bench` 的合成数据集为准（`p50 9.184ms / p95 10.549ms`）。
