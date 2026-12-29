# Gate 2 第 2 项探针清单 —— 双模检索与安全 MCP（`browse-graph`）

> 对应：总书 **第五部分 Gate 2** 第 2 项、**2.5 双模混合检索与安全读面防御**
> 前置：Gate 1 第 2 项已通过（`c9d073f`）；Gate 1 全通（2026-12-28）
> 规则：只写证伪；每条判据 0/1 机器可判。
> 状态：☑ **通过**（2026-12-28）　☑ 通过　☐ 不通过

---

## 0. 一句话目标

证明或证伪：在 10,000 节点中英与技术文档混合数据集上，`jieba-rs` + 代码分词的双模检索延迟 `p50 < 15ms`、`p95 < 30ms`（口径：FTS5 查询 + 图递归 CTE 的服务端端到端耗时，不含 MCP 传输与模型侧）；认证级域 ACL 与防注入读面上线；删库后可从 `ledger.jsonl` + `cas/` 全量灾备重建。

## 1. 判据与探针表

| ID | 问的问题 | 0/1 判据 |
| --- | --- | --- |
| H1 | 纯 Rust 双模混合分词器（`jieba-rs` + 代码驼峰/符号拆分） | 中文连续段交 `jieba-rs` 分词；非中文标识符按驼峰与 `_`、`::`、`/`、`.`、`-` 拆分并保留完整原词；`unicode61` 索引预分词结果，`trigram` 子串兜底，`LIKE` 兜底 |
| H2 | 10,000 节点混合数据集检索延迟 | 260 条查询（中文词 / 英文词 / 驼峰标识符 / 中英混合）服务端端到端 `p50 < 15ms` 且 `p95 < 30ms` |
| H3 | 认证级只读 MCP（`search_graph` / `get_causal_branch` / `read_snapshot`） | 令牌认证（杜绝自报 `agent_id`）；无令牌/伪造令牌拒绝；无任何写工具；允许与拒绝的读取请求均写入审计日志 |
| H4 | 域级 ACL | 每个令牌绑定允许域名集合；检索结果只含允许域；越权节点的 `get_causal_branch` / `read_snapshot` 拒绝并审计 |
| H5 | 防持久化提示词注入读面 | 返回内容剥离系统指令角色格式（`system:`、`<|...|>`、`[INST]` 等）、截断到最大长度、包裹 `<untrusted_web_content source="..." trust="untrusted">` 定界标签并转义内容内闭合标签 |
| H6 | 删库后全量灾备重建 | 删除 `index.sqlite` 后从 `ledger.jsonl` + `cas/` 重建：`missing_cas=0`，重建后检索仍命中 |

## 2. 结果记录

| 探针 | 结果 | 日期 | 证据 | 备注 |
| --- | --- | --- | --- | --- |
| H1 | ☑ **通过** | 2026-12-28 | `cargo test -p graph-index`（`tokenize_mixed`、`search_fallbacks_and_acl`） | `jieba-rs 0.12.1`；「浏览器」「内核」成词；`OffscreenRenderingContext` → 完整原词 + `rendering`/`context`；`servo_constellation::sandboxing` → 完整原词 + `constellation`/`sandboxing`；trigram 与 LIKE 兜底均命中 |
| H2 | ☑ **通过** | 2026-12-28 | `docs/gate2-run.txt`（`bg-cli bench`） | 10,000 节点 / 9,999 边；260 查询全部命中；`p50=9.184ms`、`p95=10.549ms`、`max=35.117ms`、`mean=9.441ms`（debug 构建，含 FTS5 查询 + 祖先/后代递归 CTE） |
| H3 | ☑ **通过** | 2026-12-28 | `cargo test -p graph-mcp`（`gate2_mcp_auth_acl_audit_and_anti_injection`）；`docs/gate2-run.txt`（stdio 实跑） | `tools/list` 仅 3 个只读工具；伪造令牌 `-32001`；`purge_node` `-32602`；审计日志记录 allow/deny 与令牌解析出的 `agent_id` |
| H4 | ☑ **通过** | 2026-12-28 | 同上 | `tok-docs`（仅 `docs.rs`）检索只返回 `docs.rs` 命中；`read_snapshot(n-bench-000001)` → `-32003 domain not allowed by ACL` 并审计 |
| H5 | ☑ **通过** | 2026-12-28 | 同上（`strip_role_formats_and_wrap`、`truncate_limits_length`） | `system:` 行与 `<|im_start|>` 被剥离；`max_len` 截断追加 `…[truncated]`；内容内 `</untrusted_web_content>` 被转义，定界标签只出现一次 |
| H6 | ☑ **通过** | 2026-12-28 | `docs/gate2-run.txt`（`bg-cli bench` 重建段） | `rebuild records=19999 nodes=10000 edges=9999 gaps=0 provenance=0 purged=0 missing_cas=0`；重建后 `浏览器` / `OffscreenRenderingContext` / `servo` 3/3 命中 |

**结论**：☑ **通过**（H1–H6 全过，2026-12-28）　☐ 不通过

---

## 3. 实测记录（2026-12-28）

**工作区测试（`build.bat test --workspace`）**

```text
graph-cas   2 passed
graph-dag   3 passed
graph-index 3 passed
graph-ledger 1 passed
graph-mcp   2 passed + tests/gate2.rs 1 passed
```

**10,000 节点基准（`bg-cli --root C:/tmp/bg-gate2-bench bench`）**

```text
bench: dataset nodes=10000 edges=9999 ledger_seq=19999 generated in 9833.0 ms
bench: queries=260 hits=260 cte_rows=28165 p50=9.184 ms p95=10.549 ms max=35.117 ms mean=9.441 ms → PASS (target p50<15ms p95<30ms)
bench: rebuild records=19999 nodes=10000 edges=9999 gaps=0 provenance=0 purged=0 missing_cas=0 in 97180.4 ms; post-rebuild queries hit 3/3
```

**WSL2 复跑（`bg-cli --root /tmp/bg-bench bench`，Linux ext4，2026-12-29）**

```text
bench: dataset nodes=10000 edges=9999 ledger_seq=19999 generated in 4302.9 ms
bench: queries=260 hits=260 cte_rows=28165 p50=10.813 ms p95=13.281 ms max=46.975 ms mean=11.336 ms → PASS (target p50<15ms p95<30ms)
bench: rebuild records=19999 nodes=10000 edges=9999 gaps=0 provenance=0 purged=0 missing_cas=0 in 2722.0 ms; post-rebuild queries hit 3/3
```

> 跨平台一致：Windows 与 WSL2 均 `PASS`（p50 9.18ms / 10.81ms，p95 10.55ms / 13.28ms）；WSL2 ext4 上删库全量重建 2.7s（Windows NTFS 97.2s，均为 debug 构建）。日志：`/root/g3/bg-bench.log`。

**只读 MCP stdio 实跑（`browse-graph-mcp.exe --root C:/tmp/bg-gate2-bench --tokens ... --token tok-docs`）**

```text
initialize: {"name": "browse-graph-mcp", "version": "0.1.0"}
tools: ['search_graph', 'get_causal_branch', 'read_snapshot']
search_graph(servo, tok-docs): count = 2
   n-bench-000143 https://docs.rs/doc/143 trust=untrusted truncated=False
   n-bench-000433 https://docs.rs/doc/433 trust=untrusted truncated=False
read_snapshot(n-bench-000143): trust=untrusted truncated=False
get_causal_branch(n-bench-000143): ancestors=0 descendants=3 edges=6
read_snapshot(n-bench-000001): {"code": -32003, "message": "domain not allowed by ACL"}
purge_node: {"code": -32602, "message": "tool not available (read-only server): purge_node"}
forged token search_graph: {"code": -32001, "message": "missing or invalid capability token"}
```

**落盘代码**：`crates/graph-index/src/lib.rs`（双模分词 / `fts_tri` / `search_with_acl` / `node` / `edges_for` / 事务化 `rebuild`）、`crates/graph-mcp/{src/lib.rs,src/main.rs,tests/gate2.rs}`、`bin/bg-cli/src/main.rs`（`bench` 子命令）。

**说明**：延迟口径为服务端端到端（`search_with_acl` + 首条命中的 `ancestors`/`descendants` 递归 CTE），不含 MCP 传输与模型侧；数据为确定性 LCG 生成的 10,000 节点中英/技术混合文档（10 个域名、20 个中文主题、20 个英文主题、20 个驼峰标识符）。
