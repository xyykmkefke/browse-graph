# browse-graph

> 项目三 · 本地优先因果浏览图谱与开放格式记忆引擎（SQLite FTS5 + 只读 MCP）
> Gate 1 第 2 项 ✔ · Gate 2 第 2 项 ✔ · Gate 3（T1–T8）✔

## 目录

- [立项信息](#立项信息)
- [仓库结构](#仓库结构)
- [交付物](#交付物)
- [快速开始](#快速开始)
- [测试与验收](#测试与验收)
- [未做与边界](#未做与边界)
- [更新日志](#更新日志)
- [许可证](#许可证)

## 立项信息

| 项目 | 内容 |
| --- | --- |
| 项目名 | browse-graph · 本地优先因果浏览图谱与开放格式记忆引擎 |
| 版本 | v1.1.0（2026-12-30） |
| 仓库位置 | `co-driving-browser/browse-graph/`（独立仓库 `xyykmkefke/browse-graph`） |
| 状态 | Gate 1 第 2 项 ✔、Gate 2 第 2 项 ✔、Gate 3（T1–T8）✔ |
| 交付形态 | 后台守护进程 `browse-graphd` + CLI `bg-cli` + 只读 MCP Server `browse-graph-mcp` |
| 数据边界 | 纯本地 `0700` 目录；零反向控制；只通过原子重命名写 `spool/ack/<stream_id>.ack` |
| 立项书 | [立项说明书.md](立项说明书.md) |
| 总书 | [co-driving-browser/00-总书/个人人机共驾浏览器集群-立项总书-v3.4.md](https://github.com/xyykmkefke/co-driving-browser/blob/main/00-总书/个人人机共驾浏览器集群-立项总书-v3.4.md) |

## 仓库结构

```text
browse-graph/
├── crates/
│   ├── graph-ledger/   # Spool 消费者 / CRC32 / 原子 Ack / ledger.jsonl
│   ├── graph-dag/      # 偏序无环建图（VisitNode / RedactedNode / EdgeType / ProvenanceLog）
│   ├── graph-cas/      # URL 规范化 / SHA-256 + text_simhash / CAS / 墓碑 GC
│   ├── graph-index/    # jieba-rs 双模分词 → SQLite FTS5 / 递归 CTE / 灾备重建 / 近重复聚类
│   ├── graph-ingest/   # Spool → ledger/CAS/index 消费管线（坏行跳过、CRC 失败不越过 ack、幂等重放）
│   └── graph-mcp/      # 只读 MCP（域级 ACL / 审计 / 防注入定界标签 / 截断 / 5 个只读工具）
├── bin/
│   ├── browse-graphd/  # 守护进程（轮询 Spool → 自动 ingest → 原子 ack）
│   └── bg-cli/         # 命令行（ingest/search/branch/gaps/stats/rebuild/tail/dups/export/verify/bench）
├── docs/
│   ├── spool-format.md          # Spool 事件格式（契约四）
│   ├── e2e-run.txt / gate2-run.txt  # 实跑输出
│   ├── gate2-探针清单.md         # Gate 2 第 2 项证据
│   └── gate3-探针清单.md         # Gate 3 T1–T8 证据
├── samples/             # 合成 Spool 样本生成（gen_spool.py）与样本
├── .github/workflows/   # linux-tests / windows-tests / macos-tests / audit / coverage / release
├── Cargo.toml / Cargo.lock / build.bat
├── CHANGELOG.md / LICENSE
└── 立项说明书.md
```

## 交付物

- **Spool 消费与账本**：`graph-ledger`（Envelope + CRC32 校验 + 原子 Ack + `ledger.jsonl` 追加 + 段扫描）、`graph-ingest`（坏行跳过、CRC 失败不越过 ack、水位兜底幂等重放）。
- **图谱与 CAS**：`graph-dag`（7 种 `EdgeType`、`LedgerRecord`：visit/edge/provenance/gap_marker/purge_tombstone、偏序键）、`graph-cas`（URL 规范化、SHA-256 + `text_simhash`、CAS、墓碑 GC）。
- **索引与检索**：`graph-index`（`jieba-rs` 双模分词 + FTS5 三级检索 + 递归 CTE 祖先/后代 + 灾备重建 + `near_duplicates` + `stream_watermarks`）。
- **MCP（只读）**：`search_graph` / `get_causal_branch` / `read_snapshot` / `list_gaps` / `graph_stats`；令牌认证 + 域级 ACL + 审计 + 防注入定界/截断。
- **CLI 与守护**：`bg-cli`（`ingest`/`search`/`branch`/`gaps`/`stats`/`rebuild`/`tail`/`dups`/`export`/`verify`/`bench`）、`browse-graphd`。

## 快速开始

```bash
# 构建与测试（Windows 用 build.bat 包装 vcvars64；WSL2 直接 cargo）
build.bat build
cargo test --offline --workspace -j 4     # 21 passed

# 最小端到端（合成 Spool 样本）
python samples/gen_spool.py samples/spool
bg-cli --root samples/data ingest samples/spool
bg-cli --root samples/data search 浏览器
bg-cli --root samples/data branch n-wv1-0002
bg-cli --root samples/data gaps
bg-cli --root samples/data rebuild
```

## 测试与验收

| 门禁 / 探针 | 状态 | 证据 |
| --- | --- | --- |
| Gate 1 第 2 项（Spool → ledger → 查询） | ✔ 通过 | [`docs/e2e-run.txt`](docs/e2e-run.txt) |
| Gate 2 第 2 项（检索 / MCP / 灾备重建） | ✔ 通过 | [`docs/gate2-探针清单.md`](docs/gate2-探针清单.md) |
| Gate 3 T1–T8（近重复 / daemon / 混沌 / 导出 / 校验 / MCP 聚合） | ✔ 通过 | [`docs/gate3-探针清单.md`](docs/gate3-探针清单.md) |

- **测试规模**：`cargo test --workspace` 21 passed（graph-cas 3、graph-dag 3、graph-index 6、graph-ingest chaos 5、graph-ledger 1、graph-mcp 2 + gate2 1）。
- **CI**：`linux-tests.yml`、`windows-tests.yml`、`macos-tests.yml`（`cargo test --workspace --locked`）、`audit.yml`（`cargo audit`）、`coverage.yml`（`cargo llvm-cov --workspace --locked --lcov`，上传 `lcov.info`）、`release.yml`（tag `v*`：`bg-cli`/`browse-graphd` release 二进制打包并挂 GitHub Release）；**macOS 已搁置（2026-12-31 决定：本项目暂不适配 macOS）**。
- **实跑**：10,000 节点 / 9,999 边 `p50=9.184ms` / `p95=10.549ms`；`bg-cli bench` WSL2 复跑 `p50 10.813ms / p95 13.281ms` PASS；`browse-graphd --once` 消费 13 事件 → `visits=8 redacted=1 edges=7 (rejected 1) gaps=1 purged=1 ledger_seq=19`；坏 Spool → `visits=2 crc_fail=1 bad_lines=1`，ack 停在坏事件之前；`bg-cli export` 导出 3 节点 + edges/gaps/provenance + `manifest.json`；`bg-cli verify` → `OK`；MCP `tools/list` 5 个只读工具。

## 未做与边界

- `rebuild` 在 10k 节点 debug 构建约 97s（仅记录未优化）；`near_duplicates` 为全表扫描（10k 内可接受）。
- 真实浏览器长跑下 `kill -9` 进程级混沌未做（`servo-core` 侧 `chaos-suite` 已覆盖 SHM/轮换/驱逐/抢占/CRC 场景）。
- `cargo fmt --all -- --check` 0 差异、`cargo clippy --workspace --all-targets` 0 警告；CI 已加 `cargo fmt --check` 步骤。

## 更新日志

见 [CHANGELOG.md](CHANGELOG.md)。

## 参考与致谢

- 架构图（Spool → CAS → 偏序图 → FTS5 → MCP）：[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)。
- 致谢：[jieba-rs](https://github.com/messense/jieba-rs)（中文分词）、[SQLite FTS5](https://www.sqlite.org/fts5.html)（全文检索）、[rusqlite](https://github.com/rusqlite/rusqlite)、[serde](https://serde.rs/)。

## 许可证

[MIT](LICENSE) © 2026 Human-AI Co-Driving Browser。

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
