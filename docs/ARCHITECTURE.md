# browse-graph 架构（ARCHITECTURE）

> 项目三 · 本地优先因果浏览图谱与开放格式记忆引擎（SQLite FTS5 + 只读 MCP）

## 数据流

```mermaid
flowchart LR
  subgraph Src["Spool（契约四）"]
    SP["spool/<stream>.jsonl<br/>Envelope + CRC32"]
    ACK["spool/ack/<stream>.ack<br/>原子重命名"]
  end

  subgraph Ingest["消费管线"]
    LED["crates/graph-ledger<br/>CRC 校验 · 坏行跳过 · 水位兜底幂等重放"]
    DAG["crates/graph-dag<br/>VisitNode / RedactedNode / EdgeType / ProvenanceLog"]
    CAS["crates/graph-cas<br/>URL 规范化 · SHA-256 CAS · text_simhash · 墓碑 GC"]
    IDX["crates/graph-index<br/>jieba-rs 双模分词 → FTS5 unicode61/trigram/LIKE<br/>递归 CTE · rebuild · near_duplicates"]
    ING["crates/graph-ingest<br/>Spool → ledger/CAS/index 统一管线"]
  end

  subgraph Out["出口"]
    CLI["bin/bg-cli<br/>ingest / search / branch / gaps / stats / rebuild / tail<br/>dups / export / verify / bench"]
    DAEMON["bin/browse-graphd<br/>轮询 Spool → ingest → 原子 ack"]
    MCP["crates/graph-mcp<br/>只读 MCP：search_graph / get_causal_branch / read_snapshot<br/>list_gaps / graph_stats（令牌 + 域 ACL + 审计 + 防注入）"]
  end

  subgraph Disk["本地存储（0700）"]
    LEDGER["ledger.jsonl"]
    CASDIR["cas/sha256/<前2>/<hash>"]
    DB["index.sqlite（FTS5）"]
  end

  SP --> LED --> ING
  ING --> DAG --> LEDGER
  ING --> CAS --> CASDIR
  ING --> IDX --> DB
  LED --> ACK
  ING --> DAEMON
  DB --> CLI
  LEDGER --> CLI
  DB --> MCP
```

## 写入与读取路径

```mermaid
sequenceDiagram
  participant W as servo-core SpoolWriter
  participant D as browse-graphd / bg-cli
  participant L as graph-ledger
  participant C as graph-cas
  participant I as graph-index
  participant A as graph-mcp（只读）
  W->>L: spool/<stream>.jsonl（Envelope + CRC32）
  D->>L: 读取新行，校验 CRC
  L-->>D: 坏行跳过；CRC 失败不越过 ack
  D->>C: 写 CAS（sha256）+ 计算 text_simhash
  D->>I: 写 ledger.jsonl + index.sqlite（事务）
  D->>L: 原子重命名 spool/ack/<stream>.ack
  A->>I: search_graph / get_causal_branch（令牌 + 域 ACL）
  A->>I: list_gaps / graph_stats
```

## 关键设计点

- **本地优先与只读 MCP**：数据在 `0700` 目录；MCP 只有 5 个只读工具；令牌认证 + 域级 ACL + 审计 + 防注入定界/截断。
- **幂等与可恢复**：坏行跳过、CRC 失败不越过 ack、`producer_epoch` 回退保护、`GAP_MARKER` 缺口记录；`bg-cli verify` 校验 `missing_cas/orphan_edges/redacted_leaks/purged_leaks/ledger_seq_mismatch`。
- **检索性能**：10,000 节点 / 9,999 边 `p50=9.184ms` / `p95=10.549ms`；`bg-cli bench` WSL2 复跑 `p50 10.813ms / p95 13.281ms` PASS。
- **开放格式导出**：`bg-cli export --out <dir>` 输出 Markdown / JSONL / `manifest.json`（`format=browse-graph-export-v1`）。
- **验证入口**：`docs/gate2-探针清单.md`（Gate 2 第 2 项）、`docs/gate3-探针清单.md`（T1–T8）、`docs/e2e-run.txt`、`docs/gate2-run.txt`。
