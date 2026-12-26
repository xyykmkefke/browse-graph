# browse-graph · 工作文件夹

> **项目三**：本地优先因果浏览图谱与开放格式记忆引擎
> **状态**：已立项（v3.4）·　**不依赖 Gate 0，可与 Gate 0 并行开工**
> **立项书**：[立项说明书.md](立项说明书.md)　|　总书：[co-driving-browser/00-总书/个人人机共驾浏览器集群-立项总书-v3.4.md](https://github.com/xyykmkefke/co-driving-browser/blob/main/00-总书/个人人机共驾浏览器集群-立项总书-v3.4.md)

- **交付形态**：后台守护进程 `browse-graphd` + CLI `bg-cli` + 只读 MCP Server `browse-graph-mcp`
- **数据边界**：纯本地 `0700` 目录；零反向控制；只通过原子重命名写 `spool/ack/<stream_id>.ack`

## 目录约定（可先创建）

```text
crates/graph-ledger/   # Spool 消费者 / CRC32 / 原子 Ack / ledger.jsonl
crates/graph-dag/      # 偏序无环建图（VisitNode / RedactedNode / EdgeType / ProvenanceLog）
crates/graph-cas/      # URL 规范化 / SHA-256 + text_simhash / CAS / 墓碑 GC
crates/graph-index/    # jieba-rs + 代码分词 → SQLite FTS5 / 递归 CTE / 灾备重建
crates/graph-mcp/      # 只读 MCP（域级 ACL / 审计 / 防注入定界标签 / 截断）
bin/browse-graphd/     # 守护进程
bin/bg-cli/            # 命令行（检索 / 导出 / 灾备）
```

## 下一步

1. **Gate 1 第 2 项**（与 Gate 0 并行）：吃一份**合成 Spool 样本**，做「Spool 消费者 → `ledger.jsonl` → `bg-cli` 查询」最小原型；再上双哈希 CAS、`PURGE_TOMBSTONE`、偏序无环建图。
2. **Gate 2 第 2 项**：`jieba-rs` 双模分词 + FTS5 检索（`p50 < 15ms` / `p95 < 30ms`）、认证级域 ACL 与防注入读面、删库后全量灾备重建。
3. **Gate 3**：混沌回归（Spool 中断、`GAP_MARKER`）。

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
