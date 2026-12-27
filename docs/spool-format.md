# Spool 事件格式（browse-graph 的输入契约）

> 对齐总书 **契约四**（Spool 的 Ack 门控保留与缺口标记）与**第四部分 2.2**（幂等事件摄取）。
> `servo-core` 侧尚未开写 Spool 写入器 —— 这份是在 browse-graph 这边先定下来的最小格式，供两边后续对齐。

## 目录

```text
<spool>/
  <stream_id>/<first_event_seq, 10 位补零>.jsonl   # 段文件；一行一个 Envelope
  ack/<stream_id>.ack                               # 消费水位（browse-graph 写的，原子重命名）
```

- `stream_id`：一个写者（一个会话 / 一个 Worker 的脱敏事件流）。
- 段文件名 = 该段第一条事件的 `event_seq`（补零到 10 位）。段内按键升序。
- `ack/<stream_id>.ack` 内容（一行 JSON）：`{"stream_id":"…","producer_epoch":2,"event_seq":7}`
  —— 表示 `(producer_epoch, event_seq)` 及之前的都已持久化消费。
  写法：先写 `*.ack.tmp` → `fsync` → `rename`（原子）。
- 未 Ack 的段永久保留；只有紧急磁盘配额时才 FIFO 回收，并在流头写入 `gap_marker` 事件（见下）。

## Envelope（一行）

```json
{"stream_id":"wv-7d1","producer_epoch":2,"event_seq":1,"kind":"visit","crc32":"179e6f49","body":{…}}
```

| 字段 | 含义 |
| --- | --- |
| `stream_id` | 流 id |
| `producer_epoch` | 写者重启一次就 +1；和 `event_seq` 组成**偏序键** `(producer_epoch, event_seq)` |
| `event_seq` | 流内严格递增的序号（从 1 起；有 GAP 时跳过被回收的号） |
| `kind` | `visit` / `redacted` / `edge` / `provenance` / `gap_marker` / `purge_tombstone` |
| `crc32` | **CRC-32(IEEE)**，对被校验的 `body` 的**规范序列化**取 8 位小写十六进制 |
| `body` | 事件体（见下） |

**规范序列化** = `json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False)` 的 UTF-8 字节
（Rust 侧 `serde_json::to_vec(&serde_json::Value)` 等价：键排序、无多余空格、非 ASCII 原样输出）。
生成样本：`samples/gen_spool.py`（同一套 canonical + zlib.crc32）。

## 六种 `kind` 的 `body`

### `visit` — VisitNode

```json
{"node_id":"n-wv1-0002","url":"https://servo.org/","title":"…","text":"…",
 "semantic_hash":"sha256:…","parent":"n-wv1-0001","edge_type":"LINK_CLICK",
 "actor":"human","lease_epoch":7}
```

- `node_id` 省略时由写者默认派生成 `n-{producer_epoch:04}-{event_seq:06}`（跨流可能撞，样本里都显式给）。
- `url` → `canonical_url` 由 browse-graph 侧规范化（去 `#`、scheme/host 小写、去 `utm_*` 等跟踪参数、余下 query 按 key 排序）——原 `url` 也进账本。
- `text` → `normalize_text`（空白折叠）→ `sha256` → 存 **CAS**（`cas/sha256/<前2位>/<hash>`），账本里只记 `text_hash`。
- `semantic_hash`：由写者算好传进来（语义树哈希）。
- `parent` + `edge_type`：产生一条因果边 `node → parent`（新 → 旧）；`edge_type` 缺省 `LINK_CLICK`。

### `redacted` — RedactedNode（no-archive）

```json
{"node_id":"n-wv1-0005","parent":"n-wv1-0002","edge_type":"LINK_CLICK"}
```

- **无载荷**：不写 url / title / text；账本里是 `redacted:true` 的 Visit 记录。只为了保持因果图连通（红节点派生出的子节点照常连通）。

### `edge`

```json
{"from":"n-wv1-0008","to":"n-wv1-0002","edge_type":"BACK_FORWARD"}
```

- `from` 是**新**节点，`to` 是**旧**节点。校验：两者都在账本里，且 `(from.epoch, from.seq) > (to.epoch, to.seq)`；
  不满足（例如反向）→ 拒绝（ingest 的 `edges_rejected` 计数 +1），不写账本。

### `provenance`

```json
{"node_id":"n-wv1-0002","actor":"human","action":"LINK_CLICK","lease_epoch":7}
```

### `gap_marker`（GAP_MARKER）

```json
{"from_seq":8,"to_seq":9}
```

- 被回收/丢失的 `event_seq` 区间 `[from_seq, to_seq]`（都在本流的这个 `producer_epoch` 里）。
  写者把它塞成一条正常事件；browse-graph 写进账本的 `gap_marker` 记录并建 `gaps` 表 —— **图谱写明的缺口，绝不静默**。

### `purge_tombstone`

```json
{"node_id":"n-wv1-0003"}
```

- 显式抹除：`nodes.purged=1`、删掉它的 FTS 行、**没有别的节点还引用同一 `text_hash` 时**删 CAS 块。
  账本里追加 `purge_tombstone` 记录（灾备重建时把对应节点置回 Purged）。

## 边类型（7 种）

`LINK_CLICK` · `FORM_SUBMIT` · `REDIRECT` · `SESSION_FORK` · `BACK_FORWARD` · `REOPEN_FROM_GRAPH` · `AGENT_FETCH`

## 无环规则（一句话）

因果边只允许 **新 → 旧**（按 `(producer_epoch, event_seq)` 偏序，不用挂钟时间），故结构上不可能成环。