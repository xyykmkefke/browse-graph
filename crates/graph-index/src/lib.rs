//! graph-index — SQLite FTS5 索引 + 递归 CTE 图查询 + 全量灾备重建。
//!
//! 表：`nodes` / `edges`（child→parent 因果边）/ `gaps` / `provenance` / `fts`（unicode61，预分词）/ `fts_tri`（trigram 兜底）。
//! 双模混合分词（总书 2.5）：中文连续段交 `jieba-rs` 分词，非中文标识符按驼峰与符号边界（`_`、`::`、`/`、`.`、`-`）拆分并保留完整原词；
//! 正文**入库前**由 [`tokenize`] 预分词后写入 `unicode61` FTS5，检索侧用同一个 [`tokenize`] 把 query 变成同样的 token 串；
//! 无命中时依次回退 `trigram` FTS5 与 `LIKE`。

use std::collections::HashSet;
use std::error::Error;
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

use graph_cas::Cas;
use graph_dag::{
    EdgeRecord, GapMarkerRecord, LedgerRecord, ProvenanceRecord, VisitRecord,
};
use jieba_rs::Jieba;
use rusqlite::{params, Connection, OptionalExtension};

/// 全局 `jieba-rs` 实例（词典只加载一次）。
static JIEBA: LazyLock<Jieba> = LazyLock::new(Jieba::new);

pub const INDEX_FILE: &str = "index.sqlite";
pub const LEDGER_FILE: &str = "ledger.jsonl";

// ---------------------------------------------------------------------------
// 打开 / schema
// ---------------------------------------------------------------------------

pub fn open(root: &Path) -> rusqlite::Result<Connection> {
    let _ = std::fs::create_dir_all(root);
    let conn = Connection::open(root.join(INDEX_FILE))?;
    let _ = conn.pragma_update(None, "journal_mode", "WAL");
    ensure_schema(&conn)?;
    Ok(conn)
}

pub fn ensure_schema(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS nodes (
            node_id TEXT PRIMARY KEY,
            stream_id TEXT NOT NULL,
            producer_epoch INTEGER NOT NULL,
            event_seq INTEGER NOT NULL,
            url TEXT NOT NULL,
            canonical_url TEXT NOT NULL,
            title TEXT NOT NULL DEFAULT '',
            text_hash TEXT,
            semantic_hash TEXT,
            text_simhash INTEGER,
            actor TEXT NOT NULL DEFAULT '',
            lease_epoch INTEGER NOT NULL DEFAULT 0,
            redacted INTEGER NOT NULL DEFAULT 0,
            purged INTEGER NOT NULL DEFAULT 0,
            body_snippet TEXT NOT NULL DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS edges (
            child TEXT NOT NULL,
            parent TEXT NOT NULL,
            edge_type TEXT NOT NULL,
            PRIMARY KEY (child, parent, edge_type)
        );
        CREATE TABLE IF NOT EXISTS gaps (
            stream_id TEXT NOT NULL,
            producer_epoch INTEGER NOT NULL,
            from_seq INTEGER NOT NULL,
            to_seq INTEGER NOT NULL,
            PRIMARY KEY (stream_id, producer_epoch, from_seq, to_seq)
        );
        CREATE TABLE IF NOT EXISTS provenance (
            node_id TEXT NOT NULL,
            actor TEXT NOT NULL,
            action TEXT NOT NULL,
            lease_epoch INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS stream_watermarks (
            stream_id TEXT PRIMARY KEY,
            producer_epoch INTEGER NOT NULL,
            event_seq INTEGER NOT NULL
        );
        CREATE VIRTUAL TABLE IF NOT EXISTS fts USING fts5(
            node_id UNINDEXED, url, title, body,
            tokenize = 'unicode61 remove_diacritics 2'
        );
        CREATE VIRTUAL TABLE IF NOT EXISTS fts_tri USING fts5(
            node_id UNINDEXED, url, title, body,
            tokenize = 'trigram'
        );
        "#,
    )?;
    // 旧库迁移：补 text_simhash 列（近重复聚类指纹）
    let has_simhash: bool = conn
        .prepare("PRAGMA table_info(nodes)")?
        .query_map([], |r| r.get::<_, String>(1))?
        .filter_map(Result::ok)
        .any(|name| name == "text_simhash");
    if !has_simhash {
        conn.execute("ALTER TABLE nodes ADD COLUMN text_simhash INTEGER", [])?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// meta：ledger_seq 水位
// ---------------------------------------------------------------------------

pub fn ledger_seq(conn: &Connection) -> rusqlite::Result<u64> {
    let v: Option<String> = conn
        .query_row("SELECT value FROM meta WHERE key='ledger_seq'", [], |r| r.get(0))
        .optional()?;
    Ok(v.and_then(|s| s.parse().ok()).unwrap_or(0))
}

pub fn set_ledger_seq(conn: &Connection, seq: u64) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO meta(key, value) VALUES('ledger_seq', ?1)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![seq.to_string()],
    )?;
    Ok(())
}

// ---------------------------------------------------------------------------
// 预分词（FTS5 用）
// ---------------------------------------------------------------------------

/// 中日韩表意文字 / 假名 / 谚文（按字二元组切）
fn is_cjk(c: char) -> bool {
    matches!(c as u32,
        0x3040..=0x30FF      // 假名
        | 0x3400..=0x4DBF    // CJK 扩展 A
        | 0x4E00..=0x9FFF    // CJK 基本
        | 0xAC00..=0xD7AF    // 谚文
        | 0xF900..=0xFAFF    // 兼容表意
        | 0x20000..=0x2A6DF  // 扩展 B
    )
}

/// 双模混合分词（总书 2.5）：
/// - 中文连续段 → `jieba-rs` 精确模式分词（保留完整词，如「浏览器」「内核」）
/// - 非中文标识符 → 按符号边界（`_`、`::`、`/`、`.`、`-`）与驼峰拆分，并保留完整原词
/// - 全部小写
pub fn tokenize(s: &str) -> Vec<String> {
    fn flush_cjk(run: &mut String, out: &mut Vec<String>) {
        if run.is_empty() {
            return;
        }
        for tok in JIEBA.cut(run, false) {
            let w = tok.word.trim();
            if !w.is_empty() {
                out.push(w.to_lowercase());
            }
        }
        run.clear();
    }
    fn flush_word(word: &mut String, out: &mut Vec<String>) {
        if word.is_empty() {
            return;
        }
        let lower = word.to_lowercase();
        out.push(lower.clone());
        // 符号边界 + 驼峰拆分（保留完整原词）
        let mut parts: Vec<String> = Vec::new();
        let mut cur = String::new();
        let mut prev_lower = false;
        for ch in word.chars() {
            if matches!(ch, '_' | '-' | '/' | '.' | ':') {
                if !cur.is_empty() {
                    parts.push(std::mem::take(&mut cur));
                }
                prev_lower = false;
                continue;
            }
            if ch.is_ascii_uppercase() && prev_lower && !cur.is_empty() {
                parts.push(std::mem::take(&mut cur));
            }
            cur.push(ch);
            prev_lower = ch.is_ascii_lowercase() || ch.is_ascii_digit();
        }
        if !cur.is_empty() {
            parts.push(cur);
        }
        if parts.len() > 1 {
            for p in parts {
                let p = p.to_lowercase();
                if p != lower && !out.contains(&p) {
                    out.push(p);
                }
            }
        }
        word.clear();
    }

    let mut out: Vec<String> = Vec::new();
    let mut word = String::new();
    let mut cjk = String::new();

    for ch in s.chars() {
        if is_cjk(ch) {
            flush_word(&mut word, &mut out);
            cjk.push(ch);
        } else if ch.is_alphanumeric() || matches!(ch, '_' | '-' | '/' | '.' | ':') {
            flush_cjk(&mut cjk, &mut out);
            word.push(ch);
        } else {
            flush_word(&mut word, &mut out);
            flush_cjk(&mut cjk, &mut out);
        }
    }
    flush_word(&mut word, &mut out);
    flush_cjk(&mut cjk, &mut out);
    out
}

/// 把文本变成 FTS5 入库用的 token 串（空格连接）
pub fn fts_tokens(s: &str) -> String {
    tokenize(s).join(" ")
}

// ---------------------------------------------------------------------------
// 写：五类账本记录
// ---------------------------------------------------------------------------

pub fn insert_visit(
    conn: &Connection,
    v: &VisitRecord,
    body_text: Option<&str>,
) -> rusqlite::Result<()> {
    let snippet: String = body_text
        .map(|t| t.chars().take(120).collect::<String>())
        .unwrap_or_default();
    // 只有已存在的节点才需要先删旧 FTS 条目（FTS5 的 node_id 是 UNINDEXED，DELETE 会全表扫）
    let existed: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM nodes WHERE node_id = ?1)",
        params![v.node_id],
        |r| r.get(0),
    )?;
    if existed {
        conn.execute("DELETE FROM fts WHERE node_id = ?1", params![v.node_id])?;
        conn.execute("DELETE FROM fts_tri WHERE node_id = ?1", params![v.node_id])?;
    }
    let simhash: Option<i64> = body_text
        .filter(|t| !t.trim().is_empty())
        .map(|t| graph_cas::simhash64(t) as i64);
    conn.execute(
        "INSERT OR REPLACE INTO nodes
            (node_id, stream_id, producer_epoch, event_seq, url, canonical_url, title,
             text_hash, semantic_hash, text_simhash, actor, lease_epoch, redacted, body_snippet)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
        params![
            v.node_id,
            v.stream_id,
            v.producer_epoch as i64,
            v.event_seq as i64,
            v.url,
            v.canonical_url,
            v.title,
            v.text_hash,
            v.semantic_hash,
            simhash,
            v.actor,
            v.lease_epoch as i64,
            if v.redacted { 1 } else { 0 },
            snippet,
        ],
    )?;

    conn.execute(
        "INSERT INTO fts(node_id, url, title, body) VALUES (?1, ?2, ?3, ?4)",
        params![
            v.node_id,
            fts_tokens(&v.canonical_url),
            fts_tokens(&v.title),
            fts_tokens(body_text.unwrap_or("")),
        ],
    )?;
    conn.execute(
        "INSERT INTO fts_tri(node_id, url, title, body) VALUES (?1, ?2, ?3, ?4)",
        params![
            v.node_id,
            v.canonical_url,
            v.title,
            body_text.unwrap_or(""),
        ],
    )?;
    Ok(())
}

pub fn insert_edge(conn: &Connection, e: &EdgeRecord) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO edges(child, parent, edge_type) VALUES (?1, ?2, ?3)",
        params![e.from, e.to, e.edge_type],
    )?;
    Ok(())
}

pub fn insert_gap(conn: &Connection, g: &GapMarkerRecord) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO gaps(stream_id, producer_epoch, from_seq, to_seq) VALUES (?1,?2,?3,?4)",
        params![
            g.stream_id,
            g.producer_epoch as i64,
            g.from_seq as i64,
            g.to_seq as i64
        ],
    )?;
    Ok(())
}

pub fn insert_provenance(conn: &Connection, p: &ProvenanceRecord) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO provenance(node_id, actor, action, lease_epoch) VALUES (?1,?2,?3,?4)",
        params![p.node_id, p.actor, p.action, p.lease_epoch as i64],
    )?;
    Ok(())
}

pub fn mark_purged(conn: &Connection, node_id: &str) -> rusqlite::Result<usize> {
    let n = conn.execute(
        "UPDATE nodes SET purged = 1, body_snippet = '' WHERE node_id = ?1",
        params![node_id],
    )?;
    // 正文块已被抹除：把它的全文检索条目也删掉（标题/URL 还在 nodes 表里）
    conn.execute("DELETE FROM fts WHERE node_id = ?1", params![node_id])?;
    conn.execute("DELETE FROM fts_tri WHERE node_id = ?1", params![node_id])?;
    Ok(n)
}

// ---------------------------------------------------------------------------
// 读：检索 / 染色 / 谱系
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct Hit {
    pub node_id: String,
    pub url: String,
    pub title: String,
    pub snippet: String,
}

/// 从 URL 取小写主机名（域级 ACL 用）。
pub fn domain_of(url: &str) -> Option<String> {
    let rest = url.split_once("://").map(|(_, r)| r).unwrap_or(url);
    let host = rest.split(['/', '?', '#']).next()?;
    let host = host.rsplit('@').next()?;
    let host = host.split(':').next()?;
    if host.is_empty() {
        None
    } else {
        Some(host.to_ascii_lowercase())
    }
}

/// 域级 ACL：`allowed` 为 `None` 表示不限制；否则只保留主机名在集合内的命中。
pub fn domain_allowed(url: &str, allowed: Option<&HashSet<String>>) -> bool {
    match allowed {
        None => true,
        Some(set) => domain_of(url).is_some_and(|d| set.contains(&d)),
    }
}

fn collect_hits(
    stmt: &mut rusqlite::Statement<'_>,
    params: impl rusqlite::Params,
) -> rusqlite::Result<Vec<Hit>> {
    let rows = stmt.query_map(params, |r| {
        Ok(Hit {
            node_id: r.get(0)?,
            url: r.get(1)?,
            title: r.get(2)?,
            snippet: r.get(3)?,
        })
    })?;
    rows.collect()
}

/// 双模检索：FTS5 `unicode61`（预分词）→ `trigram` 子串兜底 → `LIKE` 兜底。
/// `allowed` 为域级 ACL（`None` = 不限制）。
pub fn search(conn: &Connection, query: &str, limit: usize) -> rusqlite::Result<Vec<Hit>> {
    search_with_acl(conn, query, limit, None)
}

pub fn search_with_acl(
    conn: &Connection,
    query: &str,
    limit: usize,
    allowed: Option<&HashSet<String>>,
) -> rusqlite::Result<Vec<Hit>> {
    let trimmed = query.trim();
    if trimmed.is_empty() {
        return Ok(vec![]);
    }
    // 域级 ACL 在 SQL 之后过滤：先多取一些候选，再按 ACL 过滤并截断到 limit
    let fetch_limit = if allowed.is_some() {
        limit.saturating_mul(20).max(200)
    } else {
        limit
    };
    let toks = tokenize(trimmed);
    let mut hits: Vec<Hit> = Vec::new();
    if !toks.is_empty() {
        let q = toks.join(" ");
        let mut stmt = conn.prepare(
            "SELECT n.node_id, n.url, n.title, n.body_snippet
             FROM fts JOIN nodes n ON n.node_id = fts.node_id
             WHERE fts MATCH ?1 ORDER BY rank LIMIT ?2",
        )?;
        hits = collect_hits(&mut stmt, params![q, fetch_limit as i64])?;
    }
    if hits.is_empty() && trimmed.chars().count() >= 3 {
        // trigram 子串兜底（把 query 作为短语匹配）
        let phrase = format!("\"{}\"", trimmed.replace('"', "\"\""));
        let mut stmt = conn.prepare(
            "SELECT n.node_id, n.url, n.title, n.body_snippet
             FROM fts_tri JOIN nodes n ON n.node_id = fts_tri.node_id
             WHERE fts_tri MATCH ?1 ORDER BY rank LIMIT ?2",
        )?;
        hits = collect_hits(&mut stmt, params![phrase, fetch_limit as i64])?;
    }
    if hits.is_empty() {
        // LIKE 兜底（短 query / 特殊符号）
        let pat = format!("%{}%", trimmed.replace('%', "\\%").replace('_', "\\_"));
        let mut stmt = conn.prepare(
            "SELECT node_id, url, title, body_snippet FROM nodes
             WHERE title LIKE ?1 ESCAPE '\\' OR body_snippet LIKE ?1 ESCAPE '\\' OR url LIKE ?1 ESCAPE '\\'
             LIMIT ?2",
        )?;
        hits = collect_hits(&mut stmt, params![pat, fetch_limit as i64])?;
    }
    if let Some(allowed) = allowed {
        hits.retain(|h| domain_allowed(&h.url, Some(allowed)));
        hits.truncate(limit);
    }
    Ok(hits)
}

/// 节点元数据（MCP `read_snapshot` / `get_causal_branch` 用）。
#[derive(Debug, Clone)]
pub struct NodeInfo {
    pub node_id: String,
    pub url: String,
    pub canonical_url: String,
    pub title: String,
    pub text_hash: Option<String>,
    pub actor: String,
    pub lease_epoch: u64,
    pub redacted: bool,
    pub purged: bool,
    pub body_snippet: String,
}

pub fn node(conn: &Connection, node_id: &str) -> rusqlite::Result<Option<NodeInfo>> {
    conn.query_row(
        "SELECT node_id, url, canonical_url, title, text_hash, actor, lease_epoch, redacted, purged, body_snippet
         FROM nodes WHERE node_id = ?1",
        params![node_id],
        |r| {
            Ok(NodeInfo {
                node_id: r.get(0)?,
                url: r.get(1)?,
                canonical_url: r.get(2)?,
                title: r.get(3)?,
                text_hash: r.get(4)?,
                actor: r.get(5)?,
                lease_epoch: r.get::<_, i64>(6)? as u64,
                redacted: r.get::<_, i64>(7)? != 0,
                purged: r.get::<_, i64>(8)? != 0,
                body_snippet: r.get(9)?,
            })
        },
    )
    .optional()
}

/// 某节点的因果边：`(child, parent, edge_type)`，包含入边与出边。
pub fn edges_for(conn: &Connection, node_id: &str) -> rusqlite::Result<Vec<(String, String, String)>> {
    let mut stmt = conn.prepare(
        "SELECT child, parent, edge_type FROM edges WHERE child = ?1 OR parent = ?1 ORDER BY child, parent",
    )?;
    let rows = stmt.query_map(params![node_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    rows.collect()
}

/// 祖先（沿 child→parent 上溯）；返回 `(node_id, depth)`，depth≥1
pub fn ancestors(conn: &Connection, node_id: &str) -> rusqlite::Result<Vec<(String, i64)>> {
    let mut stmt = conn.prepare(
        "WITH RECURSIVE anc(id, depth) AS (
             SELECT ?1, 0
             UNION
             SELECT e.parent, anc.depth + 1 FROM edges e JOIN anc ON e.child = anc.id
         )
         SELECT id, depth FROM anc WHERE depth > 0 ORDER BY depth, id",
    )?;
    let rows = stmt.query_map(params![node_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
    rows.collect()
}

/// 后代（沿 parent→child 下行）；返回 `(node_id, depth)`，depth≥1
pub fn descendants(conn: &Connection, node_id: &str) -> rusqlite::Result<Vec<(String, i64)>> {
    let mut stmt = conn.prepare(
        "WITH RECURSIVE dsc(id, depth) AS (
             SELECT ?1, 0
             UNION
             SELECT e.child, dsc.depth + 1 FROM edges e JOIN dsc ON e.parent = dsc.id
         )
         SELECT id, depth FROM dsc WHERE depth > 0 ORDER BY depth, id",
    )?;
    let rows = stmt.query_map(params![node_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
    rows.collect()
}

pub fn gaps(conn: &Connection) -> rusqlite::Result<Vec<(String, i64, i64, i64)>> {
    let mut stmt = conn.prepare(
        "SELECT stream_id, producer_epoch, from_seq, to_seq FROM gaps ORDER BY stream_id, from_seq",
    )?;
    let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
    rows.collect()
}

/// 每个 stream 已消费事件的最高偏序水位 `(producer_epoch, event_seq)`（幂等重放用）。
pub fn stream_watermark(conn: &Connection, stream_id: &str) -> rusqlite::Result<Option<(u64, u64)>> {
    conn.query_row(
        "SELECT producer_epoch, event_seq FROM stream_watermarks WHERE stream_id = ?1",
        [stream_id],
        |r| {
            let e: i64 = r.get(0)?;
            let s: i64 = r.get(1)?;
            Ok(((e as u64), (s as u64)))
        },
    )
    .optional()
}

/// 单调推进某 stream 的消费水位（只增不减）。
pub fn set_stream_watermark(
    conn: &Connection,
    stream_id: &str,
    producer_epoch: u64,
    event_seq: u64,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO stream_watermarks (stream_id, producer_epoch, event_seq) VALUES (?1, ?2, ?3)
         ON CONFLICT(stream_id) DO UPDATE SET
            producer_epoch = excluded.producer_epoch,
            event_seq = excluded.event_seq
         WHERE excluded.producer_epoch > stream_watermarks.producer_epoch
            OR (excluded.producer_epoch = stream_watermarks.producer_epoch
                AND excluded.event_seq > stream_watermarks.event_seq)",
        params![stream_id, producer_epoch as i64, event_seq as i64],
    )?;
    Ok(())
}

/// 近重复聚类：返回与 `node_id` 的 SimHash 汉明距离 ≤ `max_distance` 的其它节点
/// （按距离升序、node_id 升序；跳过自身、已抹除节点与无文本指纹节点）。
pub fn near_duplicates(
    conn: &Connection,
    node_id: &str,
    max_distance: u32,
) -> rusqlite::Result<Vec<(String, u32)>> {
    let target: Option<i64> = conn
        .query_row(
            "SELECT text_simhash FROM nodes WHERE node_id = ?1",
            params![node_id],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    let Some(target) = target else {
        return Ok(Vec::new());
    };
    let target = target as u64;
    let mut stmt = conn.prepare(
        "SELECT node_id, text_simhash FROM nodes
         WHERE node_id <> ?1 AND purged = 0 AND text_simhash IS NOT NULL",
    )?;
    let rows = stmt.query_map(params![node_id], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? as u64))
    })?;
    let mut out: Vec<(String, u32)> = Vec::new();
    for row in rows {
        let (id, h) = row?;
        let d = graph_cas::hamming_distance(target, h);
        if d <= max_distance {
            out.push((id, d));
        }
    }
    out.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    Ok(out)
}

pub fn stats(conn: &Connection) -> rusqlite::Result<(i64, i64, i64, i64, i64)> {
    let n: i64 = conn.query_row("SELECT COUNT(*) FROM nodes", [], |r| r.get(0))?;
    let e: i64 = conn.query_row("SELECT COUNT(*) FROM edges", [], |r| r.get(0))?;
    let g: i64 = conn.query_row("SELECT COUNT(*) FROM gaps", [], |r| r.get(0))?;
    let p: i64 = conn.query_row("SELECT COUNT(*) FROM provenance", [], |r| r.get(0))?;
    let x: i64 = conn.query_row("SELECT COUNT(*) FROM nodes WHERE purged=1", [], |r| r.get(0))?;
    Ok((n, e, g, p, x))
}

// ---------------------------------------------------------------------------
// 灾备重建：删掉 index.sqlite，从 ledger.jsonl + CAS 全量重建
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
pub struct RebuildReport {
    pub records: usize,
    pub nodes: usize,
    pub edges: usize,
    pub gaps: usize,
    pub provenance: usize,
    pub purged: usize,
    pub missing_cas: usize,
}

pub fn rebuild(root: &Path) -> Result<(Connection, RebuildReport), Box<dyn Error>> {
    for suffix in ["", "-wal", "-shm"] {
        let _ = fs::remove_file(root.join(format!("{INDEX_FILE}{suffix}")));
    }
    let conn = open(root)?;
    let cas = Cas::new(root);
    let mut rep = RebuildReport::default();

    let ledger_path = root.join(LEDGER_FILE);
    if ledger_path.is_file() {
        let text = fs::read_to_string(&ledger_path)?;
        let mut recs: Vec<LedgerRecord> = Vec::new();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            recs.push(serde_json::from_str(line)?);
        }
        // 预扫：被 PURGE_TOMBSTONE 点名的节点 —— 它的 CAS 块本来就已经被抹掉，
        // 重建时对它「缺块」是预期行为，不计入 missing_cas。
        let purged: std::collections::HashSet<String> = recs
            .iter()
            .filter_map(|r| match r {
                LedgerRecord::PurgeTombstone(p) => Some(p.node_id.clone()),
                _ => None,
            })
            .collect();

        // 全量重建在一个事务里完成（否则 10k 节点逐条 autocommit 会非常慢）
        conn.execute_batch("BEGIN")?;
        for rec in &recs {
            rep.records += 1;
            match rec {
                LedgerRecord::Visit(v) => {
                    let body = if v.redacted || purged.contains(&v.node_id) {
                        None
                    } else {
                        match &v.text_hash {
                            Some(h) => match cas.get_string(h)? {
                                Some(t) => Some(t),
                                None => {
                                    rep.missing_cas += 1;
                                    None
                                },
                            },
                            None => None,
                        }
                    };
                    insert_visit(&conn, v, body.as_deref())?;
                    set_stream_watermark(&conn, &v.stream_id, v.producer_epoch, v.event_seq)?;
                    rep.nodes += 1;
                },
                LedgerRecord::Edge(e) => {
                    insert_edge(&conn, e)?;
                    rep.edges += 1;
                },
                LedgerRecord::GapMarker(g) => {
                    insert_gap(&conn, g)?;
                    rep.gaps += 1;
                },
                LedgerRecord::Provenance(p) => {
                    insert_provenance(&conn, p)?;
                    rep.provenance += 1;
                },
                LedgerRecord::PurgeTombstone(p) => {
                    mark_purged(&conn, &p.node_id)?;
                    rep.purged += 1;
                },
            }
            set_ledger_seq(&conn, rec.ledger_seq())?;
        }
        conn.execute_batch("COMMIT")?;
    }
    Ok((conn, rep))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokenize_mixed() {
        // 中文连续段交 jieba-rs 分词
        let t = tokenize("Servo 浏览器");
        assert!(t.contains(&"servo".to_string()));
        assert!(t.contains(&"浏览器".to_string()), "jieba should keep 浏览器: {t:?}");
        // 中文词 + 技术词混合
        let t = tokenize("浏览器内核渲染");
        assert!(t.contains(&"浏览器".to_string()), "{t:?}");
        assert!(t.contains(&"内核".to_string()), "{t:?}");
        // 驼峰拆分并保留完整原词
        let t = tokenize("OffscreenRenderingContext");
        assert!(t.contains(&"offscreenrenderingcontext".to_string()), "{t:?}");
        assert!(t.contains(&"rendering".to_string()), "{t:?}");
        assert!(t.contains(&"context".to_string()), "{t:?}");
        // 符号边界（_、::）拆分并保留完整原词
        let t = tokenize("servo_constellation::sandboxing");
        assert!(t.contains(&"servo_constellation::sandboxing".to_string()), "{t:?}");
        assert!(t.contains(&"constellation".to_string()), "{t:?}");
        assert!(t.contains(&"sandboxing".to_string()), "{t:?}");
    }

    #[test]
    fn domain_helpers() {
        assert_eq!(domain_of("https://Docs.RS/std?x=1"), Some("docs.rs".to_string()));
        assert_eq!(domain_of("https://user@bank.example:8443/a"), Some("bank.example".to_string()));
        assert_eq!(domain_of(""), None);
        let allowed: HashSet<String> = ["docs.rs".to_string()].into_iter().collect();
        assert!(domain_allowed("https://docs.rs/a", Some(&allowed)));
        assert!(!domain_allowed("https://bank.example/a", Some(&allowed)));
        assert!(domain_allowed("https://bank.example/a", None));
    }

    #[test]
    fn search_fallbacks_and_acl() {
        let dir = std::env::temp_dir().join(format!("graph_index_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let conn = open(&dir).unwrap();
        let v = |id: &str, url: &str, title: &str| VisitRecord {
            ledger_seq: 1,
            node_id: id.into(),
            stream_id: "s".into(),
            producer_epoch: 1,
            event_seq: 1,
            url: url.into(),
            canonical_url: url.into(),
            title: title.into(),
            text_hash: None,
            semantic_hash: None,
            actor: "human".into(),
            lease_epoch: 1,
            redacted: false,
        };
        insert_visit(&conn, &v("n1", "https://docs.rs/servo", "Servo 渲染管线"), Some("OffscreenRenderingContext 浏览器内核")).unwrap();
        insert_visit(&conn, &v("n2", "https://bank.example/p", "私密页面"), Some("账户余额")).unwrap();

        // FTS5 预分词命中
        let hits = search(&conn, "浏览器", 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].node_id, "n1");
        // trigram 子串兜底（query 不在 jieba 词表里，但作为子串存在）
        let hits = search(&conn, "RenderingContext", 10).unwrap();
        assert!(hits.iter().any(|h| h.node_id == "n1"), "{hits:?}");
        // LIKE 兜底（2 字符短 query，trigram 不适用）
        let hits = search(&conn, "余额", 10).unwrap();
        assert!(hits.iter().any(|h| h.node_id == "n2"), "{hits:?}");
        // 域级 ACL 过滤
        let allowed: HashSet<String> = ["docs.rs".to_string()].into_iter().collect();
        let hits = search_with_acl(&conn, "浏览器", 10, Some(&allowed)).unwrap();
        assert_eq!(hits.len(), 1);
        let hits = search_with_acl(&conn, "余额", 10, Some(&allowed)).unwrap();
        assert!(hits.is_empty());
        // 节点元数据与边
        let n = node(&conn, "n1").unwrap().unwrap();
        assert_eq!(n.title, "Servo 渲染管线");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn near_duplicates_clusters_similar_text() {
        let dir = std::env::temp_dir().join(format!("graph_index_dups_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let conn = open(&dir).unwrap();
        let v = |id: &str, url: &str, title: &str| VisitRecord {
            ledger_seq: 1,
            node_id: id.into(),
            stream_id: "s".into(),
            producer_epoch: 1,
            event_seq: 1,
            url: url.into(),
            canonical_url: url.into(),
            title: title.into(),
            text_hash: None,
            semantic_hash: None,
            actor: "human".into(),
            lease_epoch: 1,
            redacted: false,
        };
        let body = "Servo 渲染管线与浏览器内核的沙箱隔离说明：OffscreenRenderingContext 在管线中负责渲染。";
        insert_visit(&conn, &v("a", "https://docs.rs/a", "渲染管线"), Some(body)).unwrap();
        insert_visit(&conn, &v("b", "https://docs.rs/b", "渲染管线（转载）"), Some(&format!("{body}！"))).unwrap();
        insert_visit(&conn, &v("c", "https://docs.rs/c", "天气"), Some("完全不同的内容：今天天气不错，适合去公园散步。")).unwrap();
        insert_visit(&conn, &v("d", "https://docs.rs/d", "空"), None).unwrap();

        let dups = near_duplicates(&conn, "a", 3).unwrap();
        assert!(dups.iter().any(|(id, _)| id == "b"), "{dups:?}");
        assert!(!dups.iter().any(|(id, _)| id == "c"), "{dups:?}");
        assert!(!dups.iter().any(|(id, _)| id == "a"), "{dups:?}");
        assert!(!dups.iter().any(|(id, _)| id == "d"), "{dups:?}");
        // 无文本指纹的节点没有近重复
        assert!(near_duplicates(&conn, "d", 64).unwrap().is_empty());
        // 不存在的节点
        assert!(near_duplicates(&conn, "missing", 3).unwrap().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }
}