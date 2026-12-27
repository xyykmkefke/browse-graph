//! graph-index — SQLite FTS5 索引 + 递归 CTE 图查询 + 全量灾备重建。
//!
//! 表：`nodes` / `edges`（child→parent 因果边）/ `gaps` / `provenance` / `fts5`。
//! FTS5 用的是 `unicode61` 分词器，正文**入库前**由 [`tokenize`] 预分词（中文按二元组、ASCII 按词 + 驼峰拆），
//! 所以检索侧也用同一个 [`tokenize`] 把 query 变成同样的 token 串。

use std::error::Error;
use std::fs;
use std::path::Path;

use graph_cas::Cas;
use graph_dag::{
    EdgeRecord, GapMarkerRecord, LedgerRecord, ProvenanceRecord, VisitRecord,
};
use rusqlite::{params, Connection, OptionalExtension};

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
        CREATE VIRTUAL TABLE IF NOT EXISTS fts USING fts5(
            node_id UNINDEXED, url, title, body,
            tokenize = 'unicode61 remove_diacritics 2'
        );
        "#,
    )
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

/// 统计：token 序列（小写；中文二元组；ASCII 词 + 驼峰拆分）
pub fn tokenize(s: &str) -> Vec<String> {
    fn flush_word(word: &mut String, out: &mut Vec<String>) {
        if word.is_empty() {
            return;
        }
        let lower = word.to_lowercase();
        out.push(lower.clone());
        // 驼峰拆分：只在含大写字母的 ASCII 词上做
        if word.chars().any(|c| c.is_ascii_uppercase()) {
            let mut cur = String::new();
            let mut parts: Vec<String> = Vec::new();
            for (i, ch) in word.chars().enumerate() {
                if ch.is_ascii_uppercase() && i > 0 && !cur.is_empty() {
                    parts.push(std::mem::take(&mut cur));
                }
                cur.push(ch);
            }
            if !cur.is_empty() {
                parts.push(cur);
            }
            if parts.len() > 1 {
                for p in parts {
                    out.push(p.to_lowercase());
                }
            }
        }
        word.clear();
    }
    fn flush_cjk(run: &mut Vec<char>, out: &mut Vec<String>) {
        if run.is_empty() {
            return;
        }
        if run.len() == 1 {
            out.push(run[0].to_string());
        } else {
            for w in run.windows(2) {
                let mut t = String::new();
                t.push(w[0]);
                t.push(w[1]);
                out.push(t);
            }
        }
        run.clear();
    }

    let mut out: Vec<String> = Vec::new();
    let mut word = String::new();
    let mut cjk: Vec<char> = Vec::new();

    for ch in s.chars() {
        if is_cjk(ch) {
            flush_word(&mut word, &mut out);
            cjk.push(ch);
        } else if ch.is_alphanumeric() {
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
    conn.execute(
        "INSERT OR REPLACE INTO nodes
            (node_id, stream_id, producer_epoch, event_seq, url, canonical_url, title,
             text_hash, semantic_hash, actor, lease_epoch, redacted, body_snippet)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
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
            v.actor,
            v.lease_epoch as i64,
            if v.redacted { 1 } else { 0 },
            snippet,
        ],
    )?;

    conn.execute("DELETE FROM fts WHERE node_id = ?1", params![v.node_id])?;
    conn.execute(
        "INSERT INTO fts(node_id, url, title, body) VALUES (?1, ?2, ?3, ?4)",
        params![
            v.node_id,
            fts_tokens(&v.canonical_url),
            fts_tokens(&v.title),
            fts_tokens(body_text.unwrap_or("")),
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

/// FTS5 检索（query 用同一个 tokenize → 空格连接 → 隐式 AND）
pub fn search(conn: &Connection, query: &str, limit: usize) -> rusqlite::Result<Vec<Hit>> {
    let toks = tokenize(query);
    if toks.is_empty() {
        return Ok(vec![]);
    }
    let q = toks.join(" ");
    let mut stmt = conn.prepare(
        "SELECT n.node_id, n.url, n.title, n.body_snippet
         FROM fts JOIN nodes n ON n.node_id = fts.node_id
         WHERE fts MATCH ?1 ORDER BY rank LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![q, limit as i64], |r| {
        Ok(Hit {
            node_id: r.get(0)?,
            url: r.get(1)?,
            title: r.get(2)?,
            snippet: r.get(3)?,
        })
    })?;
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
    }
    Ok((conn, rep))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokenize_mixed() {
        assert_eq!(tokenize("Servo 浏览器"), vec!["servo", "浏览", "览器"]); // CJK 连续段按二元组
        assert_eq!(tokenize("浏览器内核"), vec!["浏览", "览器", "器内", "内核"]);
        assert_eq!(tokenize("字"), vec!["字"]); // 单字 run → 单字
        assert!(tokenize("OffscreenRenderingContext").contains(&"rendering".to_string()));
    }
}