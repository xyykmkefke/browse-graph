//! graph-ingest — Spool → ledger.jsonl / CAS / index 的消费管线。
//!
//! 被 `bg-cli ingest` 与常驻守护进程 `browse-graphd` 共用：
//! 按 `(producer_epoch, event_seq)` 偏序消费每个 stream 的段文件，逐条校验 CRC，
//! 坏行计数跳过、CRC 失败处停止且不越过它写 ack（中断安全），已 ack 的事件幂等跳过。

use std::error::Error;
use std::fmt;
use std::fs;
use std::path::Path;

use graph_cas::{canonicalize_url, normalize_text, Cas};
use graph_dag::{
    causally_before, EdgeRecord, GapMarkerRecord, LedgerRecord, ProvenanceRecord, PurgeRecord,
    VisitRecord,
};
use graph_index as gidx;
use graph_ledger::{
    append_ledger_line, list_segments, list_streams, parse_envelope, read_ack, write_ack_atomic,
    Ack, Envelope,
};
use rusqlite::{Connection, OptionalExtension};

#[derive(Default, Debug, Clone)]
pub struct IngestStats {
    pub events: usize,
    pub acked_skipped: usize,
    pub crc_failures: usize,
    pub bad_lines: usize,
    pub visits: usize,
    pub redacted: usize,
    pub edges: usize,
    pub edges_rejected: usize,
    pub provenance: usize,
    pub gaps: usize,
    pub purged: usize,
    pub unknown_kind: usize,
    pub ledger_seq: u64,
}

impl fmt::Display for IngestStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "events={} visits={} redacted={} edges={} (rejected {}) provenance={} gaps={} purged={} \
             skipped_acked={} crc_fail={} bad_lines={} unknown_kind={} → ledger_seq={}",
            self.events,
            self.visits,
            self.redacted,
            self.edges,
            self.edges_rejected,
            self.provenance,
            self.gaps,
            self.purged,
            self.acked_skipped,
            self.crc_failures,
            self.bad_lines,
            self.unknown_kind,
            self.ledger_seq
        )
    }
}

fn append_record(ledger_path: &Path, rec: &LedgerRecord) -> Result<(), Box<dyn Error>> {
    let line = serde_json::to_string(rec)?;
    append_ledger_line(ledger_path, &line)?;
    Ok(())
}

fn node_order(conn: &Connection, node_id: &str) -> rusqlite::Result<Option<(u64, u64)>> {
    conn.query_row(
        "SELECT producer_epoch, event_seq FROM nodes WHERE node_id = ?1",
        [node_id],
        |r| {
            let e: i64 = r.get(0)?;
            let s: i64 = r.get(1)?;
            Ok(((e as u64), (s as u64)))
        },
    )
    .optional()
}

/// 加入一条因果边（`from` 新 → `to` 旧）。不满足偏序 / 端点不存在 → 拒绝并计数。
fn add_edge(
    conn: &Connection,
    ledger_path: &Path,
    seq: &mut u64,
    from: &str,
    to: &str,
    edge_type: &str,
    st: &mut IngestStats,
) -> Result<bool, Box<dyn Error>> {
    let from_order = node_order(conn, from)?;
    let to_order = node_order(conn, to)?;
    if let (Some(f), Some(t)) = (from_order, to_order) {
        if causally_before(t, f) {
            *seq += 1;
            let rec = EdgeRecord {
                ledger_seq: *seq,
                from: from.to_string(),
                to: to.to_string(),
                edge_type: edge_type.to_string(),
            };
            append_record(ledger_path, &LedgerRecord::Edge(rec.clone()))?;
            gidx::insert_edge(conn, &rec)?;
            st.edges += 1;
            return Ok(true);
        }
    }
    st.edges_rejected += 1;
    Ok(false)
}

fn handle_visit(
    conn: &Connection,
    cas: &Cas,
    ledger_path: &Path,
    e: &Envelope,
    seq: &mut u64,
    st: &mut IngestStats,
) -> Result<(), Box<dyn Error>> {
    let b = &e.body;
    let node_id = b
        .get("node_id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .unwrap_or_else(|| format!("n-{:04}-{:06}", e.producer_epoch, e.event_seq));
    let url = b
        .get("url")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let canonical_url = canonicalize_url(&url);
    let title = b
        .get("title")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let actor = b
        .get("actor")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    let lease_epoch = b.get("lease_epoch").and_then(|v| v.as_u64()).unwrap_or(0);
    let semantic_hash = b
        .get("semantic_hash")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let text = b.get("text").and_then(|v| v.as_str()).map(normalize_text);
    let text_hash = match &text {
        Some(t) if !t.is_empty() => Some(cas.put(t.as_bytes())?),
        _ => None,
    };

    *seq += 1;
    let v = VisitRecord {
        ledger_seq: *seq,
        node_id: node_id.clone(),
        stream_id: e.stream_id.clone(),
        producer_epoch: e.producer_epoch,
        event_seq: e.event_seq,
        url,
        canonical_url,
        title,
        text_hash,
        semantic_hash,
        actor,
        lease_epoch,
        redacted: false,
    };
    append_record(ledger_path, &LedgerRecord::Visit(v.clone()))?;
    gidx::insert_visit(conn, &v, text.as_deref())?;
    st.visits += 1;

    if let Some(parent) = b.get("parent").and_then(|v| v.as_str()) {
        let et = b
            .get("edge_type")
            .and_then(|v| v.as_str())
            .unwrap_or("LINK_CLICK");
        add_edge(conn, ledger_path, seq, &node_id, parent, et, st)?;
    }
    Ok(())
}

fn handle_redacted(
    conn: &Connection,
    ledger_path: &Path,
    e: &Envelope,
    seq: &mut u64,
    st: &mut IngestStats,
) -> Result<(), Box<dyn Error>> {
    // no-archive：不落正文、不落 URL 载荷，只一条无载荷节点保持因果图连通
    let b = &e.body;
    let node_id = b
        .get("node_id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .unwrap_or_else(|| format!("n-{:04}-{:06}", e.producer_epoch, e.event_seq));
    *seq += 1;
    let v = VisitRecord {
        ledger_seq: *seq,
        node_id: node_id.clone(),
        stream_id: e.stream_id.clone(),
        producer_epoch: e.producer_epoch,
        event_seq: e.event_seq,
        url: String::new(),
        canonical_url: String::new(),
        title: String::new(),
        text_hash: None,
        semantic_hash: None,
        actor: String::new(),
        lease_epoch: 0,
        redacted: true,
    };
    append_record(ledger_path, &LedgerRecord::Visit(v.clone()))?;
    gidx::insert_visit(conn, &v, None)?;
    st.redacted += 1;

    if let Some(parent) = b.get("parent").and_then(|v| v.as_str()) {
        let et = b
            .get("edge_type")
            .and_then(|v| v.as_str())
            .unwrap_or("LINK_CLICK");
        add_edge(conn, ledger_path, seq, &node_id, parent, et, st)?;
    }
    Ok(())
}

fn dispatch(
    conn: &Connection,
    cas: &Cas,
    ledger_path: &Path,
    e: &Envelope,
    seq: &mut u64,
    st: &mut IngestStats,
) -> Result<(), Box<dyn Error>> {
    st.events += 1;
    match e.kind.as_str() {
        "visit" => handle_visit(conn, cas, ledger_path, e, seq, st),
        "redacted" => handle_redacted(conn, ledger_path, e, seq, st),
        "edge" => {
            let b = &e.body;
            let from = b.get("from").and_then(|v| v.as_str()).unwrap_or("");
            let to = b.get("to").and_then(|v| v.as_str()).unwrap_or("");
            let et = b
                .get("edge_type")
                .and_then(|v| v.as_str())
                .unwrap_or("LINK_CLICK");
            add_edge(conn, ledger_path, seq, from, to, et, st)?;
            Ok(())
        }
        "provenance" => {
            let b = &e.body;
            *seq += 1;
            let rec = ProvenanceRecord {
                ledger_seq: *seq,
                node_id: b
                    .get("node_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                actor: b
                    .get("actor")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                action: b
                    .get("action")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                lease_epoch: b.get("lease_epoch").and_then(|v| v.as_u64()).unwrap_or(0),
            };
            append_record(ledger_path, &LedgerRecord::Provenance(rec.clone()))?;
            gidx::insert_provenance(conn, &rec)?;
            st.provenance += 1;
            Ok(())
        }
        "gap_marker" => {
            let b = &e.body;
            *seq += 1;
            let rec = GapMarkerRecord {
                ledger_seq: *seq,
                stream_id: e.stream_id.clone(),
                producer_epoch: e.producer_epoch,
                from_seq: b.get("from_seq").and_then(|v| v.as_u64()).unwrap_or(0),
                to_seq: b.get("to_seq").and_then(|v| v.as_u64()).unwrap_or(0),
            };
            append_record(ledger_path, &LedgerRecord::GapMarker(rec.clone()))?;
            gidx::insert_gap(conn, &rec)?;
            st.gaps += 1;
            Ok(())
        }
        "purge_tombstone" => {
            let b = &e.body;
            let node_id = b
                .get("node_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            // 先取 text_hash（再标 purged）
            let text_hash: Option<String> = conn
                .query_row(
                    "SELECT text_hash FROM nodes WHERE node_id = ?1",
                    [&node_id],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
            *seq += 1;
            let rec = PurgeRecord {
                ledger_seq: *seq,
                node_id: node_id.clone(),
                text_hash: text_hash.clone(),
            };
            append_record(ledger_path, &LedgerRecord::PurgeTombstone(rec))?;
            gidx::mark_purged(conn, &node_id)?;
            // 账本一致性 GC：没有别的节点还引用这个 hash 才删 CAS 块
            if let Some(h) = &text_hash {
                let refs: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM nodes WHERE text_hash = ?1 AND node_id <> ?2",
                    rusqlite::params![h, node_id],
                    |r| r.get(0),
                )?;
                if refs == 0 {
                    let _ = cas.remove(h)?;
                }
            }
            st.purged += 1;
            Ok(())
        }
        _ => {
            st.unknown_kind += 1;
            Ok(())
        }
    }
}

/// 消费 `spool` 下所有 stream 的新事件到 `root`（ledger.jsonl + CAS + index.sqlite）。
///
/// 中断安全：每个 stream 只在成功处理的事件处推进 ack；遇到 CRC 失败的事件立即停止该 stream
/// 的消费（不越过它写 ack），坏行（无法解析的 JSON）计数后跳过。
pub fn ingest(root: &Path, spool: &Path) -> Result<IngestStats, Box<dyn Error>> {
    let cas = Cas::new(root);
    let conn = gidx::open(root)?;
    let ledger_path = root.join(gidx::LEDGER_FILE);
    let mut seq = gidx::ledger_seq(&conn)?;
    let mut st = IngestStats::default();

    for stream in list_streams(spool) {
        let ack0 = read_ack(spool, &stream);
        // ack 文件可能丢失/落后：以索引里的 stream 水位兜底，保证重放幂等
        let watermark = gidx::stream_watermark(&conn, &stream)?;
        let mut ack_order: Option<(u64, u64)> = match (ack0.as_ref().map(|a| a.order()), watermark)
        {
            (Some(a), Some(w)) => Some(a.max(w)),
            (Some(a), None) => Some(a),
            (None, Some(w)) => Some(w),
            (None, None) => None,
        };
        // 收集该 stream 的所有段并按键排序
        let mut envs: Vec<Envelope> = Vec::new();
        for seg in list_segments(spool, &stream) {
            let text = fs::read_to_string(&seg)?;
            for line in text.lines() {
                let line = line.trim();
                if line.is_empty() {
                    continue;
                }
                match parse_envelope(line) {
                    Ok(e) => envs.push(e),
                    Err(_) => st.bad_lines += 1,
                }
            }
        }
        envs.sort_by_key(|e| e.order());

        for e in envs {
            if e.stream_id != stream {
                st.bad_lines += 1;
                continue;
            }
            if let Some(a) = ack_order {
                if e.order() <= a {
                    st.acked_skipped += 1;
                    continue;
                }
            }
            if !e.verify_crc() {
                st.crc_failures += 1;
                break; // 不越过坏的这一条去 ack
            }
            dispatch(&conn, &cas, &ledger_path, &e, &mut seq, &mut st)?;
            gidx::set_ledger_seq(&conn, seq)?;
            gidx::set_stream_watermark(&conn, &stream, e.producer_epoch, e.event_seq)?;
            ack_order = Some(e.order());
        }
        if let Some((producer_epoch, event_seq)) = ack_order {
            let a = Ack {
                stream_id: stream.clone(),
                producer_epoch,
                event_seq,
            };
            if ack0.as_ref() != Some(&a) {
                write_ack_atomic(spool, &a)?;
            }
        }
    }
    st.ledger_seq = seq;
    Ok(st)
}
