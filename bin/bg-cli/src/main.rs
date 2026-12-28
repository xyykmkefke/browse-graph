//! bg-cli — browse-graph 命令行：ingest / search / branch / gaps / stats / rebuild / tail
//!
//! 存储根（`--root`，默认当前目录）：
//! ```text
//! <root>/ledger.jsonl     不可变规范账本（唯一规范真源）
//! <root>/cas/sha256/..    内容寻址单一真源（正文）
//! <root>/index.sqlite     派生索引（FTS5 + 图）—— 删了能从上面两样全量重建
//! ```

use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

use clap::{Parser, Subcommand};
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
use rusqlite::Connection;

#[derive(Parser, Debug)]
#[command(name = "bg-cli", version, about = "browse-graph 本地因果浏览图谱 · 命令行")]
struct Cli {
    /// 图谱存储根（ledger.jsonl / cas/ / index.sqlite 所在目录）
    #[arg(long, global = true, default_value = ".")]
    root: PathBuf,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    /// 消费 Spool 目录 → ledger.jsonl（+ CAS + index）
    Ingest { spool: PathBuf },
    /// FTS5 检索
    Search {
        query: String,
        #[arg(long, default_value_t = 10)]
        limit: usize,
    },
    /// 因果谱系：某节点的祖先 + 后代
    Branch { node_id: String },
    /// 列出 GAP_MARKER（图谱写明的缺口）
    Gaps,
    /// 统计
    Stats,
    /// 删掉 index.sqlite，从 ledger.jsonl + CAS 全量重建
    Rebuild,
    /// 打印 ledger 最后 N 条记录
    Tail {
        #[arg(long, default_value_t = 5)]
        n: usize,
    },
    /// Gate 2 基准：生成 10,000 节点中英/技术混合数据集，测双模检索 p50/p95，
    /// 并做删库后从 ledger.jsonl + cas/ 全量灾备重建演练
    Bench {
        #[arg(long, default_value_t = 10_000)]
        nodes: usize,
        #[arg(long, default_value_t = 200)]
        queries: usize,
        #[arg(long, default_value_t = 42)]
        seed: u64,
    },
}

fn main() {
    let cli = Cli::parse();
    if let Err(e) = run(&cli) {
        eprintln!("bg-cli: error: {e}");
        std::process::exit(1);
    }
}

fn run(cli: &Cli) -> Result<(), Box<dyn Error>> {
    let root = &cli.root;
    match &cli.cmd {
        Cmd::Ingest { spool } => cmd_ingest(root, spool),
        Cmd::Search { query, limit } => cmd_search(root, query, *limit),
        Cmd::Branch { node_id } => cmd_branch(root, node_id),
        Cmd::Gaps => cmd_gaps(root),
        Cmd::Stats => cmd_stats(root),
        Cmd::Rebuild => cmd_rebuild(root),
        Cmd::Tail { n } => cmd_tail(root, *n),
        Cmd::Bench { nodes, queries, seed } => cmd_bench(root, *nodes, *queries, *seed),
    }
}

// ---------------------------------------------------------------------------
// ingest
// ---------------------------------------------------------------------------

#[derive(Default, Debug)]
struct IngestStats {
    events: usize,
    acked_skipped: usize,
    crc_failures: usize,
    bad_lines: usize,
    visits: usize,
    redacted: usize,
    edges: usize,
    edges_rejected: usize,
    provenance: usize,
    gaps: usize,
    purged: usize,
    unknown_kind: usize,
}

fn append_record(
    ledger_path: &Path,
    rec: &LedgerRecord,
) -> Result<(), Box<dyn Error>> {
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

use rusqlite::OptionalExtension;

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
    let url = b.get("url").and_then(|v| v.as_str()).unwrap_or("").to_string();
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
    let text = b
        .get("text")
        .and_then(|v| v.as_str())
        .map(normalize_text);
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
        },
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
        },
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
        },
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
        },
        _ => {
            st.unknown_kind += 1;
            Ok(())
        },
    }
}

fn cmd_ingest(root: &Path, spool: &Path) -> Result<(), Box<dyn Error>> {
    let cas = Cas::new(root);
    let conn = gidx::open(root)?;
    let ledger_path = root.join(gidx::LEDGER_FILE);
    let mut seq = gidx::ledger_seq(&conn)?;
    let mut st = IngestStats::default();

    for stream in list_streams(spool) {
        let ack0 = read_ack(spool, &stream);
        let mut ack_order: Option<(u64, u64)> = ack0.as_ref().map(|a| a.order());
        let mut new_ack: Option<Ack> = ack0.clone();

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
            ack_order = Some(e.order());
            new_ack = Some(Ack {
                stream_id: stream.clone(),
                producer_epoch: e.producer_epoch,
                event_seq: e.event_seq,
            });
        }
        if let Some(a) = &new_ack {
            write_ack_atomic(spool, a)?;
        }
    }

    println!(
        "ingest: events={} visits={} redacted={} edges={} (rejected {}) provenance={} gaps={} purged={} \
         skipped_acked={} crc_fail={} bad_lines={} unknown_kind={} → ledger_seq={}",
        st.events,
        st.visits,
        st.redacted,
        st.edges,
        st.edges_rejected,
        st.provenance,
        st.gaps,
        st.purged,
        st.acked_skipped,
        st.crc_failures,
        st.bad_lines,
        st.unknown_kind,
        seq
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// 查询类
// ---------------------------------------------------------------------------

fn require_index(root: &Path) -> Result<Connection, Box<dyn Error>> {
    if !root.join(gidx::INDEX_FILE).is_file() {
        return Err(format!(
            "index.sqlite 不存在（{}）—— 先 ingest，或 rebuild 从 ledger.jsonl 重建",
            root.display()
        )
        .into());
    }
    Ok(gidx::open(root)?)
}

fn cmd_search(root: &Path, query: &str, limit: usize) -> Result<(), Box<dyn Error>> {
    let conn = require_index(root)?;
    let hits = gidx::search(&conn, query, limit)?;
    if hits.is_empty() {
        println!("(no hits for {query:?})");
        return Ok(());
    }
    for h in hits {
        println!("{}  {}  —  {}", h.node_id, h.title, h.url);
        if !h.snippet.trim().is_empty() {
            println!("    {}", h.snippet.replace('\n', " "));
        }
    }
    Ok(())
}

fn cmd_branch(root: &Path, node_id: &str) -> Result<(), Box<dyn Error>> {
    let conn = require_index(root)?;
    let anc = gidx::ancestors(&conn, node_id)?;
    let dsc = gidx::descendants(&conn, node_id)?;
    println!("node {node_id}");
    println!("  ancestors ({}):", anc.len());
    for (id, depth) in &anc {
        println!("    d{depth}  {id}");
    }
    println!("  descendants ({}):", dsc.len());
    for (id, depth) in &dsc {
        println!("    d{depth}  {id}");
    }
    Ok(())
}

fn cmd_gaps(root: &Path) -> Result<(), Box<dyn Error>> {
    let conn = require_index(root)?;
    let g = gidx::gaps(&conn)?;
    println!("gaps: {}", g.len());
    for (stream, epoch, from, to) in g {
        println!("  {stream} epoch={epoch} from_seq={from} to_seq={to}");
    }
    Ok(())
}

fn cmd_stats(root: &Path) -> Result<(), Box<dyn Error>> {
    let conn = require_index(root)?;
    let (n, e, g, p, x) = gidx::stats(&conn)?;
    println!("nodes={n} edges={e} gaps={g} provenance={p} purged={x} ledger_seq={}", gidx::ledger_seq(&conn)?);
    Ok(())
}

fn cmd_rebuild(root: &Path) -> Result<(), Box<dyn Error>> {
    let (_conn, rep) = gidx::rebuild(root)?;
    println!(
        "rebuild: records={} nodes={} edges={} gaps={} provenance={} purged={} missing_cas={}",
        rep.records, rep.nodes, rep.edges, rep.gaps, rep.provenance, rep.purged, rep.missing_cas
    );
    Ok(())
}

fn cmd_tail(root: &Path, n: usize) -> Result<(), Box<dyn Error>> {
    let path = root.join(gidx::LEDGER_FILE);
    let text = fs::read_to_string(&path)?;
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    for l in lines.iter().rev().take(n).rev() {
        println!("{l}");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Gate 2 基准：10,000 节点混合数据集 + 双模检索延迟 + 删库全量灾备重建
// ---------------------------------------------------------------------------

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn cmd_bench(root: &Path, nodes: usize, queries: usize, seed: u64) -> Result<(), Box<dyn Error>> {
    use std::io::Write;
    use std::time::Instant;

    let cas = Cas::new(root);
    let conn = gidx::open(root)?;
    let ledger_path = root.join(gidx::LEDGER_FILE);
    let mut seq = gidx::ledger_seq(&conn)?;

    // 确定性 LCG（不引入 rand 依赖）
    let mut state = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    let mut next = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) as usize
    };

    let zh_topics = [
        "浏览器", "渲染管线", "内核", "沙箱", "因果图谱", "检索", "内存", "调度", "令牌", "脱敏",
        "账本", "事件", "语义树", "窗口", "缓存", "隔离", "权限", "审计", "索引", "分词",
    ];
    let en_topics = [
        "servo", "rendering", "sandbox", "pipeline", "ledger", "spool", "token", "acl",
        "offscreen", "semantic", "snapshot", "replay", "cursor", "epoch", "shard", "cache",
        "layout", "paint", "script", "worker",
    ];
    let code_idents = [
        "OffscreenRenderingContext", "SetTrustedInputValue", "SessionPolicy", "SpoolWriter",
        "AccessibilityTree", "PipelineId", "ImmutableOrigin", "LeaseEpoch", "GapMarker",
        "PurgeTombstone", "RedactedNode", "VisitNode", "ProvenanceLog", "SemanticTreeHash",
        "TextSimHash", "DomainAcl", "AuditLog", "McpServer", "SearchGraph", "ReadSnapshot",
    ];
    let domains = [
        "docs.rs", "servo.org", "example.org", "wiki.example", "blog.example",
        "rust-lang.org", "developer.mozilla.org", "github.com", "news.example", "forum.example",
    ];

    let t0 = Instant::now();
    let mut ledger = std::io::BufWriter::new(
        fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&ledger_path)?,
    );
    conn.execute_batch("BEGIN")?;
    for i in 0..nodes {
        let zh = zh_topics[next() % zh_topics.len()];
        let zh2 = zh_topics[next() % zh_topics.len()];
        let en = en_topics[next() % en_topics.len()];
        let ident = code_idents[next() % code_idents.len()];
        let domain = domains[next() % domains.len()];
        let node_id = format!("n-bench-{i:06}");
        let url = format!("https://{domain}/doc/{i}");
        let title = format!("{zh} {en} {ident} 文档 #{i}");
        let body = format!(
            "{zh}与{zh2}的{en}说明：{ident} 在 {en} 管线中负责 {zh2}；参考 {domain} 的 {en} 文档与 {ident} 示例。编号 {i}。"
        );
        let hash = cas.put(body.as_bytes())?;
        seq += 1;
        let v = VisitRecord {
            ledger_seq: seq,
            node_id: node_id.clone(),
            stream_id: "bench".into(),
            producer_epoch: 1,
            event_seq: (i as u64) + 1,
            url: url.clone(),
            canonical_url: url,
            title,
            text_hash: Some(hash),
            semantic_hash: None,
            actor: "human".into(),
            lease_epoch: 1,
            redacted: false,
        };
        writeln!(ledger, "{}", serde_json::to_string(&LedgerRecord::Visit(v.clone()))?)?;
        gidx::insert_visit(&conn, &v, Some(&body))?;
        if i > 0 {
            let parent_idx = next() % i;
            let parent = format!("n-bench-{parent_idx:06}");
            seq += 1;
            let e = EdgeRecord {
                ledger_seq: seq,
                from: node_id,
                to: parent,
                edge_type: "LINK_CLICK".into(),
            };
            writeln!(ledger, "{}", serde_json::to_string(&LedgerRecord::Edge(e.clone()))?)?;
            gidx::insert_edge(&conn, &e)?;
        }
    }
    conn.execute_batch("COMMIT")?;
    gidx::set_ledger_seq(&conn, seq)?;
    ledger.flush()?;
    let gen_ms = t0.elapsed().as_secs_f64() * 1000.0;
    println!(
        "bench: dataset nodes={nodes} edges={} ledger_seq={seq} generated in {:.1} ms",
        nodes.saturating_sub(1),
        gen_ms
    );

    // 查询集：中文词 / 英文词 / 驼峰标识符 / 中英混合
    let mut query_set: Vec<String> = Vec::new();
    for t in zh_topics {
        query_set.push(t.to_string());
    }
    for t in en_topics {
        query_set.push(t.to_string());
    }
    for t in code_idents {
        query_set.push(t.to_string());
    }
    for i in 0..queries {
        let zh = zh_topics[i % zh_topics.len()];
        let en = en_topics[(i * 7) % en_topics.len()];
        query_set.push(format!("{zh} {en}"));
    }

    let mut latencies: Vec<f64> = Vec::with_capacity(query_set.len());
    let mut hit_total = 0usize;
    let mut cte_total = 0usize;
    for q in &query_set {
        let t = Instant::now();
        let hits = gidx::search_with_acl(&conn, q, 10, None)?;
        if let Some(h) = hits.first() {
            let anc = gidx::ancestors(&conn, &h.node_id)?;
            let dsc = gidx::descendants(&conn, &h.node_id)?;
            cte_total += anc.len() + dsc.len();
        }
        let ms = t.elapsed().as_secs_f64() * 1000.0;
        latencies.push(ms);
        if !hits.is_empty() {
            hit_total += 1;
        }
    }
    latencies.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let p50 = percentile(&latencies, 0.50);
    let p95 = percentile(&latencies, 0.95);
    let max = *latencies.last().unwrap_or(&0.0);
    let mean = latencies.iter().sum::<f64>() / latencies.len().max(1) as f64;
    let pass = p50 < 15.0 && p95 < 30.0;
    println!(
        "bench: queries={} hits={} cte_rows={} p50={:.3} ms p95={:.3} ms max={:.3} ms mean={:.3} ms → {} (target p50<15ms p95<30ms)",
        latencies.len(),
        hit_total,
        cte_total,
        p50,
        p95,
        max,
        mean,
        if pass { "PASS" } else { "FAIL" }
    );

    // 删库后从 ledger.jsonl + cas/ 全量灾备重建演练
    let t = Instant::now();
    let (_conn2, rep) = gidx::rebuild(root)?;
    let rebuild_ms = t.elapsed().as_secs_f64() * 1000.0;
    let conn2 = gidx::open(root)?;
    let mut rebuilt_hits = 0usize;
    for q in ["浏览器", "OffscreenRenderingContext", "servo"] {
        let hits = gidx::search_with_acl(&conn2, q, 10, None)?;
        if !hits.is_empty() {
            rebuilt_hits += 1;
        }
    }
    println!(
        "bench: rebuild records={} nodes={} edges={} gaps={} provenance={} purged={} missing_cas={} in {:.1} ms; post-rebuild queries hit {}/3",
        rep.records, rep.nodes, rep.edges, rep.gaps, rep.provenance, rep.purged, rep.missing_cas, rebuild_ms, rebuilt_hits
    );
    if !pass {
        return Err("bench latency target not met (p50<15ms, p95<30ms)".into());
    }
    Ok(())
}
