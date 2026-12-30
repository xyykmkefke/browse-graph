//! bg-cli — browse-graph 命令行：ingest / search / branch / gaps / stats / rebuild / tail / dups / bench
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
use graph_cas::Cas;
use graph_dag::{EdgeRecord, LedgerRecord, VisitRecord};
use graph_index as gidx;
use rusqlite::Connection;

#[derive(Parser, Debug)]
#[command(
    name = "bg-cli",
    version,
    about = "browse-graph 本地因果浏览图谱 · 命令行"
)]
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
        /// 仅返回指定域名的命中（域级 ACL 过滤）
        #[arg(long)]
        domain: Option<String>,
        /// 以 JSON 数组输出
        #[arg(long)]
        json: bool,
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
    /// 近重复聚类：列出与某节点 SimHash 汉明距离 ≤ max_distance 的其它节点
    Dups {
        node_id: String,
        #[arg(long, default_value_t = 3)]
        max_distance: u32,
    },
    /// 开放格式导出：每节点 Markdown + edges/gaps/provenance JSONL + manifest.json
    Export {
        #[arg(long)]
        out: PathBuf,
    },
    /// 完整性校验：ledger.jsonl / index.sqlite / CAS 三方一致性
    Verify,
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
        Cmd::Search {
            query,
            limit,
            domain,
            json,
        } => cmd_search(root, query, *limit, domain.as_deref(), *json),
        Cmd::Branch { node_id } => cmd_branch(root, node_id),
        Cmd::Gaps => cmd_gaps(root),
        Cmd::Stats => cmd_stats(root),
        Cmd::Rebuild => cmd_rebuild(root),
        Cmd::Tail { n } => cmd_tail(root, *n),
        Cmd::Dups {
            node_id,
            max_distance,
        } => cmd_dups(root, node_id, *max_distance),
        Cmd::Export { out } => cmd_export(root, out),
        Cmd::Verify => cmd_verify(root),
        Cmd::Bench {
            nodes,
            queries,
            seed,
        } => cmd_bench(root, *nodes, *queries, *seed),
    }
}

// ---------------------------------------------------------------------------
// ingest
// ---------------------------------------------------------------------------

fn cmd_ingest(root: &Path, spool: &Path) -> Result<(), Box<dyn Error>> {
    let st = graph_ingest::ingest(root, spool)?;
    println!("ingest: {st}");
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

fn cmd_search(
    root: &Path,
    query: &str,
    limit: usize,
    domain: Option<&str>,
    json: bool,
) -> Result<(), Box<dyn Error>> {
    let conn = require_index(root)?;
    let allowed: Option<std::collections::HashSet<String>> =
        domain.map(|d| std::collections::HashSet::from([d.to_ascii_lowercase()]));
    let hits = gidx::search_with_acl(&conn, query, limit, allowed.as_ref())?;
    if json {
        let arr: Vec<serde_json::Value> = hits
            .iter()
            .map(|h| {
                serde_json::json!({
                    "node_id": h.node_id, "title": h.title, "url": h.url, "snippet": h.snippet
                })
            })
            .collect();
        println!("{}", serde_json::to_string(&arr)?);
        return Ok(());
    }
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
    println!(
        "nodes={n} edges={e} gaps={g} provenance={p} purged={x} ledger_seq={}",
        gidx::ledger_seq(&conn)?
    );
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

fn cmd_dups(root: &Path, node_id: &str, max_distance: u32) -> Result<(), Box<dyn Error>> {
    let conn = require_index(root)?;
    let dups = gidx::near_duplicates(&conn, node_id, max_distance)?;
    println!(
        "near-duplicates of {node_id} (hamming ≤ {max_distance}): {}",
        dups.len()
    );
    for (id, d) in dups {
        println!("  d={d}  {id}");
    }
    Ok(())
}

fn cmd_export(root: &Path, out: &Path) -> Result<(), Box<dyn Error>> {
    let rep = gidx::export(root, out)?;
    println!(
        "export: nodes={} redacted={} purged={} edges={} gaps={} provenance={} → {}",
        rep.nodes,
        rep.redacted,
        rep.purged,
        rep.edges,
        rep.gaps,
        rep.provenance,
        out.display()
    );
    Ok(())
}

fn cmd_verify(root: &Path) -> Result<(), Box<dyn Error>> {
    let rep = gidx::verify(root)?;
    println!(
        "verify: nodes={} edges={} gaps={} provenance={} purged={} missing_cas={} orphan_edges={} \
         redacted_leaks={} purged_leaks={} ledger_records={} ledger_seq={} ledger_seq_mismatch={} → {}",
        rep.nodes,
        rep.edges,
        rep.gaps,
        rep.provenance,
        rep.purged,
        rep.missing_cas,
        rep.orphan_edges,
        rep.redacted_leaks,
        rep.purged_leaks,
        rep.ledger_records,
        rep.ledger_seq,
        rep.ledger_seq_mismatch,
        if rep.ok() { "OK" } else { "FAIL" }
    );
    if !rep.ok() {
        return Err("integrity check failed".into());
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
        "浏览器",
        "渲染管线",
        "内核",
        "沙箱",
        "因果图谱",
        "检索",
        "内存",
        "调度",
        "令牌",
        "脱敏",
        "账本",
        "事件",
        "语义树",
        "窗口",
        "缓存",
        "隔离",
        "权限",
        "审计",
        "索引",
        "分词",
    ];
    let en_topics = [
        "servo",
        "rendering",
        "sandbox",
        "pipeline",
        "ledger",
        "spool",
        "token",
        "acl",
        "offscreen",
        "semantic",
        "snapshot",
        "replay",
        "cursor",
        "epoch",
        "shard",
        "cache",
        "layout",
        "paint",
        "script",
        "worker",
    ];
    let code_idents = [
        "OffscreenRenderingContext",
        "SetTrustedInputValue",
        "SessionPolicy",
        "SpoolWriter",
        "AccessibilityTree",
        "PipelineId",
        "ImmutableOrigin",
        "LeaseEpoch",
        "GapMarker",
        "PurgeTombstone",
        "RedactedNode",
        "VisitNode",
        "ProvenanceLog",
        "SemanticTreeHash",
        "TextSimHash",
        "DomainAcl",
        "AuditLog",
        "McpServer",
        "SearchGraph",
        "ReadSnapshot",
    ];
    let domains = [
        "docs.rs",
        "servo.org",
        "example.org",
        "wiki.example",
        "blog.example",
        "rust-lang.org",
        "developer.mozilla.org",
        "github.com",
        "news.example",
        "forum.example",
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
        writeln!(
            ledger,
            "{}",
            serde_json::to_string(&LedgerRecord::Visit(v.clone()))?
        )?;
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
            writeln!(
                ledger,
                "{}",
                serde_json::to_string(&LedgerRecord::Edge(e.clone()))?
            )?;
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
    let t = Instant::now();
    let dups = gidx::near_duplicates(&conn2, "n-bench-000001", 24)?;
    let dups_ms = t.elapsed().as_secs_f64() * 1000.0;
    println!(
        "bench: near_duplicates target=n-bench-000001 max_distance=24 matches={} in {:.1} ms",
        dups.len(),
        dups_ms
    );
    if !pass {
        return Err("bench latency target not met (p50<15ms, p95<30ms)".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::percentile;

    #[test]
    fn percentile_edges() {
        assert_eq!(percentile(&[], 0.5), 0.0);
        let one = [7.0];
        for p in [0.0, 0.5, 0.95, 1.0] {
            assert_eq!(percentile(&one, p), 7.0);
        }
        let data = [1.0, 2.0, 3.0, 4.0, 5.0];
        assert_eq!(percentile(&data, 0.0), 1.0);
        assert_eq!(percentile(&data, 0.5), 3.0);
        assert_eq!(percentile(&data, 0.95), 5.0);
        assert_eq!(percentile(&data, 1.0), 5.0);
        assert_eq!(percentile(&data, 1.5), 5.0);
        assert_eq!(percentile(&data, -1.0), 1.0);
    }
}
