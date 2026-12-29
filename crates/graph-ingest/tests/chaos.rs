//! Gate 3 混沌回归：Spool 中断写入（截断行 / 坏行 / CRC 失败）、GAP_MARKER、
//! producer_epoch 回退与幂等重放。

use std::fs;
use std::path::{Path, PathBuf};

use graph_index as gidx;
use graph_ledger::{read_ack, write_ack_atomic, Ack};
use serde_json::{json, Value};

fn tmp(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("graph_ingest_chaos_{name}_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn env_line(stream: &str, epoch: u64, seq: u64, kind: &str, body: Value) -> String {
    let crc = graph_ledger::crc32_hex(&body);
    json!({
        "stream_id": stream,
        "producer_epoch": epoch,
        "event_seq": seq,
        "kind": kind,
        "crc32": crc,
        "body": body,
    })
    .to_string()
}

fn visit_body(node_id: &str, url: &str, title: &str, text: &str) -> Value {
    json!({
        "node_id": node_id,
        "url": url,
        "title": title,
        "text": text,
        "actor": "human",
        "lease_epoch": 1,
    })
}

fn write_segment(spool: &Path, stream: &str, first_seq: u64, lines: &[String]) {
    let dir = spool.join(stream);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{first_seq:010}.jsonl"));
    fs::write(path, lines.join("\n") + "\n").unwrap();
}

fn ledger_lines(root: &Path) -> usize {
    fs::read_to_string(root.join(gidx::LEDGER_FILE))
        .map(|t| t.lines().filter(|l| !l.trim().is_empty()).count())
        .unwrap_or(0)
}

#[test]
fn interrupted_spool_truncated_line_and_crc_failure_stop_ack() {
    let base = tmp("interrupt");
    let root = base.join("root");
    let spool = base.join("spool");
    fs::create_dir_all(&root).unwrap();

    // 段 1：seq 1、2 正常；seq 3 是被截断的半行（模拟写入中断）；seq 4 是 CRC 被篡改的坏事件
    let mut lines = vec![
        env_line("wv-1", 1, 1, "visit", visit_body("n1", "https://docs.rs/1", "一", "浏览器渲染管线")),
        env_line("wv-1", 1, 2, "visit", visit_body("n2", "https://docs.rs/2", "二", "沙箱隔离说明")),
        r#"{"stream_id":"wv-1","producer_epoch":1,"event_seq":3,"kind":"visit","crc32":"deadbeef","body":{"node_id":"n3""#.to_string(),
    ];
    let mut bad = env_line(
        "wv-1",
        1,
        4,
        "visit",
        visit_body("n4", "https://docs.rs/4", "四", "被篡改的事件"),
    );
    bad = bad.replace("被篡改的事件", "被篡改的事件X");
    lines.push(bad);
    write_segment(&spool, "wv-1", 1, &lines);

    let st = graph_ingest::ingest(&root, &spool).unwrap();
    assert_eq!(st.visits, 2, "{st}");
    assert_eq!(st.bad_lines, 1, "{st}");
    assert_eq!(st.crc_failures, 1, "{st}");
    // ack 停在 seq 2：不越过坏事件
    let ack = read_ack(&spool, "wv-1").unwrap();
    assert_eq!((ack.producer_epoch, ack.event_seq), (1, 2));
    let conn = gidx::open(&root).unwrap();
    assert!(gidx::node(&conn, "n1").unwrap().is_some());
    assert!(gidx::node(&conn, "n2").unwrap().is_some());
    assert!(gidx::node(&conn, "n3").unwrap().is_none());
    assert!(gidx::node(&conn, "n4").unwrap().is_none());
    drop(conn);

    // 修复段：去掉坏行，补上 seq 3、4 → 再次 ingest 从 ack 之后继续
    let fixed = vec![
        env_line(
            "wv-1",
            1,
            3,
            "visit",
            visit_body("n3", "https://docs.rs/3", "三", "修复后的第三条"),
        ),
        env_line(
            "wv-1",
            1,
            4,
            "visit",
            visit_body("n4", "https://docs.rs/4", "四", "修复后的第四条"),
        ),
    ];
    write_segment(&spool, "wv-1", 3, &fixed);
    // 把原段里的坏行清掉，只保留 seq 1、2
    write_segment(
        &spool,
        "wv-1",
        1,
        &[
            env_line(
                "wv-1",
                1,
                1,
                "visit",
                visit_body("n1", "https://docs.rs/1", "一", "浏览器渲染管线"),
            ),
            env_line(
                "wv-1",
                1,
                2,
                "visit",
                visit_body("n2", "https://docs.rs/2", "二", "沙箱隔离说明"),
            ),
        ],
    );
    let st = graph_ingest::ingest(&root, &spool).unwrap();
    assert_eq!(st.visits, 2, "{st}");
    assert_eq!(st.acked_skipped, 2, "{st}");
    assert_eq!(st.crc_failures, 0, "{st}");
    let ack = read_ack(&spool, "wv-1").unwrap();
    assert_eq!((ack.producer_epoch, ack.event_seq), (1, 4));
    let conn = gidx::open(&root).unwrap();
    assert!(gidx::node(&conn, "n3").unwrap().is_some());
    assert!(gidx::node(&conn, "n4").unwrap().is_some());
    drop(conn);

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn gap_marker_and_producer_epoch_rollover() {
    let base = tmp("gap_epoch");
    let root = base.join("root");
    let spool = base.join("spool");
    fs::create_dir_all(&root).unwrap();

    // epoch 1：seq 1 visit，seq 2 是 GAP_MARKER（声明 3..=5 丢失）
    write_segment(
        &spool,
        "wv-2",
        1,
        &[
            env_line(
                "wv-2",
                1,
                1,
                "visit",
                visit_body("e1-1", "https://docs.rs/e1", "旧纪元", "旧纪元的事件"),
            ),
            env_line(
                "wv-2",
                1,
                2,
                "gap_marker",
                json!({"from_seq": 3, "to_seq": 5}),
            ),
        ],
    );
    let st = graph_ingest::ingest(&root, &spool).unwrap();
    assert_eq!(st.visits, 1, "{st}");
    assert_eq!(st.gaps, 1, "{st}");
    let conn = gidx::open(&root).unwrap();
    let gaps = gidx::gaps(&conn).unwrap();
    assert_eq!(gaps, vec![("wv-2".to_string(), 1, 3, 5)]);
    drop(conn);

    // producer 重启 → epoch 2 从 seq 1 开始
    write_segment(
        &spool,
        "wv-2",
        1,
        &[env_line(
            "wv-2",
            2,
            1,
            "visit",
            visit_body("e2-1", "https://docs.rs/e2", "新纪元", "新纪元的事件"),
        )],
    );
    let st = graph_ingest::ingest(&root, &spool).unwrap();
    assert_eq!(st.visits, 1, "{st}");
    let ack = read_ack(&spool, "wv-2").unwrap();
    assert_eq!((ack.producer_epoch, ack.event_seq), (2, 1));

    // 迟到的旧纪元事件（epoch 1 seq 6）在 epoch 2 已 ack 之后到达 → 幂等跳过，不污染图谱
    write_segment(
        &spool,
        "wv-2",
        6,
        &[env_line(
            "wv-2",
            1,
            6,
            "visit",
            visit_body("stale", "https://docs.rs/stale", "迟到", "旧纪元迟到事件"),
        )],
    );
    let st = graph_ingest::ingest(&root, &spool).unwrap();
    assert_eq!(st.visits, 0, "{st}");
    // 段 0000000001.jsonl（epoch 2 seq 1）与迟到的 0000000006.jsonl（epoch 1 seq 6）都在水位之下
    assert_eq!(st.acked_skipped, 2, "{st}");
    let conn = gidx::open(&root).unwrap();
    assert!(gidx::node(&conn, "stale").unwrap().is_none());
    assert!(gidx::node(&conn, "e1-1").unwrap().is_some());
    assert!(gidx::node(&conn, "e2-1").unwrap().is_some());
    let ack = read_ack(&spool, "wv-2").unwrap();
    assert_eq!((ack.producer_epoch, ack.event_seq), (2, 1));
    drop(conn);

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn idempotent_replay_does_not_duplicate_ledger_or_index() {
    let base = tmp("idempotent");
    let root = base.join("root");
    let spool = base.join("spool");
    fs::create_dir_all(&root).unwrap();

    write_segment(
        &spool,
        "wv-3",
        1,
        &[
            env_line(
                "wv-3",
                1,
                1,
                "visit",
                visit_body("a", "https://docs.rs/a", "A", "第一条正文"),
            ),
            env_line(
                "wv-3",
                1,
                2,
                "visit",
                json!({
                    "node_id": "b", "url": "https://docs.rs/b", "title": "B", "text": "第二条正文",
                    "actor": "human", "lease_epoch": 1, "parent": "a", "edge_type": "LINK_CLICK"
                }),
            ),
            env_line(
                "wv-3",
                1,
                3,
                "provenance",
                json!({
                    "node_id": "b", "actor": "human", "action": "click", "lease_epoch": 1
                }),
            ),
        ],
    );
    let st1 = graph_ingest::ingest(&root, &spool).unwrap();
    assert_eq!(st1.visits, 2, "{st1}");
    assert_eq!(st1.edges, 1, "{st1}");
    assert_eq!(st1.provenance, 1, "{st1}");
    let lines1 = ledger_lines(&root);
    assert_eq!(lines1, 4);
    let conn = gidx::open(&root).unwrap();
    let stats1 = gidx::stats(&conn).unwrap();
    let seq1 = gidx::ledger_seq(&conn).unwrap();
    drop(conn);

    // 重放同一 Spool（例如 ack 丢失后重启）→ 全部幂等跳过
    let st2 = graph_ingest::ingest(&root, &spool).unwrap();
    assert_eq!(st2.events, 0, "{st2}");
    assert_eq!(st2.acked_skipped, 3, "{st2}");
    assert_eq!(ledger_lines(&root), lines1);
    let conn = gidx::open(&root).unwrap();
    assert_eq!(gidx::stats(&conn).unwrap(), stats1);
    assert_eq!(gidx::ledger_seq(&conn).unwrap(), seq1);
    drop(conn);

    // ack 文件被删（模拟 ack 丢失）→ 重放仍幂等：ack 恢复且不重复写账本
    fs::remove_file(spool.join("ack").join("wv-3.ack")).unwrap();
    let st3 = graph_ingest::ingest(&root, &spool).unwrap();
    assert_eq!(st3.acked_skipped, 3, "{st3}");
    assert_eq!(ledger_lines(&root), lines1);
    let ack = read_ack(&spool, "wv-3").unwrap();
    assert_eq!((ack.producer_epoch, ack.event_seq), (1, 3));
    let conn = gidx::open(&root).unwrap();
    assert_eq!(gidx::stats(&conn).unwrap(), stats1);
    drop(conn);

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn preexisting_ack_skips_already_consumed_events() {
    let base = tmp("pre_ack");
    let root = base.join("root");
    let spool = base.join("spool");
    fs::create_dir_all(&root).unwrap();

    write_segment(
        &spool,
        "wv-4",
        1,
        &[
            env_line(
                "wv-4",
                1,
                1,
                "visit",
                visit_body("x1", "https://docs.rs/x1", "X1", "已消费"),
            ),
            env_line(
                "wv-4",
                1,
                2,
                "visit",
                visit_body("x2", "https://docs.rs/x2", "X2", "未消费"),
            ),
        ],
    );
    write_ack_atomic(
        &spool,
        &Ack {
            stream_id: "wv-4".into(),
            producer_epoch: 1,
            event_seq: 1,
        },
    )
    .unwrap();
    let st = graph_ingest::ingest(&root, &spool).unwrap();
    assert_eq!(st.visits, 1, "{st}");
    assert_eq!(st.acked_skipped, 1, "{st}");
    let conn = gidx::open(&root).unwrap();
    assert!(gidx::node(&conn, "x1").unwrap().is_none());
    assert!(gidx::node(&conn, "x2").unwrap().is_some());
    drop(conn);

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn redacted_disposition_and_search_acl() {
    let base = tmp("redacted_acl");
    let root = base.join("root");
    let spool = base.join("spool");
    fs::create_dir_all(&root).unwrap();

    write_segment(
        &spool,
        "wv-5",
        1,
        &[
            env_line(
                "wv-5",
                1,
                1,
                "visit",
                visit_body("a", "https://docs.rs/a", "公开页", "浏览器渲染管线说明"),
            ),
            env_line(
                "wv-5",
                1,
                2,
                "redacted",
                json!({"node_id": "r1", "parent": "a", "edge_type": "LINK_CLICK"}),
            ),
        ],
    );
    let st = graph_ingest::ingest(&root, &spool).unwrap();
    assert_eq!(st.visits, 1, "{st}");
    assert_eq!(st.redacted, 1, "{st}");
    assert_eq!(st.edges, 1, "{st}");

    let conn = gidx::open(&root).unwrap();
    let red = gidx::node(&conn, "r1")
        .unwrap()
        .expect("redacted node exists");
    assert!(red.redacted, "redacted flag set");
    assert!(
        red.url.is_empty() && red.title.is_empty(),
        "no payload stored"
    );
    let hits = gidx::search(&conn, "浏览器渲染管线", 10).unwrap();
    assert!(
        hits.iter().any(|h| h.node_id == "a"),
        "search finds public node"
    );
    assert!(
        !hits.iter().any(|h| h.node_id == "r1"),
        "redacted node not searchable"
    );

    let allowed: std::collections::HashSet<String> = ["docs.rs".to_string()].into_iter().collect();
    let acl_hits = gidx::search_with_acl(&conn, "浏览器渲染管线", 10, Some(&allowed)).unwrap();
    assert!(
        acl_hits.iter().any(|h| h.node_id == "a"),
        "allowed domain visible"
    );
    let denied: std::collections::HashSet<String> =
        ["other.example".to_string()].into_iter().collect();
    let denied_hits = gidx::search_with_acl(&conn, "浏览器渲染管线", 10, Some(&denied)).unwrap();
    assert!(denied_hits.is_empty(), "non-allowed domain filtered out");
    drop(conn);

    let _ = fs::remove_dir_all(&base);
}
