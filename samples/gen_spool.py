#!/usr/bin/env python3
"""生成一份合成的 browse-graph Spool 样本（不用真实浏览数据）。

用法: python3 samples/gen_spool.py samples/spool

Spool 事件（一行一个 JSON）:
  {"stream_id","producer_epoch","event_seq","kind","crc32","body"}
其中 crc32 = CRC-32(IEEE) of json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode('utf-8')
（与 Rust 侧 serde_json::to_vec(&Value) 的规范序列化一致：键排序、无空格、UTF-8 原样）
"""
import json
import os
import sys
import zlib


def canonical(body) -> bytes:
    return json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def envelope(stream, epoch, seq, kind, body):
    crc = format(zlib.crc32(canonical(body)) & 0xFFFFFFFF, "08x")
    return {
        "stream_id": stream,
        "producer_epoch": epoch,
        "event_seq": seq,
        "kind": kind,
        "crc32": crc,
        "body": body,
    }


def main(out_dir):
    os.makedirs(os.path.join(out_dir, "wv-7d1"), exist_ok=True)
    os.makedirs(os.path.join(out_dir, "agent-9c2"), exist_ok=True)

    # ---- stream 1: wv-7d1（人类会话） ----
    wv = "wv-7d1"
    ep = 2
    ev = []

    ev.append(envelope(wv, ep, 1, "visit", {
        "node_id": "n-wv1-0001",
        "url": "https://search.example.com/q?q=servo+browser&utm_source=newsletter",
        "title": "搜索: servo 浏览器内核",
        "text": "搜索结果：servo 浏览器内核 项目 文档 与 博客",
        "actor": "human",
        "lease_epoch": 7,
    }))
    ev.append(envelope(wv, ep, 2, "visit", {
        "node_id": "n-wv1-0002",
        "url": "https://servo.org/",
        "title": "Servo · 高性能浏览器引擎",
        "text": "Servo is a research browser engine written in Rust. 高性能 浏览器 引擎 渲染 管线 布局",
        "semantic_hash": "sha256:aaaa000000000000000000000000000000000000000000000000000000000001",
        "parent": "n-wv1-0001",
        "edge_type": "LINK_CLICK",
        "actor": "human",
        "lease_epoch": 7,
    }))
    ev.append(envelope(wv, ep, 3, "visit", {
        "node_id": "n-wv1-0003",
        "url": "https://docs.rs/servo/latest/servo/",
        "title": "servo crate 文档",
        "text": "servo crate 文档：ServoBuilder、WebView、RenderingContext、OffscreenRenderingContext 渲染 上下文",
        "parent": "n-wv1-0001",
        "edge_type": "LINK_CLICK",
        "actor": "human",
        "lease_epoch": 7,
    }))
    ev.append(envelope(wv, ep, 4, "visit", {
        "node_id": "n-wv1-0004",
        "url": "https://servo.org/blog/2026/12/11/servo-0.9.0-release/",
        "title": "Servo 0.9.0 发布",
        "text": "Servo 0.9.0 发布：popover、表单改进、Google Docs 可以加载了；585 commits 67 贡献者",
        "parent": "n-wv1-0002",
        "edge_type": "LINK_CLICK",
        "actor": "human",
        "lease_epoch": 7,
    }))
    ev.append(envelope(wv, ep, 5, "provenance", {
        "node_id": "n-wv1-0002",
        "actor": "human",
        "action": "LINK_CLICK",
        "lease_epoch": 7,
    }))

    # 6: no-archive → RedactedNode（无载荷，保持连通）
    ev.append(envelope(wv, ep, 6, "redacted", {
        "node_id": "n-wv1-0005",
        "parent": "n-wv1-0002",
        "edge_type": "LINK_CLICK",
    }))
    # 7: 红节点派生子节点（连通）
    ev.append(envelope(wv, ep, 7, "visit", {
        "node_id": "n-wv1-0006",
        "url": "https://servo.org/docs/",
        "title": "Servo 文档首页",
        "text": "文档 索引：架构 调度器 渲染 管线",
        "parent": "n-wv1-0005",
        "edge_type": "LINK_CLICK",
        "actor": "human",
        "lease_epoch": 7,
    }))

    # GAP：8..9 丢了
    ev.append(envelope(wv, ep, 10, "gap_marker", {"from_seq": 8, "to_seq": 9}))

    ev.append(envelope(wv, ep, 11, "visit", {
        "node_id": "n-wv1-0008",
        "url": "https://servo.org/blog/",
        "title": "Servo 博客 列表",
        "text": "博客 列表：0.9.0 发布、0.8.0 发布",
        "parent": "n-wv1-0002",
        "edge_type": "LINK_CLICK",
        "actor": "human",
        "lease_epoch": 8,
    }))
    # 12: purge tombstone for n-wv1-0003
    ev.append(envelope(wv, ep, 12, "purge_tombstone", {"node_id": "n-wv1-0003"}))
    # 13: backward edge attempt (违反偏序: from older → new) — 应被拒
    ev.append(envelope(wv, ep, 13, "edge", {
        "from": "n-wv1-0001",
        "to": "n-wv1-0008",
        "edge_type": "BACK_FORWARD",
    }))

    # ---- stream 2: agent-9c2 ----
    ag = "agent-9c2"
    ev2 = []
    ev2.append(envelope(ag, 1, 1, "visit", {
        "node_id": "n-ag1-0001",
        "url": "https://servo.org/",
        "title": "Servo 首页（agent 抓取）",
        "text": "agent 后台检索：Servo 高性能 引擎 首页",
        "actor": "agent:a7",
        "lease_epoch": 9,
    }))
    ev2.append(envelope(ag, 1, 2, "visit", {
        "node_id": "n-ag1-0002",
        "url": "https://docs.rs/servo/latest/servo/struct.WebView.html",
        "title": "WebView in servo - Rust",
        "text": "WebView struct: set_rendering_context, load, evaluate_javascript, take_screenshot",
        "parent": "n-ag1-0001",
        "edge_type": "AGENT_FETCH",
        "actor": "agent:a7",
        "lease_epoch": 9,
    }))

    # 写段文件：wv-7d1 分两段（1..7 / 10..13）
    with open(os.path.join(out_dir, "wv-7d1", "0000000001.jsonl"), "w", encoding="utf-8", newline="\n") as f:
        for e in ev[:7]:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    with open(os.path.join(out_dir, "wv-7d1", "0000000010.jsonl"), "w", encoding="utf-8", newline="\n") as f:
        for e in ev[7:]:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    with open(os.path.join(out_dir, "agent-9c2", "0000000001.jsonl"), "w", encoding="utf-8", newline="\n") as f:
        for e in ev2:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")

    print(f"wrote {len(ev)} events to {out_dir}/wv-7d1 + {len(ev2)} to {out_dir}/agent-9c2")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "samples/spool")