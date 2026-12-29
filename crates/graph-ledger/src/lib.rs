//! graph-ledger — Spool 消费、CRC32 校验、原子 Ack 与不可变规范账本（`ledger.jsonl`）。
//!
//! Spool 目录约定（契约四）：
//! ```text
//! <spool>/
//!   <stream_id>/<event_seq 首条，10 位补零>.jsonl   # 事件段（一行一个 Envelope）
//!   ack/<stream_id>.ack                              # 原子重命名写入的消费水位
//! ```
//! Envelope（一行）：
//! ```json
//! {"stream_id":"wv-1","producer_epoch":1,"event_seq":41,"kind":"visit",
//!  "crc32":"a1b2c3d4","body":{...}}
//! ```
//! `crc32` = CRC-32(IEEE) 对 `body` 的**规范序列化**（`serde_json::to_vec(&Value)`，键排序）取的 8 位小写十六进制。

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Spool 里的一行事件信封
#[derive(Debug, Clone, Deserialize)]
pub struct Envelope {
    pub stream_id: String,
    pub producer_epoch: u64,
    pub event_seq: u64,
    pub kind: String,
    pub crc32: String,
    pub body: Value,
}

/// `body` 的规范序列化字节（serde_json `Value` 默认 BTreeMap → 键排序，跨语言可复现）
pub fn canonical_body_bytes(body: &Value) -> Vec<u8> {
    serde_json::to_vec(body).expect("body is a JSON value")
}

/// CRC-32(IEEE) of canonical body bytes
pub fn body_crc32(body: &Value) -> u32 {
    crc32fast::hash(&canonical_body_bytes(body))
}

pub fn crc32_hex(body: &Value) -> String {
    format!("{:08x}", body_crc32(body))
}

pub fn parse_envelope(line: &str) -> Result<Envelope, serde_json::Error> {
    serde_json::from_str(line)
}

impl Envelope {
    /// 校验 `crc32` 字段（大小写不敏感；允许带 `0x` 前缀）
    pub fn verify_crc(&self) -> bool {
        let want = self
            .crc32
            .trim()
            .trim_start_matches("0x")
            .to_ascii_lowercase();
        want == crc32_hex(&self.body)
    }

    /// 偏序键 `(producer_epoch, event_seq)`
    pub fn order(&self) -> (u64, u64) {
        (self.producer_epoch, self.event_seq)
    }
}

// ---------------------------------------------------------------------------
// Ack（消费水位线）
// ---------------------------------------------------------------------------

/// `ack/<stream_id>.ack` 的内容
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct Ack {
    pub stream_id: String,
    pub producer_epoch: u64,
    pub event_seq: u64,
}

impl Ack {
    pub fn order(&self) -> (u64, u64) {
        (self.producer_epoch, self.event_seq)
    }
}

pub fn ack_path(spool_dir: &Path, stream_id: &str) -> PathBuf {
    spool_dir.join("ack").join(format!("{stream_id}.ack"))
}

pub fn read_ack(spool_dir: &Path, stream_id: &str) -> Option<Ack> {
    let path = ack_path(spool_dir, stream_id);
    let text = fs::read_to_string(path).ok()?;
    serde_json::from_str(text.trim()).ok()
}

/// 原子写入：先写 `<name>.tmp` → fsync → rename
pub fn write_ack_atomic(spool_dir: &Path, ack: &Ack) -> io::Result<()> {
    let path = ack_path(spool_dir, &ack.stream_id);
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension("ack.tmp");
    {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(serde_json::to_string(ack).unwrap().as_bytes())?;
        f.write_all(b"\n")?;
        f.sync_all()?;
    }
    fs::rename(&tmp, &path)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// 目录扫描
// ---------------------------------------------------------------------------

/// 列出 spool 下的所有 `stream_id`（子目录，排除 `ack`）
pub fn list_streams(spool_dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let Ok(rd) = fs::read_dir(spool_dir) else {
        return out;
    };
    for e in rd.flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        if name == "ack" {
            continue;
        }
        if e.path().is_dir() {
            out.push(name);
        }
    }
    out.sort();
    out
}

/// 列出某 stream 的段文件（`*.jsonl`，按文件名排序）
pub fn list_segments(spool_dir: &Path, stream_id: &str) -> Vec<PathBuf> {
    let dir = spool_dir.join(stream_id);
    let mut out: Vec<PathBuf> = Vec::new();
    let Ok(rd) = fs::read_dir(&dir) else {
        return out;
    };
    for e in rd.flatten() {
        let p = e.path();
        if p.extension().map(|x| x == "jsonl").unwrap_or(false) {
            out.push(p);
        }
    }
    out.sort_by(|a, b| a.file_name().cmp(&b.file_name()));
    out
}

/// 追加一行到 `ledger.jsonl`
pub fn append_ledger_line(ledger_path: &Path, line: &str) -> io::Result<()> {
    if let Some(dir) = ledger_path.parent() {
        fs::create_dir_all(dir)?;
    }
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(ledger_path)?;
    f.write_all(line.as_bytes())?;
    if !line.ends_with('\n') {
        f.write_all(b"\n")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn crc_is_stable_and_verified() {
        let body = json!({"node_id": "n-1", "title": "a b", "x": 1});
        let crc = crc32_hex(&body);
        assert_eq!(crc.len(), 8);
        // 字段顺序不同的同一对象（Value 的 BTreeMap 会排序）→ 同一个 CRC
        let body2: Value =
            serde_json::from_str(r#"{"x":1,"title":"a b","node_id":"n-1"}"#).unwrap();
        assert_eq!(crc32_hex(&body2), crc);
        let env = Envelope {
            stream_id: "s".into(),
            producer_epoch: 1,
            event_seq: 1,
            kind: "visit".into(),
            crc32: crc.clone(),
            body,
        };
        assert!(env.verify_crc());
        let mut bad = env.clone();
        bad.body["title"] = json!("a c");
        assert!(!bad.verify_crc());
    }
}
