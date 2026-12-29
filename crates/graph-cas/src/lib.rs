//! graph-cas — URL 规范化 + 文本规范化 + SHA-256 内容寻址块存储（CAS）。
//!
//! 存储布局：`<root>/cas/sha256/<hash 前两位>/<hash>`（内容 = 规范化后的原始文本字节）。

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

/// 十六进制（小写）SHA-256。
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut s = String::with_capacity(64);
    for b in digest {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// 已知跟踪 / 噪声 query 参数（小写匹配；`utm_*` 前缀另行处理）。
const TRACKING_PARAMS: &[&str] = &[
    "gclid", "fbclid", "msclkid", "mc_cid", "mc_eid", "spm", "yclid", "igshid", "ref", "ref_src",
];

/// URL 白名单式规范化（确定性）：
/// - 去 fragment
/// - scheme / host 小写
/// - 去尾斜杠（仅当 path 为空或只有 `/`）
/// - 去掉跟踪参数（`utm_*` 与已知列表）
/// - 其余 query 按 `(key, value)` 排序
pub fn canonicalize_url(raw: &str) -> String {
    let raw = raw.trim();
    let no_frag = raw.split('#').next().unwrap_or(raw);
    let (base, query) = match no_frag.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (no_frag, None),
    };

    let base_norm = if let Some(pos) = base.find("://") {
        let (scheme, rest) = base.split_at(pos + 3);
        let scheme = scheme.to_ascii_lowercase();
        let (host, path) = match rest.find('/') {
            Some(i) => rest.split_at(i),
            None => (rest, ""),
        };
        let host = host.to_ascii_lowercase();
        let path = if path == "/" { "" } else { path };
        format!("{scheme}{host}{path}")
    } else {
        base.to_string()
    };

    let Some(query) = query else {
        return base_norm;
    };

    let mut pairs: Vec<(String, String)> = Vec::new();
    for part in query.split('&') {
        if part.is_empty() {
            continue;
        }
        let (k, v) = part.split_once('=').unwrap_or((part, ""));
        let kl = k.to_ascii_lowercase();
        if kl.starts_with("utm_") || TRACKING_PARAMS.contains(&kl.as_str()) {
            continue;
        }
        pairs.push((kl, v.to_string()));
    }
    if pairs.is_empty() {
        return base_norm;
    }
    pairs.sort();
    let q = pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    format!("{base_norm}?{q}")
}

/// 文本规范化：空白折叠成单个空格（CAS 的输入）
pub fn normalize_text(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

// ---------------------------------------------------------------------------
// 近重复聚类：text_simhash（64 位 SimHash 指纹，独立于 text_content_hash）
// ---------------------------------------------------------------------------

/// FNV-1a 64 位哈希（SimHash 的特征哈希）。
fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// 文本特征：ASCII 词（小写）+ CJK 字符二元组 + 字符三元组（跨空白折叠）。
fn simhash_features(text: &str) -> Vec<String> {
    let lower = text.to_lowercase();
    let mut feats: Vec<String> = Vec::new();
    let mut word = String::new();
    let mut cjk: Vec<char> = Vec::new();
    let flush_word = |word: &mut String, feats: &mut Vec<String>| {
        if !word.is_empty() {
            feats.push(std::mem::take(word));
        }
    };
    let flush_cjk = |cjk: &mut Vec<char>, feats: &mut Vec<String>| {
        if cjk.len() == 1 {
            feats.push(cjk[0].to_string());
        } else {
            for w in cjk.windows(2) {
                let mut t = String::new();
                t.push(w[0]);
                t.push(w[1]);
                feats.push(t);
            }
        }
        cjk.clear();
    };
    for ch in lower.chars() {
        let is_cjk = matches!(ch as u32,
            0x3040..=0x30FF | 0x3400..=0x4DBF | 0x4E00..=0x9FFF | 0xAC00..=0xD7AF | 0xF900..=0xFAFF);
        if is_cjk {
            flush_word(&mut word, &mut feats);
            cjk.push(ch);
        } else if ch.is_alphanumeric() {
            flush_cjk(&mut cjk, &mut feats);
            word.push(ch);
        } else {
            flush_word(&mut word, &mut feats);
            flush_cjk(&mut cjk, &mut feats);
        }
    }
    flush_word(&mut word, &mut feats);
    flush_cjk(&mut cjk, &mut feats);
    feats
}

/// 64 位 SimHash 指纹（近重复聚类用；与 `text_content_hash` 精确哈希分开存放）。
pub fn simhash64(text: &str) -> u64 {
    let mut votes = [0i32; 64];
    let feats = simhash_features(text);
    if feats.is_empty() {
        return 0;
    }
    for feat in &feats {
        let h = fnv1a64(feat.as_bytes());
        for (bit, vote) in votes.iter_mut().enumerate() {
            if (h >> bit) & 1 == 1 {
                *vote += 1;
            } else {
                *vote -= 1;
            }
        }
    }
    let mut out: u64 = 0;
    for (bit, vote) in votes.iter().enumerate() {
        if *vote > 0 {
            out |= 1u64 << bit;
        }
    }
    out
}

/// 两个 SimHash 指纹的汉明距离（0..=64）。
pub fn hamming_distance(a: u64, b: u64) -> u32 {
    (a ^ b).count_ones()
}

/// 内容寻址块存储
#[derive(Clone, Debug)]
pub struct Cas {
    root: PathBuf,
}

impl Cas {
    /// `root` 是图谱的存储根（blob 落在 `<root>/cas/sha256/` 下）
    pub fn new(root: &Path) -> Self {
        Self {
            root: root.join("cas").join("sha256"),
        }
    }

    pub fn path_for(&self, hash: &str) -> PathBuf {
        let prefix = if hash.len() >= 2 { &hash[..2] } else { ".." };
        self.root.join(prefix).join(hash)
    }

    pub fn contains(&self, hash: &str) -> bool {
        self.path_for(hash).is_file()
    }

    /// 写入（幂等）：返回内容哈希。已存在则不再写。
    pub fn put(&self, bytes: &[u8]) -> io::Result<String> {
        let hash = sha256_hex(bytes);
        let path = self.path_for(&hash);
        if path.is_file() {
            return Ok(hash);
        }
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        // 原子：先写临时文件，再 rename
        let tmp = path.with_extension("tmp");
        fs::write(&tmp, bytes)?;
        fs::rename(&tmp, &path)?;
        Ok(hash)
    }

    pub fn get(&self, hash: &str) -> io::Result<Option<Vec<u8>>> {
        let path = self.path_for(hash);
        match fs::read(&path) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub fn get_string(&self, hash: &str) -> io::Result<Option<String>> {
        Ok(self
            .get(hash)?
            .map(|b| String::from_utf8_lossy(&b).into_owned()))
    }

    /// 删除一个块（PURGE_TOMBSTONE 用）。返回是否真的删了。
    pub fn remove(&self, hash: &str) -> io::Result<bool> {
        let path = self.path_for(hash);
        match fs::remove_file(path) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_strips_tracking() {
        assert_eq!(
            canonicalize_url("HTTPS://Example.COM/a?utm_source=x&b=2&a=1#frag"),
            "https://example.com/a?a=1&b=2"
        );
        assert_eq!(canonicalize_url("https://a.com/"), "https://a.com");
    }

    #[test]
    fn sha256_of_empty_is_known() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn simhash_near_duplicates() {
        let a = "Servo 渲染管线与浏览器内核的沙箱隔离说明：OffscreenRenderingContext 在管线中负责渲染。";
        let b = "Servo 渲染管线与浏览器内核的沙箱隔离说明：OffscreenRenderingContext 在管线中负责渲染！";
        let c = "完全不同的内容：今天天气不错，适合去公园散步，顺便买点水果。";
        let ha = simhash64(a);
        let hb = simhash64(b);
        let hc = simhash64(c);
        assert_eq!(ha, simhash64(a));
        // 几乎相同的文本 → 汉明距离很小
        assert!(
            hamming_distance(ha, hb) <= 3,
            "near-dup distance = {}",
            hamming_distance(ha, hb)
        );
        // 无关文本 → 汉明距离明显更大
        assert!(
            hamming_distance(ha, hc) > 10,
            "unrelated distance = {}",
            hamming_distance(ha, hc)
        );
        assert_eq!(hamming_distance(ha, ha), 0);
        assert_eq!(simhash64(""), 0);
    }
}
