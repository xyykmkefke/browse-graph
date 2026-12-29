//! graph-dag — 因果浏览图谱的纯数据类型与偏序规则。
//!
//! 无环规则（总书 2.3）：因果边只能由**新**节点指向**逻辑上更早**的节点，
//! 比较依据是 `(producer_epoch, event_seq)` 偏序键（不是挂钟时间戳）。

use serde::{Deserialize, Serialize};

/// 因果边类型（总书 2.3 的 7 种）
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EdgeType {
    #[serde(rename = "LINK_CLICK")]
    LinkClick,
    #[serde(rename = "FORM_SUBMIT")]
    FormSubmit,
    #[serde(rename = "REDIRECT")]
    Redirect,
    #[serde(rename = "SESSION_FORK")]
    SessionFork,
    #[serde(rename = "BACK_FORWARD")]
    BackForward,
    #[serde(rename = "REOPEN_FROM_GRAPH")]
    ReopenFromGraph,
    #[serde(rename = "AGENT_FETCH")]
    AgentFetch,
}

impl EdgeType {
    pub const ALL: [EdgeType; 7] = [
        EdgeType::LinkClick,
        EdgeType::FormSubmit,
        EdgeType::Redirect,
        EdgeType::SessionFork,
        EdgeType::BackForward,
        EdgeType::ReopenFromGraph,
        EdgeType::AgentFetch,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            EdgeType::LinkClick => "LINK_CLICK",
            EdgeType::FormSubmit => "FORM_SUBMIT",
            EdgeType::Redirect => "REDIRECT",
            EdgeType::SessionFork => "SESSION_FORK",
            EdgeType::BackForward => "BACK_FORWARD",
            EdgeType::ReopenFromGraph => "REOPEN_FROM_GRAPH",
            EdgeType::AgentFetch => "AGENT_FETCH",
        }
    }

    pub fn parse(s: &str) -> Option<EdgeType> {
        EdgeType::ALL.into_iter().find(|e| e.as_str() == s)
    }
}

/// 偏序键：`(producer_epoch, event_seq)`。
pub type OrderKey = (u64, u64);

/// `a` 是否在逻辑上早于 `b`（严格：`a < b`）。相等不算早。
pub fn causally_before(a: OrderKey, b: OrderKey) -> bool {
    a < b
}

// ---------------------------------------------------------------------------
// 账本记录（ledger.jsonl 的一行 = 一条 `LedgerRecord`，按 `kind` 打标签）
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LedgerRecord {
    Visit(VisitRecord),
    Edge(EdgeRecord),
    Provenance(ProvenanceRecord),
    GapMarker(GapMarkerRecord),
    PurgeTombstone(PurgeRecord),
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct VisitRecord {
    pub ledger_seq: u64,
    pub node_id: String,
    pub stream_id: String,
    pub producer_epoch: u64,
    pub event_seq: u64,
    pub url: String,
    pub canonical_url: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub text_hash: Option<String>,
    #[serde(default)]
    pub semantic_hash: Option<String>,
    #[serde(default)]
    pub actor: String,
    #[serde(default)]
    pub lease_epoch: u64,
    /// 命中 no-archive 的无载荷节点
    #[serde(default)]
    pub redacted: bool,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct EdgeRecord {
    pub ledger_seq: u64,
    pub from: String,
    pub to: String,
    pub edge_type: String,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ProvenanceRecord {
    pub ledger_seq: u64,
    pub node_id: String,
    pub actor: String,
    pub action: String,
    #[serde(default)]
    pub lease_epoch: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct GapMarkerRecord {
    pub ledger_seq: u64,
    pub stream_id: String,
    pub producer_epoch: u64,
    pub from_seq: u64,
    pub to_seq: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct PurgeRecord {
    pub ledger_seq: u64,
    pub node_id: String,
    #[serde(default)]
    pub text_hash: Option<String>,
}

impl LedgerRecord {
    pub fn ledger_seq(&self) -> u64 {
        match self {
            LedgerRecord::Visit(r) => r.ledger_seq,
            LedgerRecord::Edge(r) => r.ledger_seq,
            LedgerRecord::Provenance(r) => r.ledger_seq,
            LedgerRecord::GapMarker(r) => r.ledger_seq,
            LedgerRecord::PurgeTombstone(r) => r.ledger_seq,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn edge_type_roundtrip() {
        let s = serde_json::to_string(&EdgeType::LinkClick).unwrap();
        assert_eq!(s, "\"LINK_CLICK\"");
        let e: EdgeType = serde_json::from_str(&s).unwrap();
        assert_eq!(e, EdgeType::LinkClick);
        for e in EdgeType::ALL {
            assert_eq!(EdgeType::parse(e.as_str()), Some(e));
        }
    }

    #[test]
    fn record_tagging() {
        let rec = LedgerRecord::Visit(VisitRecord {
            ledger_seq: 1,
            node_id: "n-0001".into(),
            stream_id: "s1".into(),
            producer_epoch: 1,
            event_seq: 1,
            url: "https://a/".into(),
            canonical_url: "https://a".into(),
            title: "t".into(),
            text_hash: None,
            semantic_hash: None,
            actor: "human".into(),
            lease_epoch: 1,
            redacted: false,
        });
        let v = serde_json::to_value(&rec).unwrap();
        assert_eq!(v["kind"], json!("visit"));
    }

    #[test]
    fn ordering() {
        assert!(causally_before((1, 5), (1, 6)));
        assert!(causally_before((1, 999), (2, 0)));
        assert!(!causally_before((2, 0), (1, 999)));
        assert!(!causally_before((1, 5), (1, 5)));
    }
}
