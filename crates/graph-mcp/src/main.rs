//! browse-graph-mcp — 只读 MCP Server（stdio，行分隔 JSON-RPC 2.0）。

use std::error::Error;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;

use clap::Parser;
use graph_mcp::{DEFAULT_MAX_LEN, McpServer, TokenRegistry};

#[derive(Parser, Debug)]
#[command(
    name = "browse-graph-mcp",
    version,
    about = "browse-graph 只读 MCP Server（认证级域 ACL / 防注入定界 / 审计）"
)]
struct Cli {
    /// 图谱存储根（ledger.jsonl / cas/ / index.sqlite 所在目录）
    #[arg(long, default_value = ".")]
    root: PathBuf,
    /// 令牌配置文件（JSON：{ "tokens": [ { "token", "agent_id", "allowed_domains": [...] } ] }）
    #[arg(long)]
    tokens: Option<PathBuf>,
    /// 本次会话出示的令牌（也可用环境变量 BG_MCP_TOKEN）
    #[arg(long)]
    token: Option<String>,
    /// 单条返回内容的最大字符数
    #[arg(long, default_value_t = DEFAULT_MAX_LEN)]
    max_len: usize,
}

fn main() {
    let cli = Cli::parse();
    if let Err(e) = run(&cli) {
        eprintln!("browse-graph-mcp: error: {e}");
        std::process::exit(1);
    }
}

fn run(cli: &Cli) -> Result<(), Box<dyn Error>> {
    let registry = match &cli.tokens {
        Some(p) => TokenRegistry::from_file(p).map_err(|e| -> Box<dyn Error> { e.into() })?,
        None => match std::env::var("BG_MCP_TOKENS") {
            Ok(s) => TokenRegistry::from_json(&s).map_err(|e| -> Box<dyn Error> { e.into() })?,
            Err(_) => TokenRegistry::default(),
        },
    };
    let token = cli
        .token
        .clone()
        .or_else(|| std::env::var("BG_MCP_TOKEN").ok());
    let mut server = McpServer::new(&cli.root, registry, token.as_deref(), cli.max_len)?;
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    for line in stdin.lock().lines() {
        let line = line?;
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let req: serde_json::Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => {
                let resp = serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": null,
                    "error": { "code": -32700, "message": format!("parse error: {e}") }
                });
                writeln!(stdout, "{resp}")?;
                stdout.flush()?;
                continue;
            },
        };
        if let Some(resp) = server.handle(&req) {
            writeln!(stdout, "{resp}")?;
            stdout.flush()?;
        }
    }
    Ok(())
}
