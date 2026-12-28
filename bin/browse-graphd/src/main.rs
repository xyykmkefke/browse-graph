//! browse-graphd — browse-graph 常驻守护进程。
//!
//! 轮询 Spool 目录，把新事件消费进 `<root>`（ledger.jsonl + CAS + index.sqlite），
//! 每个 stream 只在成功处理的事件处原子推进 ack。`--once` 只跑一轮（测试/CI 用）。

use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;

#[derive(Parser, Debug)]
#[command(name = "browse-graphd", version, about = "browse-graph 常驻守护进程")]
struct Cli {
    /// 图谱存储根（ledger.jsonl / cas/ / index.sqlite 所在目录）
    #[arg(long, default_value = ".")]
    root: PathBuf,
    /// Spool 目录（<stream_id>/*.jsonl + ack/）
    #[arg(long)]
    spool: PathBuf,
    /// 轮询间隔（毫秒）
    #[arg(long, default_value_t = 500)]
    interval_ms: u64,
    /// 只跑一轮就退出（测试/CI 用）
    #[arg(long)]
    once: bool,
    /// 最多运行 N 轮（0 = 不限）
    #[arg(long, default_value_t = 0)]
    max_rounds: u64,
}

fn main() {
    let cli = Cli::parse();
    let mut rounds: u64 = 0;
    loop {
        rounds += 1;
        match graph_ingest::ingest(&cli.root, &cli.spool) {
            Ok(st) => {
                if st.events > 0 || st.bad_lines > 0 || st.crc_failures > 0 {
                    println!("browse-graphd: round {rounds} ingest: {st}");
                }
            },
            Err(e) => {
                eprintln!("browse-graphd: round {rounds} ingest error: {e}");
                if cli.once {
                    std::process::exit(1);
                }
            },
        }
        if cli.once || (cli.max_rounds > 0 && rounds >= cli.max_rounds) {
            break;
        }
        std::thread::sleep(Duration::from_millis(cli.interval_ms));
    }
}
