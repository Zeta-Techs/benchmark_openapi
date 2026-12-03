//! OpenAI Chat Completions 压测客户端：打真实网关，mock 上游（../mock-stream）仅作为网关的后端。
//!
//! 采集性能数据：发送/完成速率、响应体吞吐、端到端 / 首字节 / 首 token 延迟直方图、每秒 token 速率、
//! 以及 usage 中的 prompt/completion tokens（用于核算吞吐与验证响应完整性）。
//!
//! 计量口径：只统计「计划发送时刻」落在计量窗口 [warmup, warmup + duration) 内的请求（无论何时返回），
//! 速率 = 这批请求的累计量 / 窗口长度；窗口结束后等待它们全部返回的时间单独记为 drain。

mod cli;
mod metrics;
mod report;
mod request;
mod runner;
mod schedule;
mod sweep;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    match cli::Cli::parse() {
        cli::Cli::Sweep(args) => sweep::run(args).await,
        cli::Cli::Single(args) => runner::run(args).await,
    }
}
