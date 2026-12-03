use std::ffi::OsString;
use std::path::PathBuf;

use clap::{Args, Command, FromArgMatches};

pub(crate) enum Cli {
    Single(SingleArgs),
    Sweep(SweepArgs),
}

impl Cli {
    pub(crate) fn parse() -> Self {
        Self::try_parse_from(std::env::args_os()).unwrap_or_else(|error| error.exit())
    }

    fn try_parse_from<T: Into<OsString> + Clone>(
        args: impl IntoIterator<Item = T>,
    ) -> clap::error::Result<Self> {
        let command = Command::new("benchmark_openapi")
            .about("OpenAI Chat Completions 压测")
            .args_conflicts_with_subcommands(true)
            .subcommand_negates_reqs(true)
            .subcommand(SweepArgs::augment_args(
                Command::new("sweep").about("逐档提高并发上限，测量性能趋势"),
            ));
        let mut matches = SingleArgs::augment_args(command).try_get_matches_from(args)?;
        match matches.remove_subcommand() {
            Some((_, mut sweep)) => Ok(Self::Sweep(SweepArgs::from_arg_matches_mut(&mut sweep)?)),
            None => Ok(Self::Single(SingleArgs::from_arg_matches_mut(
                &mut matches,
            )?)),
        }
    }
}

#[derive(Args)]
pub(crate) struct SingleArgs {
    #[command(flatten)]
    pub(crate) benchmark: BenchmarkArgs,
    /// 单请求预检（传 1），跳过预热和定时调度
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..=1))]
    pub(crate) requests: Option<u64>,
    /// 并发上限：闭环为 worker 数，开环为最大在途请求数
    #[arg(long, default_value_t = 16, value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    pub(crate) concurrency: usize,
    /// 结果 JSON 输出路径
    #[arg(long)]
    pub(crate) out: Option<String>,
    /// 延迟分位数柱状图 PNG 输出路径
    #[arg(long)]
    pub(crate) chart: Option<String>,
}

#[derive(Args)]
pub(crate) struct SweepArgs {
    #[command(flatten)]
    pub(crate) benchmark: BenchmarkArgs,
    #[command(flatten)]
    pub(crate) range: SweepRange,
    /// 完整逐档报告的 JSON 输出路径
    #[arg(long, value_name = "FILE")]
    pub(crate) report: Option<PathBuf>,
    /// 离线可打开的 Recharts HTML 报告路径
    #[arg(long, value_name = "FILE")]
    pub(crate) html_report: Option<PathBuf>,
    /// 报告里显示的平台或实验名称
    #[arg(long)]
    pub(crate) label: Option<String>,
}

#[derive(Args, serde::Serialize)]
pub(crate) struct SweepRange {
    /// 第一档并发数
    #[arg(long, value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    pub(crate) start: usize,
    /// 最后一档并发数（包含）
    #[arg(long, value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    pub(crate) end: usize,
    /// 两档之间的并发增量
    #[arg(long, value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    pub(crate) step: usize,
}

#[derive(Args, Clone)]
pub(crate) struct BenchmarkArgs {
    /// 被压测的网关地址，例如 http://127.0.0.1:9000
    #[arg(long)]
    pub(crate) gateway: String,
    /// 网关要求的 API Key（Bearer），留空则不携带
    #[arg(long)]
    pub(crate) api_key: Option<String>,
    /// 强制使用 HTTP/2（HTTPS 使用 TLS 协商，HTTP 使用明文直连）
    #[arg(long, conflicts_with = "disable_keepalive")]
    pub(crate) http2: bool,
    /// 每次 HTTP/1.1 请求使用新连接
    #[arg(long)]
    pub(crate) disable_keepalive: bool,
    /// 压测时长（秒）
    #[arg(long, default_value_t = 15, value_parser = clap::value_parser!(u64).range(1..))]
    pub(crate) duration_secs: u64,
    /// 预热时长（秒），预热数据不计入统计
    #[arg(long, default_value_t = 2)]
    pub(crate) warmup_secs: u64,
    /// 目标每秒请求数（开环，按计划时刻发送），0 表示闭环不限速
    #[arg(long, default_value_t = 0.0)]
    pub(crate) rps: f64,
    /// 流式请求占比（0-100），默认使用样本的 stream 字段或 100
    #[arg(long, value_parser = clap::value_parser!(u8).range(0..=100))]
    pub(crate) stream_percent: Option<u8>,
    /// 单请求超时（秒），包含读完整个响应体
    #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..))]
    pub(crate) timeout_secs: u64,
    /// 允许的最大失败率（0–100%，开环含丢弃）；超限时退出码为 1
    #[arg(long, value_name = "PERCENT", value_parser = parse_failure_rate)]
    pub(crate) max_failure_rate: Option<f64>,
    /// prompt 字符数（单条 user 消息长度）
    #[arg(long, default_value_t = 256)]
    pub(crate) prompt_chars: usize,
    /// 每次请求体随机化（绕过网关/上游的响应缓存）
    #[arg(long, default_value_t = false)]
    pub(crate) vary_payload: bool,
    /// 单个 Chat Completions JSON 请求样本，包含非空 messages 数组
    #[arg(long, value_name = "FILE", conflicts_with_all = ["prompt_chars", "vary_payload"])]
    pub(crate) body_file: Option<PathBuf>,
    /// 网关接受的模型 ID，默认使用样本的 model 字段或 mock-stream-1
    #[arg(long, value_parser = parse_model)]
    pub(crate) model: Option<String>,
    /// 采样温度（temperature）
    #[arg(long)]
    pub(crate) temperature: Option<f64>,
    /// 核采样概率（top_p）
    #[arg(long)]
    pub(crate) top_p: Option<f64>,
    /// 生成多条候选回复（n）
    #[arg(long)]
    pub(crate) n: Option<u32>,
    /// 频率惩罚（frequency_penalty）
    #[arg(long)]
    pub(crate) frequency_penalty: Option<f64>,
    /// 存在惩罚（presence_penalty）
    #[arg(long)]
    pub(crate) presence_penalty: Option<f64>,
    /// 可选：网关进程的 /metrics（或自定义指标端点）URL，结束后抓取并入报告
    #[arg(long)]
    pub(crate) gateway_metrics_url: Option<String>,
    /// oha 风格实时统计面板（每秒刷新）
    #[arg(long, default_value_t = false)]
    pub(crate) progress: bool,
}

fn parse_model(value: &str) -> Result<String, &'static str> {
    if value.trim().is_empty() {
        return Err("模型 ID 不能为空");
    }
    Ok(value.to_owned())
}

fn parse_failure_rate(value: &str) -> Result<f64, &'static str> {
    let rate = value
        .parse::<f64>()
        .map_err(|_| "失败率必须是 0 到 100 的数值")?;
    if !(0.0..=100.0).contains(&rate) {
        return Err("失败率必须是 0 到 100 的数值");
    }
    Ok(rate)
}

#[cfg(test)]
mod tests {
    use super::Cli;

    #[test]
    fn selects_the_argument_group_for_the_invocation() {
        let base = ["benchmark_openapi", "--gateway", "http://127.0.0.1:9000"];
        assert!(matches!(Cli::try_parse_from(base), Ok(Cli::Single(_))));
        let sweep = [
            "benchmark_openapi",
            "sweep",
            "--gateway",
            "http://127.0.0.1:9000",
            "--start",
            "100",
            "--end",
            "1000",
            "--step",
            "100",
        ];
        assert!(matches!(Cli::try_parse_from(sweep), Ok(Cli::Sweep(_))));
    }
}
