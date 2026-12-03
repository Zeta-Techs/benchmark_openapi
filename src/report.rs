use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Result, bail};
use hdrhistogram::Histogram;
use plotters::prelude::*;
use serde::Serialize;
use serde_json::{Value, json};

use crate::metrics::{HIST_BUCKETS, linear_buckets};
use crate::runner::Shared;
use crate::schedule::OpenSchedule;

pub(crate) async fn fetch_json(client: &reqwest::Client, url: &str) -> Option<Value> {
    let resp = client.get(url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    resp.json::<Value>().await.ok()
}

#[derive(Serialize)]
pub(crate) struct Report {
    pub(crate) config: Value,
    /// 计量窗口长度；各项速率 = 窗口内计划发送的请求的累计量 / 窗口长度。
    pub(crate) window_secs: f64,
    /// 窗口结束后等待窗口内请求全部返回的时间。
    pub(crate) drain_secs: f64,
    pub(crate) throughput: Value,
    pub(crate) latency_us: Value,
    pub(crate) tokens: Value,
    pub(crate) gateway_metrics: Option<Value>,
    pub(crate) failure_threshold: Option<FailureThreshold>,
}

impl Report {
    pub(crate) fn failure_threshold_failed(&self) -> bool {
        self.failure_threshold
            .as_ref()
            .is_some_and(|threshold| !threshold.passed)
    }
}

#[derive(Serialize)]
pub(crate) struct FailureThreshold {
    pub(crate) max_pct: f64,
    pub(crate) passed: bool,
}

fn percent(numerator: u64, denominator: u64) -> Option<f64> {
    (denominator > 0).then(|| 100.0 * numerator as f64 / denominator as f64)
}

fn hist_json(h: &Histogram<u64>) -> Value {
    let buckets: Vec<Value> = linear_buckets(h, HIST_BUCKETS)
        .into_iter()
        .map(|(le, count)| json!({"le": le, "count": count}))
        .collect();
    json!({
        "count": h.len(),
        "min": h.min(),
        "p50": h.value_at_quantile(0.50),
        "p90": h.value_at_quantile(0.90),
        "p95": h.value_at_quantile(0.95),
        "p99": h.value_at_quantile(0.99),
        "max": h.max(),
        "mean": h.mean(),
        "buckets": buckets,
    })
}

pub(crate) fn build_report(
    sh: &Shared,
    window: Duration,
    drain: Duration,
    gateway_metrics: Option<Value>,
) -> Report {
    let c = &sh.counters;
    let cli = &sh.cli;
    let preflight = sh.requests.is_some();
    let request = &sh.bodies.unary;
    let secs = window.as_secs_f64().max(1e-9);
    let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
    let sent = load(&c.sent);
    let done = load(&c.done);
    let errors = c.errors();
    let scheduled = sh.open_schedule.map(OpenSchedule::measured_count);
    let dropped = scheduled.map_or(0, |count| count - sent);
    let failure_rate = percent(errors + dropped, scheduled.unwrap_or(sent));
    let prompt = load(&c.prompt_tokens) as f64;
    let completion = load(&c.completion_tokens) as f64;
    let total = prompt + completion;
    let bytes = load(&c.bytes) as f64;
    // 只有带 usage 的请求才贡献 token，均值按它们计算。
    let with_usage = (done - load(&c.missing_usage)).max(1) as f64;

    Report {
        config: json!({
            "gateway": cli.gateway,
            "requests": sh.requests,
            "duration_secs": (!preflight).then_some(cli.duration_secs),
            "warmup_secs": if preflight { 0 } else { cli.warmup_secs },
            "concurrency": if preflight { 1 } else { sh.concurrency },
            "rps": if preflight { 0.0 } else { cli.rps },
            "http_version": if cli.http2 { "2" } else { "1.1" },
            "disable_keepalive": cli.disable_keepalive,
            "stream_percent": sh.bodies.stream_percent,
            "timeout_secs": cli.timeout_secs,
            "body_file": cli.body_file.as_ref().map(|path| path.display().to_string()),
            "prompt_chars": cli.body_file.is_none().then_some(cli.prompt_chars),
            "vary_payload": cli.vary_payload,
            "model": request["model"],
            "temperature": request["temperature"],
            "top_p": request["top_p"],
            "n": request["n"],
            "frequency_penalty": request["frequency_penalty"],
            "presence_penalty": request["presence_penalty"],
            "max_tokens": request["max_tokens"],
            "max_completion_tokens": request["max_completion_tokens"],
        }),
        window_secs: secs,
        drain_secs: drain.as_secs_f64(),
        throughput: json!({
            "requests_scheduled": scheduled,
            "requests_sent": sent,
            "requests_completed": done + errors,
            "requests_done": done,
            "requests_error": errors,
            "success_rate_sent_pct": percent(done, sent),
            "success_rate_scheduled_pct": scheduled.and_then(|count| percent(done, count)),
            "failure_rate_pct": failure_rate,
            "errors": {
                "http": load(&c.err_http),
                "transport": load(&c.err_transport),
                "protocol": load(&c.err_protocol),
            },
            "status_codes": c.status_codes.snapshot(),
            "http_versions": c.http_versions.snapshot(),
            "error_reasons": c.error_reasons,
            "stream_requests": load(&c.stream_reqs),
            "unary_requests": load(&c.unary_reqs),
            "missing_usage": load(&c.missing_usage),
            "queued_for_concurrency": load(&c.queued),
            "dropped": dropped,
            "sent_per_sec": sent as f64 / secs,
            "req_per_sec": done as f64 / secs,
            "err_per_sec": errors as f64 / secs,
            "response_mb_per_sec": bytes / secs / 1e6,
        }),
        latency_us: json!({
            "e2e": hist_json(&sh.hists.e2e.lock().unwrap()),
            "ttfb": hist_json(&sh.hists.ttfb.lock().unwrap()),
            "ttft": hist_json(&sh.hists.ttft.lock().unwrap()),
            "dispatch_delay": scheduled.map(|_| hist_json(&sh.hists.dispatch_delay.lock().unwrap())),
            "request_e2e": scheduled.map(|_| hist_json(&sh.hists.request_e2e.lock().unwrap())),
        }),
        tokens: json!({
            "prompt_total": prompt,
            "completion_total": completion,
            "total": total,
            "prompt_per_req": prompt / with_usage,
            "completion_per_req": completion / with_usage,
            "completion_per_sec": completion / secs,
            "total_per_sec": total / secs,
        }),
        gateway_metrics,
        failure_threshold: cli.max_failure_rate.map(|max_pct| FailureThreshold {
            max_pct,
            passed: failure_rate.is_some_and(|rate| rate <= max_pct),
        }),
    }
}

fn format_percent(value: &Value) -> String {
    value
        .as_f64()
        .map_or_else(|| "N/A".to_owned(), |rate| format!("{rate:.2}%"))
}

fn print_counts(label: &str, counts: &Value) {
    if let Some(counts) = counts.as_object() {
        for (key, count) in counts {
            if count.as_u64().is_some_and(|count| count > 0) {
                println!("  {label} {key}: {count}");
            }
        }
    }
}

pub(crate) fn print_report(r: &Report) {
    let t = &r.throughput;
    let l = &r.latency_us;
    let tok = &r.tokens;
    let f = |v: &Value| v.as_f64().unwrap_or(0.0);
    let secs = r.window_secs;
    let done = f(&t["requests_done"]);
    let errors = f(&t["requests_error"]);
    let bytes = f(&t["response_mb_per_sec"]) * secs * 1e6;

    // oha 风格最终报告
    println!("\nSummary:");
    println!("  Model:         {}", r.config["model"]);
    if r.config["requests"].as_u64() == Some(1) {
        let mode = if t["stream_requests"].as_u64() == Some(1) {
            "streaming"
        } else {
            "non-streaming"
        };
        println!("  Preflight:     {mode}");
        if done > f(&t["missing_usage"]) {
            println!(
                "  Usage:         {:.0} prompt / {:.0} completion tokens",
                f(&tok["prompt_total"]),
                f(&tok["completion_total"])
            );
        }
    }
    println!(
        "  HTTP requested: {}",
        r.config["http_version"].as_str().unwrap_or_default()
    );
    print_counts("HTTP version", &t["http_versions"]);
    if let Some(scheduled) = t["requests_scheduled"].as_u64() {
        println!("  Scheduled:     {scheduled}");
        println!("  Queued:        {}", t["queued_for_concurrency"]);
        println!("  Dropped:       {}", t["dropped"]);
        println!(
            "  Success/scheduled: {}",
            format_percent(&t["success_rate_scheduled_pct"])
        );
    }
    println!(
        "  Sent:          {} ({:.1} req/s)",
        t["requests_sent"],
        f(&t["sent_per_sec"])
    );
    println!(
        "  Completed:     {} ({} successful)",
        t["requests_completed"], t["requests_done"]
    );
    println!(
        "  Success/sent:  {}",
        format_percent(&t["success_rate_sent_pct"])
    );
    println!(
        "  Failure rate:  {}",
        format_percent(&t["failure_rate_pct"])
    );
    if let Some(threshold) = &r.failure_threshold {
        let verdict = if threshold.passed { "PASS" } else { "FAIL" };
        println!(
            "  Threshold:     {verdict} (max failure rate {}%)",
            threshold.max_pct
        );
    }
    println!(
        "  Window:        {secs:.2} secs (+{:.2} secs drain)",
        r.drain_secs
    );
    println!("  Slowest:       {:.4} secs", f(&l["e2e"]["max"]) / 1e6);
    println!("  Fastest:       {:.4} secs", f(&l["e2e"]["min"]) / 1e6);
    println!("  Average:       {:.4} secs", f(&l["e2e"]["mean"]) / 1e6);
    println!("  Requests/sec:  {:.1}", f(&t["req_per_sec"]));
    println!("  Total data:    {:.2} MiB", bytes / 1024.0 / 1024.0);
    println!("  Size/request:  {:.0} B", bytes / done.max(1.0));
    println!(
        "  Tokens/sec:    {:.0} completion, {:.0} total",
        f(&tok["completion_per_sec"]),
        f(&tok["total_per_sec"])
    );

    print_counts("HTTP", &t["status_codes"]);
    if errors > 0.0 {
        let e = &t["errors"];
        println!(
            "\nErrors: {} http / {} transport / {} protocol",
            e["http"], e["transport"], e["protocol"]
        );
        print_counts("Reason", &t["error_reasons"]);
    }
    if f(&t["missing_usage"]) > 0.0 {
        println!(
            "\n[warn] {} 个成功响应缺少 usage，token 统计不完整",
            t["missing_usage"]
        );
    }
    if f(&t["dropped"]) > 0.0 {
        println!(
            "\n[warn] {} 个计划请求在计量窗口结束前未能发出（dropped）",
            t["dropped"]
        );
    }
    for (label, key) in [
        ("Dispatch delay", "dispatch_delay"),
        ("Request E2E", "request_e2e"),
    ] {
        if f(&l[key]["count"]) > 0.0 {
            println!("  {label} p95: {:.3} ms", f(&l[key]["p95"]) / 1e3);
        }
    }

    println!("\nResponse time histogram (e2e):");
    if let Some(buckets) = l["e2e"]["buckets"].as_array() {
        let max_count = buckets.iter().map(|b| f(&b["count"])).fold(1.0, f64::max);
        for b in buckets {
            let count = f(&b["count"]);
            let bar = "■".repeat((count / max_count * 32.0).round() as usize);
            println!("  {:.4} secs [{count}] |{bar}", f(&b["le"]) / 1e6);
        }
    }

    println!("\nLatency distribution (e2e):");
    for key in ["p50", "p90", "p95", "p99"] {
        println!("  {key} in {:.4} secs", f(&l["e2e"][key]) / 1e6);
    }

    println!("\nDetails (average):");
    println!("  TTFB:          {:.4} secs", f(&l["ttfb"]["mean"]) / 1e6);
    if f(&l["ttft"]["count"]) > 0.0 {
        println!("  TTFT:          {:.4} secs", f(&l["ttft"]["mean"]) / 1e6);
    }
    println!("  E2E:           {:.4} secs", f(&l["e2e"]["mean"]) / 1e6);

    if let Some(g) = &r.gateway_metrics {
        println!("\n网关 /metrics:");
        println!("{}", serde_json::to_string_pretty(g).unwrap_or_default());
    }
}

/// 画 e2e / ttfb / ttft 的 p50/p95/p99 柱状图，空的直方图（如非流式的 ttft）跳过。
pub(crate) fn draw_latency_chart(report: &Report, path: &str) -> Result<()> {
    let bars: Vec<(String, u64, RGBColor)> = [("e2e", BLUE), ("ttfb", GREEN), ("ttft", RED)]
        .into_iter()
        .filter(|(k, _)| report.latency_us[*k]["count"].as_u64().unwrap_or(0) > 0)
        .flat_map(|(k, color)| {
            let h = &report.latency_us[k];
            ["p50", "p95", "p99"].map(|q| (format!("{k} {q}"), h[q].as_u64().unwrap_or(0), color))
        })
        .collect();
    if bars.is_empty() {
        bail!("no latency samples to chart");
    }
    let max_y = bars.iter().map(|(_, v, _)| *v).max().unwrap_or(0).max(1);
    // 顶部留白给柱顶标签。
    let top = max_y + max_y / 6 + 1;

    let root = BitMapBackend::new(path, (1024, 480)).into_drawing_area();
    root.fill(&WHITE)?;
    // 文本只用 ASCII：ttf 后端在系统缺 CJK 字体时会把中文渲染成空白。
    let mut chart = ChartBuilder::on(&root)
        .caption("Latency percentiles (us)", ("sans-serif", 28))
        .margin(20)
        .x_label_area_size(10)
        .y_label_area_size(70)
        .build_cartesian_2d(0f64..bars.len() as f64, 0u64..top)?;
    chart
        .configure_mesh()
        .disable_x_mesh()
        .x_labels(0)
        .y_desc("microseconds")
        .draw()?;

    for (i, (label, v, color)) in bars.iter().enumerate() {
        let x = i as f64;
        chart.draw_series(std::iter::once(Rectangle::new(
            [(x + 0.1, 0), (x + 0.9, *v)],
            color.filled(),
        )))?;
        chart.draw_series(std::iter::once(Text::new(
            format!("{label}: {v}"),
            (x + 0.1, *v + top / 20),
            ("sans-serif", 12).into_font(),
        )))?;
    }

    root.present()?;
    Ok(())
}
