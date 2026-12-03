use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use hdrhistogram::Histogram;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use serde_json::Value;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::cli::{BenchmarkArgs, SingleArgs};
use crate::metrics::{self, Counters, Hists};
use crate::report::{self, Report};
use crate::request::{self, Mode, RequestBodies};
use crate::schedule::OpenSchedule;

pub(crate) struct Shared {
    pub(crate) cli: BenchmarkArgs,
    pub(crate) concurrency: usize,
    pub(crate) requests: Option<u64>,
    pub(crate) bodies: RequestBodies,
    pub(crate) url: String,
    pub(crate) counters: Counters,
    pub(crate) hists: Hists,
    pub(crate) client: reqwest::Client,
    pub(crate) seq: AtomicU64,
    /// 所有在途请求数（含预热与排空阶段），供实时面板展示。
    pub(crate) in_flight: AtomicI64,
    pub(crate) measure_start: Instant,
    pub(crate) measure_end: Instant,
    pub(crate) open_schedule: Option<OpenSchedule>,
}

impl Shared {
    pub(crate) fn in_window(&self, t: Instant) -> bool {
        t >= self.measure_start && t < self.measure_end
    }
}

fn client_builder(cli: &BenchmarkArgs, concurrency: usize) -> reqwest::ClientBuilder {
    let timeout = Duration::from_secs(cli.timeout_secs);
    reqwest::Client::builder()
        .pool_max_idle_per_host(if cli.disable_keepalive {
            0
        } else {
            concurrency
        })
        .tcp_nodelay(true)
        .connect_timeout(timeout.min(Duration::from_secs(10)))
        .timeout(timeout)
}

pub(crate) async fn run(args: SingleArgs) -> Result<()> {
    let bodies = RequestBodies::new(&args.benchmark)?;
    let report = measure(args.benchmark, bodies, args.concurrency, args.requests).await?;
    report::print_report(&report);
    if let Some(path) = &args.out {
        std::fs::write(path, serde_json::to_string_pretty(&report)?)
            .with_context(|| format!("write report to {path}"))?;
        eprintln!("report written to {path}");
    }
    if args.requests.is_some() && report.throughput["requests_done"].as_u64() == Some(0) {
        bail!("单请求预检失败，详情见压测摘要");
    }
    if let Some(path) = &args.chart {
        report::draw_latency_chart(&report, path)
            .with_context(|| format!("draw chart to {path}"))?;
        eprintln!("chart written to {path}");
    }
    if report.failure_threshold_failed() {
        bail!("未达到 --max-failure-rate 阈值，详情见压测摘要");
    }

    Ok(())
}

pub(crate) async fn measure(
    cli: BenchmarkArgs,
    bodies: RequestBodies,
    concurrency: usize,
    requests: Option<u64>,
) -> Result<Report> {
    if !(cli.rps.is_finite() && cli.rps >= 0.0) {
        bail!("--rps 必须是非负有限数");
    }

    if cli.rps > 0.0 && requests.is_none() && concurrency > Semaphore::MAX_PERMITS {
        bail!("开环并发上限不得超过 {}", Semaphore::MAX_PERMITS);
    }
    let builder = client_builder(&cli, concurrency);
    let client = if cli.http2 {
        builder.http2_prior_knowledge()
    } else {
        builder.http1_only()
    }
    .build()
    .context("build http client")?;

    let preflight = requests.is_some();
    let start = Instant::now();
    let (measure_start, measure_end) = if preflight {
        (start, start)
    } else {
        let measure_start = start
            .checked_add(Duration::from_secs(cli.warmup_secs))
            .context("预热时长过大")?;
        let measure_end = measure_start
            .checked_add(Duration::from_secs(cli.duration_secs))
            .context("计量时长过大")?;
        (measure_start, measure_end)
    };
    let open_schedule = (!preflight && cli.rps > 0.0)
        .then(|| OpenSchedule::new(start, measure_start, measure_end, cli.rps))
        .transpose()?;
    let shared = Arc::new(Shared {
        url: format!("{}/v1/chat/completions", cli.gateway.trim_end_matches('/')),
        counters: Counters::default(),
        hists: Hists::new(),
        client,
        cli,
        concurrency,
        requests,
        bodies,
        seq: AtomicU64::new(0),
        in_flight: AtomicI64::new(0),
        measure_start,
        measure_end,
        open_schedule,
    });

    let (window, drain) = if preflight {
        let mut rng = SmallRng::from_rng(&mut rand::rng());
        let mode = request::pick_mode(shared.bodies.stream_percent, &mut rng);
        let body = shared
            .bodies
            .for_request(&shared.cli, &mut rng, &shared.seq, mode);
        let scheduled = Instant::now();
        issue(&shared, mode, body, scheduled).await;
        (scheduled.elapsed(), Duration::ZERO)
    } else {
        let mut tasks = JoinSet::new();
        if let Some(schedule) = shared.open_schedule {
            tasks.spawn(open_loop(shared.clone(), schedule));
        } else {
            for _ in 0..shared.concurrency {
                tasks.spawn(closed_worker(shared.clone()));
            }
        }

        tokio::time::sleep_until(measure_start.into()).await;
        let progress = shared.cli.progress.then(|| spawn_progress(shared.clone()));
        tokio::time::sleep_until(measure_end.into()).await;
        if let Some(h) = progress {
            h.abort();
        }
        while let Some(r) = tasks.join_next().await {
            r.context("worker panicked")?;
        }
        (
            measure_end.duration_since(measure_start),
            measure_end.elapsed(),
        )
    };

    // 指标端点可以使用与压测目标不同的 HTTP 版本。
    let gateway_metrics = match &shared.cli.gateway_metrics_url {
        Some(url) if shared.cli.http2 => {
            let metrics_client = client_builder(&shared.cli, concurrency)
                .build()
                .context("build metrics client")?;
            report::fetch_json(&metrics_client, url).await
        }
        Some(url) => report::fetch_json(&shared.client, url).await,
        None => None,
    };

    Ok(report::build_report(
        &shared,
        window,
        drain,
        gateway_metrics,
    ))
}

/// 闭环 worker：上一个请求结束才发下一个，吞吐由 并发数 / 延迟 决定。
async fn closed_worker(sh: Arc<Shared>) {
    // SmallRng 是 Send 的（ThreadRng 不是），可安全跨 await 持有。
    let mut rng = SmallRng::from_rng(&mut rand::rng());
    loop {
        let mode = request::pick_mode(sh.bodies.stream_percent, &mut rng);
        let body = sh.bodies.for_request(&sh.cli, &mut rng, &sh.seq, mode);
        let now = Instant::now();
        if now >= sh.measure_end {
            break;
        }
        issue(&sh, mode, body, now).await;
    }
}

/// 开环调度器按计划时刻发请求，到计量窗口结束停止发起新请求。
async fn open_loop(sh: Arc<Shared>, schedule: OpenSchedule) {
    let sem = Arc::new(Semaphore::new(sh.concurrency));
    let mut rng = SmallRng::from_rng(&mut rand::rng());
    let mut in_flight = JoinSet::new();
    let mut queued_until = schedule.first_measured;
    for index in 0..schedule.end {
        let scheduled = schedule.tick(index).expect("tick inside schedule");
        if scheduled > Instant::now() {
            tokio::time::sleep_until(scheduled.into()).await;
        }
        if Instant::now() >= sh.measure_end {
            break;
        }
        let permit = match sem.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                let wait = sem.clone().acquire_owned();
                let result = tokio::time::timeout_at(sh.measure_end.into(), wait).await;
                let wait_end = if result.is_ok() {
                    Instant::now().min(sh.measure_end)
                } else {
                    sh.measure_end
                };
                // 等并发许可时到期的后续计划也在排队。每个计划时刻只计一次。
                let first = index.max(queued_until);
                let end = schedule.first_at_or_after(wait_end, first).max(index + 1);
                if end > first {
                    sh.counters.queued.fetch_add(end - first, Ordering::Relaxed);
                    queued_until = end;
                }
                match result {
                    Ok(permit) => permit.expect("semaphore closed"),
                    Err(_) => break,
                }
            }
        };
        if Instant::now() >= sh.measure_end {
            break;
        }
        let mode = request::pick_mode(sh.bodies.stream_percent, &mut rng);
        let body = sh.bodies.for_request(&sh.cli, &mut rng, &sh.seq, mode);
        let sh = sh.clone();
        in_flight.spawn(async move {
            issue(&sh, mode, body, scheduled).await;
            drop(permit);
        });
        // 及时回收已结束的任务，避免 JoinSet 无限增长。
        while let Some(result) = in_flight.try_join_next() {
            result.expect("request task failed");
        }
    }
    while let Some(result) = in_flight.join_next().await {
        result.expect("request task failed");
    }
}

/// 发起请求，记录计划时刻到发起、完成的延迟。
async fn issue(sh: &Shared, mode: Mode, body: Arc<Value>, scheduled: Instant) {
    let started = Instant::now();
    let preflight = sh.requests.is_some();
    if !preflight && started >= sh.measure_end {
        return;
    }
    let dispatch_delay = started.saturating_duration_since(scheduled);
    let counted = preflight || sh.in_window(scheduled);
    let c = &sh.counters;
    if counted {
        c.sent.fetch_add(1, Ordering::Relaxed);
        if sh.open_schedule.is_some() {
            metrics::record(&sh.hists.dispatch_delay, dispatch_delay);
        }
        match mode {
            Mode::Stream => c.stream_reqs.fetch_add(1, Ordering::Relaxed),
            Mode::Unary => c.unary_reqs.fetch_add(1, Ordering::Relaxed),
        };
    }
    sh.in_flight.fetch_add(1, Ordering::Relaxed);
    let outcome = request::run_request(sh, mode, &body, scheduled, counted).await;
    sh.in_flight.fetch_sub(1, Ordering::Relaxed);
    if !counted {
        return;
    }
    match outcome {
        Ok(r) => {
            c.done.fetch_add(1, Ordering::Relaxed);
            c.bytes.fetch_add(r.bytes, Ordering::Relaxed);
            match r.usage {
                Some((p, comp)) => {
                    c.prompt_tokens.fetch_add(p, Ordering::Relaxed);
                    c.completion_tokens.fetch_add(comp, Ordering::Relaxed);
                }
                None => {
                    c.missing_usage.fetch_add(1, Ordering::Relaxed);
                }
            }
            metrics::record(&sh.hists.e2e, r.e2e);
            if sh.open_schedule.is_some() {
                metrics::record(&sh.hists.request_e2e, r.e2e.saturating_sub(dispatch_delay));
            }
            metrics::record(&sh.hists.ttfb, r.ttfb);
            if let Some(ttft) = r.ttft {
                metrics::record(&sh.hists.ttft, ttft);
            }
        }
        Err(e) => {
            c.record_error(&e);
            // 仅打印前几个错误样本，避免刷屏。
            if c.errors() <= 5 {
                eprintln!("[error] {e}");
            }
        }
    }
}

/// oha 风格实时统计：清屏打印完整面板，包含直方图分位数、错误数、吞吐等。
fn spawn_progress(sh: Arc<Shared>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.tick().await;
        loop {
            tick.tick().await;
            let c = &sh.counters;
            let elapsed = sh.measure_start.elapsed().as_secs_f64();
            let sent = c.sent.load(Ordering::Relaxed);
            let done = c.done.load(Ordering::Relaxed);
            let errors = c.errors();
            let bytes = c.bytes.load(Ordering::Relaxed) as f64;
            let stream = c.stream_reqs.load(Ordering::Relaxed);
            let unary = c.unary_reqs.load(Ordering::Relaxed);
            let in_flight = sh.in_flight.load(Ordering::Relaxed);

            // 先拷贝直方图再释放锁，避免打印期间阻塞请求记录延迟。
            let e2e = sh.hists.e2e.lock().unwrap().clone();
            let (first_label, first) = if stream > 0 {
                ("首 token", sh.hists.ttft.lock().unwrap().clone())
            } else {
                ("首字节", sh.hists.ttfb.lock().unwrap().clone())
            };

            // 清屏 + 光标归位
            eprint!("\x1b[2J\x1b[H");
            eprintln!("=== 实时统计 ({elapsed:.1}s) ===");
            eprintln!("请求: {sent} 已发送 / {done} 完成 / {errors} 错误 / {in_flight} 在途");
            eprintln!(
                "吞吐: {:.1} req/s, {:.2} MB/s",
                done as f64 / elapsed,
                bytes / elapsed / 1e6
            );
            eprintln!("模式: {stream} 流式 / {unary} 非流式");
            eprintln!("端到端延迟 (µs): {}", quantiles_line(&e2e));
            eprintln!("{first_label}延迟 (µs): {}", quantiles_line(&first));
            eprintln!("直方图 (e2e): {}", histogram_sparkline(&e2e));
        }
    })
}

fn quantiles_line(h: &Histogram<u64>) -> String {
    format!(
        "p50={} p95={} p99={} max={}",
        h.value_at_quantile(0.5),
        h.value_at_quantile(0.95),
        h.value_at_quantile(0.99),
        h.max()
    )
}

/// 生成 ASCII 直方图，直观展示延迟分布（oha 风格）。
fn histogram_sparkline(h: &Histogram<u64>) -> String {
    let bars = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
    let counts = metrics::linear_buckets(h, 20);
    let Some(max_count) = counts.iter().map(|&(_, c)| c).max() else {
        return "无数据".to_string();
    };
    counts
        .iter()
        .map(|&(_, c)| bars[((c as f64 / max_count as f64) * (bars.len() - 1) as f64) as usize])
        .collect()
}
