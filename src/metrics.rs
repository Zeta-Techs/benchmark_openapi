use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use hdrhistogram::Histogram;
use reqwest::{StatusCode, Version};
use serde::Serialize;

use crate::request::ReqError;

const HIST_MAX_US: u64 = 3_600_000_000;
/// 报告中线性直方图的分桶数。
pub(crate) const HIST_BUCKETS: usize = 10;
#[derive(Default)]
pub(crate) struct Counters {
    pub(crate) sent: AtomicU64,
    pub(crate) done: AtomicU64,
    pub(crate) stream_reqs: AtomicU64,
    pub(crate) unary_reqs: AtomicU64,
    pub(crate) bytes: AtomicU64,
    pub(crate) prompt_tokens: AtomicU64,
    pub(crate) completion_tokens: AtomicU64,
    pub(crate) err_http: AtomicU64,
    pub(crate) err_transport: AtomicU64,
    pub(crate) err_protocol: AtomicU64,
    pub(crate) status_codes: StatusCounts,
    pub(crate) http_versions: HttpVersions,
    pub(crate) error_reasons: ErrorReasons,
    /// 成功但响应里没有 usage 的请求数，此时 token 统计不完整。
    pub(crate) missing_usage: AtomicU64,
    /// 开环：因调度器等待并发许可而排队的计划请求数，含其中被丢弃的请求。
    pub(crate) queued: AtomicU64,
}

impl Counters {
    pub(crate) fn errors(&self) -> u64 {
        self.err_http.load(Ordering::Relaxed)
            + self.err_transport.load(Ordering::Relaxed)
            + self.err_protocol.load(Ordering::Relaxed)
    }

    pub(crate) fn record_error(&self, error: &ReqError) {
        let reasons = &self.error_reasons;
        let (category, reason) = match error {
            ReqError::Http(status, _) => {
                let reason = if *status == StatusCode::TOO_MANY_REQUESTS {
                    &reasons.http_429
                } else if status.is_server_error() {
                    &reasons.http_5xx
                } else {
                    &reasons.http_other
                };
                (&self.err_http, reason)
            }
            ReqError::Transport(e) | ReqError::StreamRead(e) => {
                let reason = if e.is_timeout() {
                    &reasons.timeout
                } else if e.is_connect() {
                    &reasons.connect
                } else if matches!(error, ReqError::StreamRead(_)) {
                    &reasons.stream_interrupted
                } else {
                    &reasons.transport_other
                };
                (&self.err_transport, reason)
            }
            ReqError::StreamIncomplete(_) => (&self.err_protocol, &reasons.stream_interrupted),
            ReqError::Protocol(_) => (&self.err_protocol, &reasons.protocol_other),
        };
        category.fetch_add(1, Ordering::Relaxed);
        reason.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Default, Serialize)]
pub(crate) struct ErrorReasons {
    http_429: AtomicU64,
    http_5xx: AtomicU64,
    http_other: AtomicU64,
    timeout: AtomicU64,
    connect: AtomicU64,
    transport_other: AtomicU64,
    stream_interrupted: AtomicU64,
    protocol_other: AtomicU64,
}

pub(crate) struct StatusCounts([AtomicU64; 1000]);

impl Default for StatusCounts {
    fn default() -> Self {
        Self([const { AtomicU64::new(0) }; 1000])
    }
}

impl StatusCounts {
    pub(crate) fn record(&self, status: StatusCode) {
        self.0[usize::from(status.as_u16())].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> BTreeMap<usize, u64> {
        self.0
            .iter()
            .enumerate()
            .filter_map(|(status, count)| {
                let count = count.load(Ordering::Relaxed);
                (count > 0).then_some((status, count))
            })
            .collect()
    }
}

#[derive(Default)]
pub(crate) struct HttpVersions {
    http_10: AtomicU64,
    http_11: AtomicU64,
    http_2: AtomicU64,
    other: AtomicU64,
}

impl HttpVersions {
    pub(crate) fn record(&self, version: Version) {
        let count = match version {
            Version::HTTP_10 => &self.http_10,
            Version::HTTP_11 => &self.http_11,
            Version::HTTP_2 => &self.http_2,
            _ => &self.other,
        };
        count.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> BTreeMap<&'static str, u64> {
        [
            ("1.0", &self.http_10),
            ("1.1", &self.http_11),
            ("2", &self.http_2),
            ("other", &self.other),
        ]
        .into_iter()
        .filter_map(|(version, count)| {
            let count = count.load(Ordering::Relaxed);
            (count > 0).then_some((version, count))
        })
        .collect()
    }
}

/// 延迟直方图：写入需要互斥，单次持锁只做一次 record，开销可忽略。
pub(crate) struct Hists {
    pub(crate) e2e: Mutex<Histogram<u64>>,
    pub(crate) ttfb: Mutex<Histogram<u64>>,
    pub(crate) ttft: Mutex<Histogram<u64>>,
    pub(crate) dispatch_delay: Mutex<Histogram<u64>>,
    pub(crate) request_e2e: Mutex<Histogram<u64>>,
}

impl Hists {
    pub(crate) fn new() -> Self {
        let h = || Mutex::new(Histogram::new_with_max(HIST_MAX_US, 3).unwrap());
        Self {
            e2e: h(),
            ttfb: h(),
            ttft: h(),
            dispatch_delay: h(),
            request_e2e: h(),
        }
    }
}

pub(crate) fn record(h: &Mutex<Histogram<u64>>, d: Duration) {
    h.lock().unwrap().saturating_record(d.as_micros() as u64);
}
pub(crate) fn linear_buckets(h: &Histogram<u64>, n: usize) -> Vec<(u64, u64)> {
    if h.is_empty() {
        return Vec::new();
    }
    let (lo, hi) = (h.min(), h.max());
    let span = (hi - lo).max(1) as f64;
    let mut out: Vec<(u64, u64)> = (1..=n)
        .map(|i| (lo + ((hi - lo) as f64 * i as f64 / n as f64) as u64, 0))
        .collect();
    for v in h.iter_recorded() {
        let x = v.value_iterated_to().saturating_sub(lo) as f64;
        let idx = ((x / span) * n as f64) as usize;
        out[idx.min(n - 1)].1 += v.count_at_value();
    }
    out
}
