use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use rand::Rng;
use reqwest::{StatusCode, Version};
use serde_json::{Value, json};

use crate::cli::BenchmarkArgs;
use crate::runner::Shared;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Unary,
    Stream,
}

pub(crate) fn pick_mode(stream_percent: u8, rng: &mut impl Rng) -> Mode {
    match stream_percent {
        0 => Mode::Unary,
        100 => Mode::Stream,
        percent if rng.random_range(0..100u8) < percent => Mode::Stream,
        _ => Mode::Unary,
    }
}

#[derive(Clone)]
pub(crate) struct RequestBodies {
    pub(crate) stream_percent: u8,
    pub(crate) unary: Arc<Value>,
    pub(crate) stream: Arc<Value>,
}

impl RequestBodies {
    pub(crate) fn new(cli: &BenchmarkArgs) -> Result<Self> {
        let mut body: Value = if let Some(path) = &cli.body_file {
            let data =
                std::fs::read(path).with_context(|| format!("读取请求样本 {}", path.display()))?;
            serde_json::from_slice(&data)
                .with_context(|| format!("解析请求样本 {}", path.display()))?
        } else {
            json!({"messages": [{"role": "user", "content": synthetic_prompt(cli.prompt_chars, None)}]})
        };
        let fields = body.as_object_mut().context("请求样本必须是 JSON 对象")?;
        if !fields
            .get("messages")
            .and_then(Value::as_array)
            .is_some_and(|messages| !messages.is_empty())
        {
            bail!("请求样本的 messages 必须是非空数组");
        }
        if let Some(model) = &cli.model {
            fields.insert("model".into(), json!(model));
        } else if let Some(model) = fields.get("model") {
            let model = model.as_str().context("请求样本的 model 必须是字符串")?;
            if model.trim().is_empty() {
                bail!("请求样本的 model 不能为空");
            }
        } else {
            fields.insert("model".into(), json!("mock-stream-1"));
        }
        let stream_percent = match (cli.stream_percent, fields.get("stream")) {
            (Some(percent), _) => percent,
            (None, Some(Value::Bool(stream))) => {
                if *stream {
                    100
                } else {
                    0
                }
            }
            (None, Some(_)) => bail!("请求样本的 stream 必须是布尔值"),
            (None, None) => 100,
        };

        for (key, override_value) in [
            ("temperature", json!(cli.temperature)),
            ("top_p", json!(cli.top_p)),
            ("n", json!(cli.n)),
            ("frequency_penalty", json!(cli.frequency_penalty)),
            ("presence_penalty", json!(cli.presence_penalty)),
        ] {
            if !override_value.is_null() {
                fields.insert(key.into(), override_value);
            }
        }

        let mut unary = body.clone();
        unary["stream"] = json!(false);
        unary
            .as_object_mut()
            .expect("JSON object")
            .remove("stream_options");
        body["stream"] = json!(true);
        body.as_object_mut()
            .expect("JSON object")
            .entry("stream_options")
            .or_insert_with(|| json!({"include_usage": true}));
        Ok(Self {
            stream_percent,
            unary: Arc::new(unary),
            stream: Arc::new(body),
        })
    }

    pub(crate) fn for_request(
        &self,
        cli: &BenchmarkArgs,
        rng: &mut impl Rng,
        seq: &AtomicU64,
        mode: Mode,
    ) -> Arc<Value> {
        let template = match mode {
            Mode::Unary => &self.unary,
            Mode::Stream => &self.stream,
        };
        if cli.vary_payload {
            let mut body = (**template).clone();
            let nonce = (seq.fetch_add(1, Ordering::Relaxed), rng.random::<u64>());
            body["messages"][0]["content"] = json!(synthetic_prompt(cli.prompt_chars, Some(nonce)));
            Arc::new(body)
        } else {
            template.clone()
        }
    }
}

fn synthetic_prompt(prompt_chars: usize, nonce: Option<(u64, u64)>) -> String {
    let mut content = match nonce {
        Some((n, random)) => format!("nonce-{n}-{random:016x} "),
        None => "benchmark prompt ".to_owned(),
    };
    let len = prompt_chars.max(content.len());
    while content.len() < len {
        content.push_str("lorem ipsum dolor sit amet ");
    }
    content.truncate(len);
    content
}

#[derive(Debug)]
pub(crate) enum ReqError {
    /// 非 2xx 状态码，附响应体片段。
    Http(StatusCode, String),
    /// 连接、超时或非流式读取失败。
    Transport(reqwest::Error),
    StreamRead(reqwest::Error),
    /// 响应已到 EOF，但缺少 [DONE]；记录已读取的字节数。
    StreamIncomplete(u64),
    /// JSON 无法解析、携带 error 对象等协议错误。
    Protocol(String),
}

impl fmt::Display for ReqError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http(status, body) => write!(f, "gateway status {status}: {body}"),
            Self::Transport(e) => write!(f, "transport: {e}"),
            Self::StreamRead(e) => write!(f, "stream read: {e}"),
            Self::StreamIncomplete(bytes) => {
                write!(f, "stream ended without [DONE] after {bytes} bytes")
            }
            Self::Protocol(msg) => write!(f, "protocol: {msg}"),
        }
    }
}

impl From<reqwest::Error> for ReqError {
    fn from(e: reqwest::Error) -> Self {
        Self::Transport(e)
    }
}

#[derive(Debug)]
pub(crate) struct ReqOutcome {
    pub(crate) e2e: Duration,
    /// 响应头到达。
    pub(crate) ttfb: Duration,
    /// 首个模型输出 delta 到达（仅流式）。
    pub(crate) ttft: Option<Duration>,
    pub(crate) bytes: u64,
    /// (prompt_tokens, completion_tokens)，响应中没有 usage 时为 None。
    pub(crate) usage: Option<(u64, u64)>,
}

pub(crate) async fn run_request(
    sh: &Shared,
    mode: Mode,
    body: &Value,
    scheduled: Instant,
    counted: bool,
) -> Result<ReqOutcome, ReqError> {
    let mut req = sh.client.post(&sh.url).json(body);
    if sh.cli.disable_keepalive {
        req = req.header(reqwest::header::CONNECTION, "close");
    }
    if let Some(key) = &sh.cli.api_key {
        req = req.bearer_auth(key);
    }
    let resp = req.send().await?;
    let ttfb = scheduled.elapsed();
    let status = resp.status();
    if counted {
        sh.counters.status_codes.record(status);
        sh.counters.http_versions.record(resp.version());
    }
    if sh.cli.http2 && resp.version() != Version::HTTP_2 {
        return Err(ReqError::Protocol(format!(
            "expected HTTP/2, got {:?}",
            resp.version()
        )));
    }
    if !status.is_success() {
        let text = resp.text().await.unwrap_or_default();
        return Err(ReqError::Http(status, text.chars().take(200).collect()));
    }
    match mode {
        Mode::Unary => read_unary(resp, scheduled, ttfb).await,
        Mode::Stream => read_stream(resp, scheduled, ttfb).await,
    }
}

async fn read_unary(
    resp: reqwest::Response,
    scheduled: Instant,
    ttfb: Duration,
) -> Result<ReqOutcome, ReqError> {
    let raw = resp.bytes().await?;
    let v: Value = serde_json::from_slice(&raw)
        .map_err(|e| ReqError::Protocol(format!("invalid JSON body: {e}")))?;
    if let Some(err) = v.get("error") {
        return Err(ReqError::Protocol(format!("error object: {err}")));
    }
    if !v.get("choices").is_some_and(Value::is_array) {
        return Err(ReqError::Protocol("response without choices".into()));
    }
    Ok(ReqOutcome {
        e2e: scheduled.elapsed(),
        ttfb,
        ttft: None,
        bytes: raw.len() as u64,
        usage: extract_usage(&v),
    })
}

async fn read_stream(
    resp: reqwest::Response,
    scheduled: Instant,
    ttfb: Duration,
) -> Result<ReqOutcome, ReqError> {
    let mut ttft = None;
    let mut bytes = 0u64;
    let mut usage = None;
    let mut stream = resp.bytes_stream();
    let mut buf: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(ReqError::StreamRead)?;
        bytes += chunk.len() as u64;
        // SSE 事件可能跨 TCP 分片：只处理完整的行，残余留在 buf 等下一个分片。
        buf.extend_from_slice(&chunk);
        let mut start = 0;
        while let Some(nl) = buf[start..].iter().position(|&b| b == b'\n') {
            let line = buf[start..start + nl].trim_ascii();
            start += nl + 1;
            // 空行、注释（": keep-alive"）、event:/id: 等字段不携带数据。
            let Some(data) = line.strip_prefix(b"data:") else {
                continue;
            };
            let data = data.trim_ascii();
            if data == b"[DONE]" {
                return Ok(ReqOutcome {
                    e2e: scheduled.elapsed(),
                    ttfb,
                    ttft,
                    bytes,
                    usage,
                });
            }
            let v: Value = serde_json::from_slice(data)
                .map_err(|e| ReqError::Protocol(format!("invalid SSE data: {e}")))?;
            if let Some(err) = v.get("error") {
                return Err(ReqError::Protocol(format!("error event: {err}")));
            }
            if ttft.is_none() && has_output_delta(&v) {
                ttft = Some(scheduled.elapsed());
            }
            if let Some(u) = extract_usage(&v) {
                usage = Some(u);
            }
        }
        buf.drain(..start);
    }
    Err(ReqError::StreamIncomplete(bytes))
}

/// chunk 是否携带模型输出（content / reasoning_content / tool_calls），用于判定首 token。
fn has_output_delta(v: &Value) -> bool {
    let Some(choices) = v.get("choices").and_then(Value::as_array) else {
        return false;
    };
    choices.iter().filter_map(|c| c.get("delta")).any(|d| {
        ["content", "reasoning_content"].iter().any(|k| {
            d.get(*k)
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
        }) || d
            .get("tool_calls")
            .and_then(Value::as_array)
            .is_some_and(|t| !t.is_empty())
    })
}

fn extract_usage(v: &Value) -> Option<(u64, u64)> {
    // 开启 include_usage 时，非末尾 chunk 的 usage 为 null。
    let u = v.get("usage").filter(|u| u.is_object())?;
    Some((
        u.get("prompt_tokens").and_then(Value::as_u64).unwrap_or(0),
        u.get("completion_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0),
    ))
}
