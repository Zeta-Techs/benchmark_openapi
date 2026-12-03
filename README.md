# benchmark_openapi

OpenAI Chat Completions 协议的压测客户端。**压测目标是真实网关**（`--gateway`），[`mock-stream`](../mock-stream) 仅作为网关背后的上游，需自行启动。

## 构建

```bash
cargo build --release
```

## 用法

最小用法（假设网关已在 `http://127.0.0.1:9000` 就绪）：

```bash
./target/release/benchmark_openapi --gateway http://127.0.0.1:9000
```

指定模型并开启鉴权、限速与结果导出：

```bash
./target/release/benchmark_openapi \
  --gateway https://api.example.com \
  --api-key sk-xxx \
  --model gpt-4o-mini \
  --rps 200 --concurrency 512 \
  --duration-secs 60 --warmup-secs 5 \
  --out results/run.json --chart results/run.png --progress
```

将 `gpt-4o-mini` 换成网关接受的模型 ID。流式和非流式请求都会发送这个 ID，控制台摘要和 JSON 报告的 `config.model` 也会记录它。省略 `--model` 时使用 `mock-stream-1`。

## 逐档并发压测

使用 `sweep` 比较不同并发数下的吞吐量、延迟和失败率。

```bash
./target/release/benchmark_openapi sweep \
  --gateway http://127.0.0.1:9000 \
  --start 100 --end 1000 --step 100 \
  --duration-secs 15 --warmup-secs 2 \
  --label '平台 A' \
  --report results/platform-a.json \
  --html-report results/platform-a.html
```

这个命令依次测量 100、200、…、1000 并发。每档独立创建连接池、预热和计量，等在途请求结束后再开始下一档。步长未整除范围时仍会测 `--end`，例如 `--start 100 --end 250 --step 100` 测量 100、200、250。

每档默认用闭环打满该档并发。指定 `--rps` 时，各档使用同一个目标请求速率，并逐档提高在途请求上限。`--body-file`、`--model`、`--api-key`、`--http2` 等参数沿用单次压测的用法。设置 `--max-failure-rate` 时，命令会先跑完所有档位并写出报告，任一档未达标时以退出码 `1` 结束。

- `--report FILE` 写出版本化 JSON。`stages` 按并发递增排列，每项保留单次压测的完整报告结构，可用 `stages[].config.concurrency` 对齐不同平台的结果。
- `--html-report FILE` 生成独立的 HTML 文件，可直接离线打开。使用 Recharts 切换查看请求吞吐、端到端／首字节／首 token 延迟分位数、失败率和 token 吞吐趋势。图下方列出各档关键数值。
- `--label` 在两种报告中记录平台或实验名称。两个报告选项可独立使用，输出目录会自动创建。

若修改了图表组件 `report-ui/report.jsx`，在重新构建 Rust 二进制前运行 `npm --prefix report-ui ci && npm --prefix report-ui run build` 更新内嵌脚本。已检入的脚本供普通 Rust 构建直接使用。

## 真实请求样本和预检

将请求保存为单个 JSON 对象，例如 `request.json`。

```json
{
  "model": "gpt-4o-mini",
  "messages": [
    {"role": "system", "content": "用简洁的中文回答。"},
    {"role": "user", "content": "介绍一下 HTTP/2 的多路复用。"}
  ],
  "max_completion_tokens": 128,
  "stream": true
}
```

先用样本发送一次 Chat Completions 请求，检查路由、响应和 token 用量。

```bash
./target/release/benchmark_openapi \
  --gateway http://127.0.0.1:9000 \
  --body-file request.json --requests 1 --out results/preflight.json
```

`--requests 1` 跳过预热和定时调度。预检沿用正式压测的响应校验，失败时退出码为 `1`，并保留已指定的 JSON 报告。响应带 `usage` 时，摘要会显示 token 数。省略 `--requests` 后即可使用同一个样本做定时压测。

样本须包含非空 `messages` 数组。显式传入的 `--model`、`--stream-percent` 和采样参数优先于文件中的对应字段。省略相应参数时，模型和流式模式沿用样本中的 `model` 和 `stream`。两者都缺省时使用 `mock-stream-1` 和全流式。样本里的消息、输出 token 上限和工具定义会原样传给网关。流式请求保留样本中的 `stream_options`，缺省时请求返回 `usage`。非流式请求会移除 `stream_options`。`--body-file` 与 `--prompt-chars`、`--vary-payload` 互斥。

## HTTP 协议与连接复用

默认使用 HTTP/1.1 并复用连接。加 `--disable-keepalive` 可测试每次请求使用新连接时的开销。加 `--http2` 则要求网关使用 HTTP/2。HTTPS 通过 TLS 的 ALPN 扩展选择 `h2`，明文 HTTP 端点须支持直接建立 HTTP/2 连接（h2c）。

```bash
./target/release/benchmark_openapi \
  --gateway https://api.example.com \
  --body-file request.json --http2 \
  --rps 20 --concurrency 32 --out results/http2.json
```

`--concurrency` 控制同时进行的请求数。HTTP/1.1 的每个在途请求占一条连接，HTTP/2 的多个请求可以共用一条连接。JSON 的 `config.http_version` 记录请求使用的协议，`throughput.http_versions` 按实际收到的响应版本计数。

## 关键参数

| 参数 | 默认 | 说明 |
|---|---|---|
| `--gateway` | — | 被压测的网关地址（必填） |
| `--api-key` | — | Bearer Key，留空不携带 |
| `--requests` | — | 传 `1` 进入单请求预检 |
| `--body-file FILE` | — | 从 JSON 文件读取 Chat Completions 请求样本 |
| `--http2` | false | 强制使用 HTTP/2 |
| `--disable-keepalive` | false | 禁止复用 HTTP/1.1 连接，与 `--http2` 互斥 |
| `--duration-secs` | 15 | 计量窗口时长 |
| `--warmup-secs` | 2 | 预热时长，不计入统计 |
| `--concurrency` | 16 | 闭环：worker 数；开环：最大在途请求数 |
| `--rps` | 0 | 开环目标请求速率；0 = 闭环打满 |
| `--stream-percent` | 样本中的 `stream`，缺省为 100 | 流式请求占比（0–100），0 表示全非流式 |
| `--timeout-secs` | 300 | 单请求超时，含读完整个响应体（连接超时另为 min(10s, 该值)） |
| `--max-failure-rate PERCENT` | — | 最大失败率，取值 0–100，例如 `--max-failure-rate 1` 表示最多允许 1% |
| `--prompt-chars` | 256 | 单条 user 消息长度 |
| `--vary-payload` | false | 每次请求体带随机 nonce，绕过网关/上游缓存 |
| `--model` | 样本中的 `model`，缺省为 `mock-stream-1` | 模型名 |
| `--temperature` / `--top-p` / `--n` / `--frequency-penalty` / `--presence-penalty` | 样本中的值 | OpenAI 可选字段，可以通过命令行覆盖 |
| `--gateway-metrics-url` | — | 网关自身指标端点（JSON），结束后抓取并入报告 |
| `--out` | — | 结果 JSON 输出路径 |
| `--chart` | — | 延迟分位数柱状图 PNG 输出路径 |
| `--progress` | false | oha 风格实时统计面板（每秒刷新） |

## 计量口径

- **闭环**（`--rps 0`）：每个 worker 上一个请求结束才发下一个，吞吐 ≈ 并发数 / 延迟。
- **开环**（`--rps N`）：按固定间隔的计划时刻发请求，不等前一个返回。延迟**从计划时刻起算**，因并发上限排队、发送滞后的时间都计入（避免 coordinated omission 低估尾延迟）。
  - `requests_scheduled` = `requests_sent` + `dropped`。`dropped` 是截止时仍未发起的计划请求。`queued_for_concurrency` 统计调度器等待并发许可期间排队的计划请求，包含其中被丢弃的请求。
  - `success_rate_scheduled_pct` = 成功数 / 计划数 × 100。闭环没有独立的计划数，这两个计划相关字段为 `null`。
- **统计范围**：计量窗口为 `[warmup, warmup + duration)`。窗口内计划且已发起的请求即使在截止之后返回，也完整计入成败。`requests_completed` = `requests_done`（成功）+ `requests_error`，`success_rate_sent_pct` = 成功数 / 发起数 × 100。各项速率以 `window_secs` 为分母，等待在途请求返回的时间记为 `drain_secs`。
- **成功判定**：2xx 且响应完整。以下记为错误并分类：
  - `http`：非 2xx 状态码；
  - `transport`：连接失败、超时、读取中断；
  - `protocol`：JSON 无法解析、响应带 `error` 对象、非流式缺 `choices`、流式未以 `data: [DONE]` 结束。
- `status_codes` 统计已经收到响应头的最终 HTTP 状态码，包含随后发生读取或协议错误的响应。`error_reasons` 对每次请求失败记录一种原因，包括 429、5xx、其他 HTTP 错误、超时、连接失败、流中断和其他读写或协议错误。流式读超时计入 `timeout`，流式读取中断或缺少 `[DONE]` 计入 `stream_interrupted`。
- **失败阈值**。开环失败率 =（请求错误数 + 丢弃数）/ 计划数 × 100，闭环失败率 = 错误数 / 发起数 × 100。分母为零时，报告中的失败率为 `null`。设定 `--max-failure-rate` 后，失败率超限或无法计算时退出码为 `1`，已指定的 JSON 报告仍会写出并记录 `failure_threshold.passed`。失败率等于阈值时通过。
- 成功但没有 `usage` 的响应计入 `missing_usage`，token 均值只按带 usage 的请求计算。

## 输出

控制台摘要 + 完整 JSON（`--out`）+ 延迟图表 PNG（`--chart`），包含：

- **吞吐与错误**：计划、发起、完成、成功、失败、排队、丢弃数，以及成功率、失败率、HTTP 状态码和失败原因分布。还包含请求速率、响应体 MB/s、流式和非流式请求数。
- **延迟**（微秒，HDR 直方图，超过 1 小时按上限记录）：
  - `e2e`：端到端；
  - `ttfb`：响应头到达；
  - `ttft`：首个模型输出 delta（`content` / `reasoning_content` / `tool_calls`）到达，仅流式；
  - `dispatch_delay`：计划时刻到客户端发起请求，仅开环，含并发排队和调度滞后。已发起的失败请求也计入，丢弃请求无样本；
  - `request_e2e`：客户端发起请求到校验完成功响应，仅开环。`e2e`、`ttfb`、`ttft` 和 `request_e2e` 都只统计成功请求；
  - 每项含 min/p50/p90/p95/p99/max/mean 与 10 段线性直方图 `buckets`。
- **tokens**：usage 中的 prompt/completion 总量、每请求均值、每秒速率
- **drain_secs**：计量结束后等待窗口内请求全部返回的时间
- **gateway_metrics**：若提供 `--gateway-metrics-url`，附网关自身指标便于互证瓶颈

## 实时统计面板（oha 风格）

加 `--progress` 后，计量期间每秒清屏刷新：

```
=== 实时统计 (6.0s) ===
请求: 6000 已发送 / 5936 完成 / 0 错误 / 64 在途
吞吐: 989.3 req/s, 2.96 MB/s
模式: 6000 流式 / 0 非流式
端到端延迟 (µs): p50=107 p95=300 p99=1106 max=15983
首 token延迟 (µs): p50=101 p95=285 p99=1041 max=15975
直方图 (e2e): █▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁
```

## 示例结果

以下是**客户端直连 mock-stream 上游**（无网关，`token_delay_ms=8`，Apple Silicon 单机）的基线，用于确认客户端自身不是瓶颈，不代表任何网关的性能：

| 场景 | 参数 | req/s | e2e p99 | TTFT 均值 |
|---|---|---|---|---|
| `unary_closed` | 非流式，64 并发 | 68582 | 2.8 ms | — |
| `unary_open_5k` | 非流式，开环 5000 rps，64 并发 | 5000 | 2.2 ms | — |
| `stream_closed` | 流式，64 并发 | 17.1 | 3.95 s | 9.8 ms |
| `stream_open_20` | 流式，开环 20 rps，128 并发 | 20.0 | 3.89 s | 11.3 ms |
