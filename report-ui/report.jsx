import React, { useState } from 'react';
import { createRoot } from 'react-dom/client';
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';

const number = new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 3 });
const format = value => value == null ? '—' : number.format(value);
const colors = ['#5140ad', '#a0471b', '#147677'];

function latencySeries(prefix) {
  return ['p50', 'p95', 'p99'].map(quantile => ({ key: `${prefix}_${quantile}`, name: quantile }));
}

const metrics = {
  throughput: { title: '请求吞吐量', unit: '请求/秒', series: [
    { key: 'done_rate', name: '成功' }, { key: 'sent_rate', name: '发起' },
  ] },
  e2e: { title: '端到端延迟', unit: 'ms', series: latencySeries('e2e') },
  ttfb: { title: '首字节延迟', unit: 'ms', series: latencySeries('ttfb') },
  ttft: { title: '首 token 延迟', unit: 'ms', series: latencySeries('ttft') },
  failure: { title: '失败率', unit: '%', series: [{ key: 'failure', name: '失败率' }] },
  tokens: { title: 'Token 吞吐量', unit: 'token/秒', series: [
    { key: 'completion_rate', name: '输出' }, { key: 'total_rate', name: '输入 + 输出' },
  ] },
};

function chartPoint(stage) {
  const t = stage.throughput;
  const hasUsage = t.requests_done > t.missing_usage;
  const point = {
    concurrency: stage.config.concurrency,
    sent_rate: t.sent_per_sec,
    done_rate: t.req_per_sec,
    failure: t.failure_rate_pct,
    completion_rate: hasUsage ? stage.tokens.completion_per_sec : null,
    total_rate: hasUsage ? stage.tokens.total_per_sec : null,
  };
  for (const kind of ['e2e', 'ttfb', 'ttft']) {
    const histogram = stage.latency_us[kind];
    for (const quantile of ['p50', 'p95', 'p99']) {
      point[`${kind}_${quantile}`] = histogram.count > 0 ? histogram[quantile] / 1000 : null;
    }
  }
  return point;
}

function Trend({ points }) {
  const [metric, setMetric] = useState('throughput');
  const { title, unit, series } = metrics[metric];
  const hasData = points.some(point => series.some(({ key }) => point[key] != null));
  const axisTicks = points.length <= 8
    ? points.map(point => point.concurrency)
    : Array.from({ length: 8 }, (_, i) => points[Math.round(i * (points.length - 1) / 7)].concurrency);
  const first = points[0].concurrency;
  const last = points[points.length - 1].concurrency;
  const xDomain = first === last ? [first - 1, first + 1] : [first, last];
  return (
    <section className="trend" aria-labelledby="trend-title">
      <header className="section-header">
        <h2 id="trend-title">并发趋势</h2>
        <label className="metric-picker">
          指标
          <select value={metric} onChange={event => setMetric(event.target.value)}>
            {Object.entries(metrics).map(([key, { title }]) => <option key={key} value={key}>{title}</option>)}
          </select>
        </label>
      </header>
      <div className="plot" aria-label={title} role="group">
        <p className="chart-unit">{title}（{unit}）</p>
        {hasData ? (
          <>
            <ResponsiveContainer width="100%" height="100%" minWidth={0}>
              <LineChart data={points} margin={{ top: 12, right: 18, bottom: 9, left: 0 }} accessibilityLayer>
                <CartesianGrid vertical={false} stroke="#dce2ee" />
                <XAxis dataKey="concurrency" type="number" domain={xDomain} ticks={axisTicks}
                  interval="preserveStartEnd" tickFormatter={format} minTickGap={13} tickMargin={9}
                  stroke="#53617f" axisLine={{ stroke: '#a3aec7' }} tickLine={false} />
                <YAxis domain={metric === 'failure' ? [0, 100] : [0, 'auto']} width={61}
                  stroke="#53617f" tickFormatter={format} axisLine={false} tickLine={false} />
                <Tooltip labelFormatter={value => `${format(value)} 并发`}
                  formatter={value => `${format(value)} ${unit}`} isAnimationActive={false} />
                {series.map(({ key, name }, i) => (
                  <Line key={key} dataKey={key} name={name} type="linear" stroke={colors[i]}
                    strokeWidth={2.5} strokeDasharray={['', '6 4', '2 4'][i]}
                    dot={{ r: 3, fill: colors[i] }} activeDot={{ r: 5 }} isAnimationActive={false} />
                ))}
              </LineChart>
            </ResponsiveContainer>
          </>
        ) : <p className="empty-chart" role="status">该指标没有样本。请选择其他指标。</p>}
        {hasData && (
          <div className="chart-footer">
            <ul className="legend" aria-label="图例">
              {series.map(({ key, name }, i) => (
                <li key={key}><span style={{ color: colors[i], borderStyle: ['solid', 'dashed', 'dotted'][i] }} />{name}</li>
              ))}
            </ul>
            <span>并发数</span>
          </div>
        )}
      </div>
    </section>
  );
}

function Stages({ points }) {
  const columns = [
    ['concurrency', '并发数'], ['done_rate', '成功请求/秒'], ['sent_rate', '发起请求/秒'],
    ['e2e_p95', '端到端 p95 (ms)'], ['ttft_p95', '首 token p95 (ms)'],
    ['failure', '失败率 (%)'], ['completion_rate', '输出 token/秒'],
  ];
  return (
    <section>
      <h2 id="stages-title">各档摘要</h2>
      <div className="table-scroll" tabIndex={0} role="region" aria-labelledby="stages-title">
        <table>
          <thead><tr>{columns.map(([key, title]) => <th key={key} scope="col">{title}</th>)}</tr></thead>
          <tbody>{points.map(point => (
            <tr key={point.concurrency}>
              <th scope="row">{format(point.concurrency)}</th>
              {columns.slice(1).map(([key]) => <td key={key}>{format(point[key])}</td>)}
            </tr>
          ))}</tbody>
        </table>
      </div>
    </section>
  );
}

function App({ report }) {
  const { sweep, stages, label } = report;
  if (!stages.length) return <p role="status">报告中没有已完成的并发档位。</p>;
  const config = stages[0].config;
  const points = stages.map(chartPoint);
  return (
    <>
      <header className="report-header">
        <h1>并发压测报告</h1>
        {label && <p className="report-label">{label}</p>}
        <p className="target">{config.gateway}</p>
        <dl className="run-details">
          <div><dt>并发范围</dt><dd>{format(sweep.start)}–{format(sweep.end)} · 步长 {format(sweep.step)}</dd></div>
          <div><dt>档位</dt><dd>{format(stages.length)} 档 · 每档 {format(config.duration_secs)} 秒</dd></div>
          <div><dt>模式</dt><dd>{config.rps > 0 ? `开环 · ${format(config.rps)} 请求/秒` : '闭环'}</dd></div>
          <div><dt>模型</dt><dd>{config.model}</dd></div>
        </dl>
      </header>
      <Trend points={points} />
      <Stages points={points} />
    </>
  );
}

const report = JSON.parse(document.getElementById('report-data').textContent);
createRoot(document.getElementById('report')).render(<App report={report} />);
