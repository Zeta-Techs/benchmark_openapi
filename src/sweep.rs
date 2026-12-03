use std::fs;
use std::io::{BufWriter, Write};
use std::iter;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use flate2::read::GzDecoder;
use serde::Serialize;

use crate::cli::{SweepArgs, SweepRange};
use crate::report::{Report, print_report};
use crate::request::RequestBodies;
use crate::runner;

#[derive(Serialize)]
struct SweepReport {
    schema_version: u32,
    label: Option<String>,
    sweep: SweepRange,
    stages: Vec<Report>,
}

impl SweepRange {
    fn levels(&self) -> impl Iterator<Item = usize> {
        (self.start..self.end)
            .step_by(self.step)
            .chain(iter::once(self.end))
    }
}

pub(crate) async fn run(args: SweepArgs) -> Result<()> {
    if args.range.start > args.range.end {
        bail!("--start 必须小于或等于 --end");
    }
    if args.benchmark.rps > 0.0 && args.range.end > tokio::sync::Semaphore::MAX_PERMITS {
        bail!(
            "开环并发上限不得超过 {}",
            tokio::sync::Semaphore::MAX_PERMITS
        );
    }
    let bodies = RequestBodies::new(&args.benchmark)?;
    let json_path = prepare_path(args.report.as_deref())?;
    let html_path = prepare_path(args.html_report.as_deref())?;
    if json_path.is_some() && json_path == html_path {
        bail!("--report 和 --html-report 必须使用不同的文件路径");
    }

    let mut stages = Vec::new();
    for concurrency in args.range.levels() {
        println!("\n=== 并发数 {concurrency} ===");
        let stage = runner::measure(args.benchmark.clone(), bodies.clone(), concurrency, None)
            .await
            .with_context(|| format!("并发数 {concurrency} 压测失败"))?;
        print_report(&stage);
        stages.push(stage);
    }
    let report = SweepReport {
        schema_version: 1,
        label: args.label,
        sweep: args.range,
        stages,
    };
    if let Some(path) = json_path {
        write_report(&path, |out| {
            serde_json::to_writer_pretty(&mut *out, &report)?;
            writeln!(out)?;
            Ok(())
        })?;
    }
    if let Some(path) = html_path {
        write_report(&path, |out| write_html(out, &report))?;
    }
    let failed = report
        .stages
        .iter()
        .filter(|stage| stage.failure_threshold_failed())
        .count();
    if failed > 0 {
        bail!("{failed} 档未达到 --max-failure-rate 阈值，详情见各档压测摘要");
    }
    Ok(())
}

fn prepare_path(path: Option<&Path>) -> Result<Option<PathBuf>> {
    let Some(path) = path else { return Ok(None) };
    let name = path.file_name().context("输出路径需要包含文件名")?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent).with_context(|| format!("创建报告目录 {}", parent.display()))?;
    let parent = parent
        .canonicalize()
        .with_context(|| format!("读取报告目录 {}", parent.display()))?;
    let output = parent.join(name);
    let output = output.canonicalize().unwrap_or(output);
    if output.try_exists()? && !output.is_file() {
        bail!("报告路径须指向普通文件：{}", output.display());
    }
    Ok(Some(output))
}

fn write_report(path: &Path, write: impl FnOnce(&mut dyn Write) -> Result<()>) -> Result<()> {
    (|| -> Result<()> {
        let parent = path.parent().context("报告路径缺少父目录")?;
        let mut temp = tempfile::NamedTempFile::new_in(parent)?;
        {
            let mut out = BufWriter::new(temp.as_file_mut());
            write(&mut out)?;
            out.flush()?;
        }
        temp.persist(path)?;
        Ok(())
    })()
    .with_context(|| format!("写入报告 {}", path.display()))?;
    eprintln!("报告已写入 {}", path.display());
    Ok(())
}

fn write_html(out: &mut dyn Write, report: &SweepReport) -> Result<()> {
    const TEMPLATE: &str = include_str!("../report-ui/report.html");
    const BUNDLE: &[u8] = include_bytes!("../report-ui/report.js.gz");
    let (header, rest) = TEMPLATE
        .split_once("<!--DATA-->")
        .context("报告模板缺少数据标记")?;
    let (body, footer) = rest
        .split_once("<!--BUNDLE-->")
        .context("报告模板缺少图表脚本标记")?;
    // 避免报告数据中的 </script> 提前关闭标签。
    let data = serde_json::to_string(report)?.replace('<', "\\u003c");
    out.write_all(header.as_bytes())?;
    out.write_all(data.as_bytes())?;
    out.write_all(body.as_bytes())?;
    std::io::copy(&mut GzDecoder::new(BUNDLE), out)?;
    out.write_all(footer.as_bytes())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::SweepRange;

    #[test]
    fn levels_include_the_end_once() {
        for (start, end, step, expected) in [
            (100, 1000, 100, (1..=10).map(|n| n * 100).collect()),
            (100, 250, 100, vec![100, 200, 250]),
            (100, 101, 200, vec![100, 101]),
            (100, 100, 100, vec![100]),
            (
                usize::MAX - 1,
                usize::MAX,
                2,
                vec![usize::MAX - 1, usize::MAX],
            ),
        ] {
            assert_eq!(
                SweepRange { start, end, step }.levels().collect::<Vec<_>>(),
                expected
            );
        }
    }
}
