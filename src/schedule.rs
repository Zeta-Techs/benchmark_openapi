use std::time::{Duration, Instant};

use anyhow::{Result, bail};

#[derive(Clone, Copy)]
pub(crate) struct OpenSchedule {
    pub(crate) start: Instant,
    pub(crate) rps: f64,
    pub(crate) first_measured: u64,
    pub(crate) end: u64,
}

impl OpenSchedule {
    pub(crate) fn new(
        start: Instant,
        measure_start: Instant,
        measure_end: Instant,
        rps: f64,
    ) -> Result<Self> {
        let mut schedule = Self {
            start,
            rps,
            first_measured: 0,
            end: u64::MAX,
        };
        if schedule
            .tick(u64::MAX)
            .is_some_and(|tick| tick < measure_end)
        {
            bail!("--rps 与运行时长组合产生了过多的计划请求");
        }
        schedule.end = schedule.first_at_or_after(measure_end, 0);
        schedule.first_measured = schedule.first_at_or_after(measure_start, 0);
        Ok(schedule)
    }

    pub(crate) fn tick(self, index: u64) -> Option<Instant> {
        let offset = Duration::try_from_secs_f64(index as f64 / self.rps).ok()?;
        self.start.checked_add(offset)
    }

    // 在已有计划时刻上查找窗口边界，避免逐个补算大量未发出的请求。
    pub(crate) fn first_at_or_after(self, time: Instant, mut left: u64) -> u64 {
        let mut right = self.end;
        while left < right {
            let mid = left + (right - left) / 2;
            if self.tick(mid).is_some_and(|tick| tick < time) {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        left
    }

    pub(crate) fn measured_count(self) -> u64 {
        self.end - self.first_measured
    }
}
