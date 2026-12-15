use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
};

use anyhow::{Context, Result, ensure};
use serde::Serialize;
use tokio::time::Instant;

use super::ledger::{Budget, Retirement};

use std::time::Duration;

const SAMPLE_BUDGET_BYTES: usize = 256;
const LATENCY_CHUNK_SAMPLES: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    pub start: Instant,
    pub end: Instant,
}

impl Window {
    pub fn new(start: Instant, end: Instant) -> Result<Self> {
        ensure!(
            start < end,
            "Measurement window must have positive duration"
        );
        Ok(Self { start, end })
    }

    pub fn contains(&self, at: Instant) -> bool {
        self.start <= at && at < self.end
    }

    pub fn seconds(&self) -> f64 {
        self.end.duration_since(self.start).as_secs_f64()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Admitted,
    Committed,
    Received,
    Acked,
}

#[derive(Clone, Copy, Debug, Default)]
struct Sample {
    admitted: Option<Instant>,
    committed: Option<Instant>,
    received: Option<Instant>,
    acked: Option<Instant>,
    bytes: Option<u32>,
}

#[derive(Default)]
struct Lane {
    samples: HashMap<u64, Sample>,
    retirement: Retirement,
    latencies: Vec<u64>,
    ack_latencies: Vec<u64>,
    latency_capacity_charge: usize,
    ack_latency_capacity_charge: usize,
    messages: u64,
    raw_bytes: u64,
    committed_start: u64,
    acked_start: u64,
    committed_end: u64,
    acked_end: u64,
    pending_receive_generations: u64,
    latest_pending_receive_generation: Option<Instant>,
}

#[derive(Default)]
struct Shard(Mutex<Lane>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    SendOnly,
    ReceiveOnly,
    FullChain,
}

#[derive(Clone, Copy)]
struct SmokeWindow {
    start: Instant,
    mode: Mode,
    last_observed: Instant,
}

pub struct WindowLedger {
    lanes: Vec<Shard>,
    budget: Arc<Budget>,
    window: OnceLock<(Window, Mode)>,
    smoke: Mutex<Option<SmokeWindow>>,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct LatencySummary {
    pub samples: usize,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
}

#[derive(Debug, Serialize)]
pub struct Summary {
    pub messages: u64,
    pub raw_bytes: u64,
    pub raw_bytes_per_sec: f64,
    pub gb_per_sec: f64,
    pub gib_per_sec: f64,
    pub msg_per_sec: f64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
    pub backlog_start: u64,
    pub backlog_end: u64,
    pub backlog_slope_per_sec: f64,
    pub produce_to_receive_latency: Option<LatencySummary>,
    pub produce_to_ack_latency: Option<LatencySummary>,
}

impl WindowLedger {
    pub fn required_lane_bytes(lanes: usize) -> Result<usize> {
        lanes
            .checked_mul(std::mem::size_of::<Mutex<Lane>>())
            .context("Window lane allocation size overflow")
    }

    pub fn required_active_bytes(count: usize) -> Result<usize> {
        count
            .checked_mul(SAMPLE_BUDGET_BYTES)
            .context("Window sample allocation size overflow")
    }

    pub fn new(lane_count: usize, budget: Arc<Budget>) -> Result<Self> {
        ensure!(lane_count > 0, "At least one ledger lane is required");
        budget.reserve(Self::required_lane_bytes(lane_count)?)?;
        let mut lanes = Vec::new();
        lanes.try_reserve_exact(lane_count)?;
        lanes.resize_with(lane_count, Shard::default);
        Ok(Self {
            lanes,
            budget,
            window: OnceLock::new(),
            smoke: Mutex::new(None),
        })
    }

    pub fn begin(&self, window: Window, mode: Mode) -> Result<()> {
        ensure!(
            self.smoke
                .lock()
                .map_err(|_| anyhow::anyhow!("Smoke window lock poisoned"))?
                .is_none(),
            "Smoke measurement is already open"
        );
        ensure!(
            self.window.set((window, mode)).is_ok(),
            "Measurement window already started"
        );
        self.initialize(window, mode)
    }

    pub fn record_receive_generation(&self, count: u64, at: Instant) -> Result<()> {
        ensure!(count > 0, "Receive generation must contain messages");
        self.note_observed(at)?;
        let shard = self.lanes.first().context("Window ledger has no lanes")?;
        let mut lane = shard
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("Window ledger lane lock poisoned"))?;
        let Some((window, mode)) = self.measurement_window()? else {
            lane.pending_receive_generations = lane
                .pending_receive_generations
                .checked_add(count)
                .context("Receive generation count overflow")?;
            lane.latest_pending_receive_generation = Some(
                lane.latest_pending_receive_generation
                    .map_or(at, |known| known.max(at)),
            );
            return Ok(());
        };
        ensure!(
            mode == Mode::ReceiveOnly,
            "Receive generations require receive-only mode"
        );
        if at <= window.start {
            lane.committed_start = lane
                .committed_start
                .checked_add(count)
                .context("Backlog counter overflow")?;
        }
        if at < window.end {
            lane.committed_end = lane
                .committed_end
                .checked_add(count)
                .context("Backlog counter overflow")?;
        }
        Ok(())
    }

    pub fn open_smoke(&self, start: Instant, mode: Mode) -> Result<()> {
        ensure!(
            self.window.get().is_none(),
            "Measurement window already started"
        );
        let latest = self.latest_sample_timestamp()?.unwrap_or(start).max(start);
        let smoke = SmokeWindow {
            start,
            mode,
            last_observed: latest,
        };
        {
            let mut state = self
                .smoke
                .lock()
                .map_err(|_| anyhow::anyhow!("Smoke window lock poisoned"))?;
            ensure!(state.is_none(), "Smoke measurement already started");
            *state = Some(smoke);
        }
        let end = latest
            .checked_add(Duration::from_nanos(1))
            .context("Smoke window end overflow")?;
        self.initialize(Window::new(start, end)?, mode)
    }

    pub fn close_smoke(&self, end: Instant) -> Result<Window> {
        ensure!(
            self.window.get().is_none(),
            "Measurement window already closed"
        );
        let smoke = self
            .smoke
            .lock()
            .map_err(|_| anyhow::anyhow!("Smoke window lock poisoned"))?
            .context("Smoke measurement is not open")?;
        let minimum_end = smoke
            .last_observed
            .max(smoke.start)
            .checked_add(Duration::from_nanos(1))
            .context("Smoke window end overflow")?;
        let window = Window::new(smoke.start, end.max(minimum_end))?;
        self.window
            .set((window, smoke.mode))
            .map_err(|_| anyhow::anyhow!("Measurement window already started"))?;
        *self
            .smoke
            .lock()
            .map_err(|_| anyhow::anyhow!("Smoke window lock poisoned"))? = None;
        Ok(window)
    }

    fn initialize(&self, window: Window, mode: Mode) -> Result<()> {
        for shard in &self.lanes {
            let mut lane = shard
                .0
                .lock()
                .map_err(|_| anyhow::anyhow!("Window ledger lane lock poisoned"))?;
            for sample in lane.samples.values().copied() {
                validate_sample_order(sample, mode)?;
            }
            ensure!(
                lane.latest_pending_receive_generation
                    .is_none_or(|at| at <= window.start),
                "Pre-window receive generation opened after window start"
            );
            let (committed_start, committed_end, acked_start, acked_end) =
                lane.samples.values().try_fold(
                    (
                        lane.pending_receive_generations,
                        lane.pending_receive_generations,
                        0_u64,
                        0_u64,
                    ),
                    |mut counts, sample| {
                        if let Some(at) = sample.committed.filter(|_| mode != Mode::ReceiveOnly) {
                            if at < window.start {
                                counts.0 = counts
                                    .0
                                    .checked_add(1)
                                    .context("Backlog counter overflow")?;
                            }
                            if at < window.end {
                                counts.1 = counts
                                    .1
                                    .checked_add(1)
                                    .context("Backlog counter overflow")?;
                            }
                        }
                        if let Some(at) = sample.acked.filter(|_| mode != Mode::SendOnly) {
                            if at < window.start {
                                counts.2 = counts
                                    .2
                                    .checked_add(1)
                                    .context("Backlog counter overflow")?;
                            }
                            if at < window.end {
                                counts.3 = counts
                                    .3
                                    .checked_add(1)
                                    .context("Backlog counter overflow")?;
                            }
                        }
                        Ok::<_, anyhow::Error>(counts)
                    },
                )?;
            lane.committed_start = committed_start;
            lane.acked_start = acked_start;
            lane.committed_end = committed_end;
            lane.acked_end = acked_end;
            lane.pending_receive_generations = 0;
            lane.latest_pending_receive_generation = None;
            let completed: Vec<_> = lane
                .samples
                .iter()
                .filter_map(|(seq, sample)| is_complete(*sample, mode).then_some(*seq))
                .collect();
            for seq in completed {
                self.finalize(&mut lane, seq)?;
            }
        }
        Ok(())
    }

    fn latest_sample_timestamp(&self) -> Result<Option<Instant>> {
        let mut latest = None;
        for shard in &self.lanes {
            let lane = shard
                .0
                .lock()
                .map_err(|_| anyhow::anyhow!("Window ledger lane lock poisoned"))?;
            for sample in lane.samples.values() {
                for at in [
                    sample.admitted,
                    sample.committed,
                    sample.received,
                    sample.acked,
                ]
                .into_iter()
                .flatten()
                {
                    latest = Some(latest.map_or(at, |known: Instant| known.max(at)));
                }
            }
        }
        Ok(latest)
    }

    fn measurement_window(&self) -> Result<Option<(Window, Mode)>> {
        if let Some(measurement) = self.window.get().copied() {
            return Ok(Some(measurement));
        }
        let smoke = *self
            .smoke
            .lock()
            .map_err(|_| anyhow::anyhow!("Smoke window lock poisoned"))?;
        smoke
            .map(|smoke| {
                let end = smoke
                    .last_observed
                    .max(smoke.start)
                    .checked_add(Duration::from_nanos(1))
                    .context("Smoke window end overflow")?;
                Ok((Window::new(smoke.start, end)?, smoke.mode))
            })
            .transpose()
    }

    fn note_observed(&self, at: Instant) -> Result<()> {
        if self.window.get().is_some() {
            return Ok(());
        }
        let mut smoke = self
            .smoke
            .lock()
            .map_err(|_| anyhow::anyhow!("Smoke window lock poisoned"))?;
        if let Some(smoke) = smoke.as_mut() {
            smoke.last_observed = smoke.last_observed.max(at);
        }
        Ok(())
    }

    pub fn observe(&self, seq: u64, event: Event, at: Instant, bytes: u32) -> Result<()> {
        let lane_index = usize::try_from(seq)? % self.lanes.len();
        let lane = self
            .lanes
            .get(lane_index)
            .context("Ledger lane is unavailable")?;
        let mut lane = lane
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("Window ledger lane lock poisoned"))?;
        ensure!(
            !lane
                .retirement
                .contains(seq / u64::try_from(self.lanes.len())?),
            "Duplicate completed window sequence"
        );
        let active_mode = self.measurement_window()?.map(|(_, mode)| mode);
        let existing = lane.samples.get(&seq).copied().unwrap_or_default();
        if let Some(mode) = active_mode {
            validate_event_order(existing, event, at, mode)?;
        }
        if !lane.samples.contains_key(&seq) {
            self.budget.reserve(SAMPLE_BUDGET_BYTES)?;
            if let Err(error) = lane.samples.try_reserve(1) {
                self.budget.release(SAMPLE_BUDGET_BYTES)?;
                return Err(error.into());
            }
        }
        {
            let sample = lane.samples.entry(seq).or_default();
            ensure!(
                sample.bytes.is_none_or(|known| known == bytes),
                "Message byte count changed"
            );
            let slot = match event {
                Event::Admitted => &mut sample.admitted,
                Event::Committed => &mut sample.committed,
                Event::Received => &mut sample.received,
                Event::Acked => &mut sample.acked,
            };
            ensure!(slot.is_none(), "Duplicate window event");
            *slot = Some(at);
            sample.bytes = Some(bytes);
        }
        self.note_observed(at)?;
        if let Some((window, mode)) = self.measurement_window()? {
            let sample = lane
                .samples
                .get(&seq)
                .copied()
                .context("Window sample disappeared")?;
            if matches!(event, Event::Committed | Event::Received | Event::Acked) {
                self.count_backlog(&mut lane, event, sample, window, mode)?;
            }
            if is_complete(sample, mode) {
                self.finalize(&mut lane, seq)?;
            }
        }
        Ok(())
    }

    fn count_backlog(
        &self,
        lane: &mut Lane,
        event: Event,
        sample: Sample,
        window: Window,
        mode: Mode,
    ) -> Result<()> {
        match event {
            Event::Committed if mode != Mode::ReceiveOnly => {
                let committed = sample
                    .committed
                    .context("Missing commit timestamp for backlog event")?;
                if committed < window.start {
                    lane.committed_start = lane
                        .committed_start
                        .checked_add(1)
                        .context("Backlog counter overflow")?;
                }
                if committed < window.end {
                    lane.committed_end = lane
                        .committed_end
                        .checked_add(1)
                        .context("Backlog counter overflow")?;
                }
            }
            Event::Received => {}
            Event::Acked if mode != Mode::SendOnly => {
                let acked = sample
                    .acked
                    .context("Missing ACK timestamp for backlog event")?;
                if acked < window.start {
                    lane.acked_start = lane
                        .acked_start
                        .checked_add(1)
                        .context("Backlog counter overflow")?;
                }
                if acked < window.end {
                    lane.acked_end = lane
                        .acked_end
                        .checked_add(1)
                        .context("Backlog counter overflow")?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn finalize(&self, lane: &mut Lane, seq: u64) -> Result<()> {
        let Some((window, mode)) = self.measurement_window()? else {
            lane.samples
                .remove(&seq)
                .context("Window sample disappeared")?;
            return self.budget.release(SAMPLE_BUDGET_BYTES);
        };
        let sample = lane
            .samples
            .get(&seq)
            .copied()
            .context("Window sample disappeared")?;
        let included = in_window(sample, mode, window);
        let ack_included = in_ack_window(sample, mode, window);
        let latency = if included {
            let (start, end) = latency_endpoints(sample, mode)?;
            ensure!(end >= start, "Window latency timestamps are out of order");
            Some(u64::try_from(end.duration_since(start).as_nanos())?)
        } else {
            None
        };
        let ack_latency = if ack_included {
            let (start, end) = produce_to_ack_endpoints(sample)?;
            ensure!(end >= start, "Produce-to-ACK timestamps are out of order");
            Some(u64::try_from(end.duration_since(start).as_nanos())?)
        } else {
            None
        };
        lane.samples
            .remove(&seq)
            .context("Window sample disappeared")?;
        self.budget.release(SAMPLE_BUDGET_BYTES)?;
        lane.retirement
            .retire(seq / u64::try_from(self.lanes.len())?, &self.budget)?;
        if let Some(latency) = latency {
            self.append_latency(lane, latency, false)?;
            lane.messages = lane
                .messages
                .checked_add(1)
                .context("Message count overflow")?;
            lane.raw_bytes = lane
                .raw_bytes
                .checked_add(u64::from(
                    sample
                        .bytes
                        .context("Missing byte count for window sample")?,
                ))
                .context("Byte count overflow")?;
        }
        if let Some(ack_latency) = ack_latency {
            self.append_latency(lane, ack_latency, true)?;
        }
        Ok(())
    }

    fn append_latency(&self, lane: &mut Lane, latency: u64, ack: bool) -> Result<()> {
        let (latencies, capacity_charge) = if ack {
            (
                &mut lane.ack_latencies,
                &mut lane.ack_latency_capacity_charge,
            )
        } else {
            (&mut lane.latencies, &mut lane.latency_capacity_charge)
        };
        if latencies.len() == latencies.capacity() {
            let used_slots = *capacity_charge / std::mem::size_of::<u64>();
            let available = self.budget.limit_remaining();
            let add_slots = LATENCY_CHUNK_SAMPLES.min(available / std::mem::size_of::<u64>());
            ensure!(add_slots > 0, "Latency sample budget exceeded");
            let charge = add_slots
                .checked_mul(std::mem::size_of::<u64>())
                .context("Latency sample budget overflow")?;
            self.budget.reserve(charge)?;
            if let Err(error) = latencies.try_reserve_exact(add_slots) {
                self.budget.release(charge)?;
                return Err(error.into());
            }
            let actual_slots = latencies.capacity().saturating_sub(used_slots);
            let actual_charge = actual_slots
                .checked_mul(std::mem::size_of::<u64>())
                .context("Latency sample capacity overflow")?;
            if actual_charge > charge {
                self.budget.reserve(actual_charge - charge)?;
            } else if actual_charge < charge {
                self.budget.release(charge - actual_charge)?;
            }
            *capacity_charge = capacity_charge
                .checked_add(actual_charge)
                .context("Latency sample capacity overflow")?;
        }
        latencies.push(latency);
        Ok(())
    }

    pub fn summarize(&self, window: Window, mode: Mode) -> Result<Summary> {
        if self.window.get().is_none() {
            ensure!(
                self.smoke
                    .lock()
                    .map_err(|_| anyhow::anyhow!("Smoke window lock poisoned"))?
                    .is_none(),
                "Close smoke measurement before summarizing"
            );
            self.begin(window, mode)?;
        }
        ensure!(
            self.window.get() == Some(&(window, mode)),
            "Summary window differs from measurement window"
        );
        let mut lanes = Vec::new();
        lanes.try_reserve_exact(self.lanes.len())?;
        for shard in &self.lanes {
            let mut lane = shard
                .0
                .lock()
                .map_err(|_| anyhow::anyhow!("Window ledger lane lock poisoned"))?;
            let incomplete: Vec<_> = lane.samples.keys().copied().collect();
            for seq in incomplete {
                lane.samples
                    .remove(&seq)
                    .context("Window sample disappeared")?;
                self.budget.release(SAMPLE_BUDGET_BYTES)?;
            }
            lane.latencies.sort_unstable();
            lane.ack_latencies.sort_unstable();
            lanes.push(lane);
        }
        let messages = lanes.iter().try_fold(0_u64, |total, lane| {
            total
                .checked_add(lane.messages)
                .context("Message count overflow")
        })?;
        ensure!(
            messages > 0,
            "Measurement window contains no completed messages"
        );
        let raw_bytes = lanes.iter().try_fold(0_u64, |total, lane| {
            total
                .checked_add(lane.raw_bytes)
                .context("Byte count overflow")
        })?;
        let committed_start = lanes.iter().try_fold(0_u64, |total, lane| {
            total
                .checked_add(lane.committed_start)
                .context("Backlog counter overflow")
        })?;
        let acked_start = lanes.iter().try_fold(0_u64, |total, lane| {
            total
                .checked_add(lane.acked_start)
                .context("Backlog counter overflow")
        })?;
        let committed_end = lanes.iter().try_fold(0_u64, |total, lane| {
            total
                .checked_add(lane.committed_end)
                .context("Backlog counter overflow")
        })?;
        let acked_end = lanes.iter().try_fold(0_u64, |total, lane| {
            total
                .checked_add(lane.acked_end)
                .context("Backlog counter overflow")
        })?;
        let entries_start = committed_start;
        let entries_end = committed_end;
        let (acks_start, acks_end) = if mode == Mode::SendOnly {
            (0, 0)
        } else {
            (acked_start, acked_end)
        };
        let backlog_start = entries_start
            .checked_sub(acks_start)
            .context("Acknowledgments exceed entered backlog at window start")?;
        let backlog_end = entries_end
            .checked_sub(acks_end)
            .context("Acknowledgments exceed entered backlog at window end")?;
        let latency_slices: Vec<_> = lanes.iter().map(|lane| lane.latencies.as_slice()).collect();
        let primary_latency = summarize_latency_slices(&latency_slices)?;
        let produce_to_receive_latency = (mode == Mode::FullChain).then_some(primary_latency);
        let produce_to_ack_latency = if mode == Mode::FullChain {
            let ack_slices: Vec<_> = lanes
                .iter()
                .map(|lane| lane.ack_latencies.as_slice())
                .collect();
            Some(summarize_latency_slices(&ack_slices)?)
        } else {
            None
        };
        let elapsed = window.seconds();
        ensure!(
            elapsed > 0.0,
            "Measurement window must have positive duration"
        );
        let raw_bytes_per_sec = raw_bytes as f64 / elapsed;
        Ok(Summary {
            messages,
            raw_bytes,
            raw_bytes_per_sec,
            gb_per_sec: raw_bytes_per_sec / 1_000_000_000.0,
            gib_per_sec: raw_bytes_per_sec / 1_073_741_824.0,
            msg_per_sec: messages as f64 / elapsed,
            p50_ns: primary_latency.p50_ns,
            p95_ns: primary_latency.p95_ns,
            p99_ns: primary_latency.p99_ns,
            p999_ns: primary_latency.p999_ns,
            backlog_start,
            backlog_end,
            backlog_slope_per_sec: (backlog_end as f64 - backlog_start as f64) / elapsed,
            produce_to_receive_latency,
            produce_to_ack_latency,
        })
    }
}

fn validate_event_order(sample: Sample, event: Event, at: Instant, mode: Mode) -> Result<()> {
    match (mode, event) {
        (Mode::FullChain, Event::Received) => {
            let committed = sample
                .committed
                .context("Full-chain delivery before commit")?;
            ensure!(at >= committed, "Delivery timestamp precedes commit");
        }
        (Mode::FullChain, Event::Acked) => {
            let committed = sample.committed.context("Full-chain ACK before commit")?;
            let received = sample.received.context("Full-chain ACK before receive")?;
            ensure!(
                committed <= received && at >= received,
                "Full-chain ACK is out of order"
            );
        }
        (Mode::ReceiveOnly, Event::Acked) => {
            let received = sample.received.context("Receive-only ACK before receive")?;
            ensure!(at >= received, "Receive-only ACK precedes receive");
        }
        _ => {}
    }
    Ok(())
}

fn validate_sample_order(sample: Sample, mode: Mode) -> Result<()> {
    match mode {
        Mode::FullChain => {
            if let Some(received) = sample.received {
                let committed = sample
                    .committed
                    .context("Full-chain delivery before commit")?;
                ensure!(received >= committed, "Delivery timestamp precedes commit");
            }
            if let Some(acked) = sample.acked {
                let received = sample.received.context("Full-chain ACK before receive")?;
                ensure!(acked >= received, "Full-chain ACK precedes receive");
            }
        }
        Mode::ReceiveOnly => {
            if let Some(acked) = sample.acked {
                let received = sample.received.context("Receive-only ACK before receive")?;
                ensure!(acked >= received, "Receive-only ACK precedes receive");
            }
        }
        Mode::SendOnly => {}
    }
    Ok(())
}

fn summarize_latency_slices(slices: &[&[u64]]) -> Result<LatencySummary> {
    let samples = slices.iter().try_fold(0_usize, |count, slice| {
        count
            .checked_add(slice.len())
            .context("Latency sample count overflow")
    })?;
    if samples == 0 {
        return Ok(LatencySummary {
            samples,
            p50_ns: 0,
            p95_ns: 0,
            p99_ns: 0,
            p999_ns: 0,
        });
    }
    Ok(LatencySummary {
        samples,
        p50_ns: nearest_rank_slices(slices, 500)?,
        p95_ns: nearest_rank_slices(slices, 950)?,
        p99_ns: nearest_rank_slices(slices, 990)?,
        p999_ns: nearest_rank_slices(slices, 999)?,
    })
}

fn in_window(sample: Sample, mode: Mode, window: Window) -> bool {
    match mode {
        Mode::SendOnly => {
            matches!((sample.admitted, sample.committed), (Some(a), Some(c)) if window.contains(a) && window.contains(c))
        }
        Mode::ReceiveOnly => {
            matches!((sample.received, sample.acked), (Some(r), Some(a)) if window.contains(r) && window.contains(a))
        }
        Mode::FullChain => {
            matches!((sample.admitted, sample.committed, sample.received), (Some(a), Some(c), Some(r)) if window.contains(a) && window.contains(c) && window.contains(r))
        }
    }
}

fn in_ack_window(sample: Sample, mode: Mode, window: Window) -> bool {
    mode == Mode::FullChain
        && matches!(
            (sample.admitted, sample.committed, sample.received, sample.acked),
            (Some(a), Some(c), Some(r), Some(k))
                if window.contains(a)
                    && window.contains(c)
                    && window.contains(r)
                    && window.contains(k)
        )
}

fn is_complete(sample: Sample, mode: Mode) -> bool {
    match mode {
        Mode::SendOnly => sample.committed.is_some(),
        Mode::ReceiveOnly => sample.acked.is_some(),
        Mode::FullChain => sample.acked.is_some(),
    }
}

fn latency_endpoints(sample: Sample, mode: Mode) -> Result<(Instant, Instant)> {
    let endpoints = match mode {
        Mode::SendOnly => (sample.admitted, sample.committed),
        Mode::ReceiveOnly => (sample.received, sample.acked),
        Mode::FullChain => (sample.admitted, sample.received),
    };
    Ok((
        endpoints
            .0
            .context("Missing latency start for window sample")?,
        endpoints
            .1
            .context("Missing latency end for window sample")?,
    ))
}

fn produce_to_ack_endpoints(sample: Sample) -> Result<(Instant, Instant)> {
    Ok((
        sample
            .admitted
            .context("Missing admission time for produce-to-ACK latency")?,
        sample
            .acked
            .context("Missing ACK time for produce-to-ACK latency")?,
    ))
}

#[cfg(test)]
pub fn nearest_rank(sorted_ns: &[u64], permille: u16) -> Result<u64> {
    ensure!(
        !sorted_ns.is_empty(),
        "Cannot calculate percentile of empty samples"
    );
    ensure!(
        (1..=1000).contains(&permille),
        "Percentile permille must be in 1..=1000"
    );
    let rank = sorted_ns
        .len()
        .checked_mul(usize::from(permille))
        .context("Percentile rank overflow")?
        .div_ceil(1000);
    Ok(*sorted_ns
        .get(rank.checked_sub(1).context("Invalid percentile rank")?)
        .context("Percentile rank exceeds samples")?)
}

fn nearest_rank_slices(slices: &[&[u64]], permille: u16) -> Result<u64> {
    ensure!(
        (1..=1000).contains(&permille),
        "Percentile permille must be in 1..=1000"
    );
    let count = slices.iter().try_fold(0_usize, |count, slice| {
        count
            .checked_add(slice.len())
            .context("Percentile sample count overflow")
    })?;
    ensure!(count > 0, "Cannot calculate percentile of empty samples");
    let rank = count
        .checked_mul(usize::from(permille))
        .context("Percentile rank overflow")?
        .div_ceil(1000);
    let mut low = slices
        .iter()
        .filter_map(|slice| slice.first().copied())
        .min()
        .context("Cannot calculate percentile of empty samples")?;
    let mut high = slices
        .iter()
        .filter_map(|slice| slice.last().copied())
        .max()
        .context("Cannot calculate percentile of empty samples")?;
    while low < high {
        let middle = low + (high - low) / 2;
        let at_most = slices.iter().try_fold(0_usize, |sum, slice| {
            sum.checked_add(slice.partition_point(|value| *value <= middle))
                .context("Percentile rank overflow")
        })?;
        if at_most >= rank {
            high = middle;
        } else {
            low = middle.checked_add(1).context("Percentile value overflow")?;
        }
    }
    Ok(low)
}

#[cfg(test)]
mod tests {
    use super::super::ledger::RETIRED_INTERVAL_BUDGET_BYTES;
    use super::*;
    use std::time::Duration;

    fn ledger(lanes: usize, budget: usize) -> WindowLedger {
        let budget = budget + WindowLedger::required_lane_bytes(lanes).unwrap();
        WindowLedger::new(lanes, Arc::new(Budget::new(budget))).unwrap()
    }

    #[test]
    fn nearest_rank_handles_empty_single_and_1001_samples() {
        assert!(nearest_rank(&[], 500).is_err());
        assert_eq!(nearest_rank(&[7], 999).unwrap(), 7);
        let values: Vec<_> = (1..=1001).collect();
        assert_eq!(nearest_rank(&values, 500).unwrap(), 501);
        assert_eq!(nearest_rank(&values, 950).unwrap(), 951);
        assert_eq!(nearest_rank(&values, 990).unwrap(), 991);
        assert_eq!(nearest_rank(&values, 999).unwrap(), 1000);
    }

    #[test]
    fn window_filters_start_inclusive_and_end_exclusive() {
        let start = Instant::now();
        let window = Window::new(start, start + Duration::from_secs(1)).unwrap();
        let ledger = ledger(2, 4096 + SAMPLE_BUDGET_BYTES);
        ledger.begin(window, Mode::FullChain).unwrap();
        for (seq, at) in [(1, start), (2, window.end)] {
            ledger.observe(seq, Event::Admitted, at, 1024).unwrap();
            ledger.observe(seq, Event::Committed, at, 1024).unwrap();
            ledger.observe(seq, Event::Received, at, 1024).unwrap();
            ledger.observe(seq, Event::Acked, at, 1024).unwrap();
        }
        let summary = ledger.summarize(window, Mode::FullChain).unwrap();
        assert_eq!(summary.messages, 1);
        assert_eq!(summary.raw_bytes, 1024);
        assert_eq!(summary.raw_bytes_per_sec, 1024.0);
        assert_eq!(summary.msg_per_sec, 1.0);
        assert_eq!(summary.backlog_start, 0);
        assert_eq!(summary.backlog_end, 0);
        assert_eq!(summary.backlog_slope_per_sec, 0.0);
    }

    #[test]
    fn full_chain_receive_window_is_independent_of_ack_window() {
        let start = Instant::now();
        let window = Window::new(start, start + Duration::from_secs(1)).unwrap();
        let before_end = window.end - Duration::from_nanos(1);
        for (sequence, acked_at, expected_ack_samples) in
            [(1, window.end, 0), (2, start + Duration::from_nanos(40), 1)]
        {
            let ledger = ledger(1, 4096 + SAMPLE_BUDGET_BYTES);
            ledger.begin(window, Mode::FullChain).unwrap();
            for (event, at) in [
                (Event::Admitted, start + Duration::from_nanos(10)),
                (Event::Committed, start + Duration::from_nanos(20)),
                (
                    Event::Received,
                    if sequence == 1 {
                        before_end
                    } else {
                        start + Duration::from_nanos(30)
                    },
                ),
                (Event::Acked, acked_at),
            ] {
                ledger.observe(sequence, event, at, 64).unwrap();
            }
            let summary = ledger.summarize(window, Mode::FullChain).unwrap();
            assert_eq!(summary.messages, 1);
            assert_eq!(summary.raw_bytes, 64);
            assert_eq!(summary.produce_to_receive_latency.unwrap().samples, 1);
            assert_eq!(
                summary.produce_to_ack_latency.unwrap().samples,
                expected_ack_samples
            );
        }
    }

    #[test]
    fn receive_only_backlog_counts_receive_and_ack_once() {
        let start = Instant::now();
        let window = Window::new(start, start + Duration::from_secs(1)).unwrap();
        let ledger = ledger(1, 4096);
        ledger
            .record_receive_generation(1, start - Duration::from_nanos(1))
            .unwrap();
        ledger.begin(window, Mode::ReceiveOnly).unwrap();
        ledger
            .observe(1, Event::Received, start + Duration::from_millis(20), 1024)
            .unwrap();
        ledger
            .observe(1, Event::Acked, start + Duration::from_millis(30), 1024)
            .unwrap();
        let summary = ledger.summarize(window, Mode::ReceiveOnly).unwrap();
        assert_eq!(summary.backlog_start, 1);
        assert_eq!(summary.backlog_end, 0);
        assert_eq!(summary.backlog_slope_per_sec, -1.0);
    }

    #[test]
    fn full_chain_backlog_counts_each_commit_and_ack_once() {
        let start = Instant::now();
        let window = Window::new(start, start + Duration::from_secs(1)).unwrap();
        let ledger = ledger(1, 4096 + SAMPLE_BUDGET_BYTES);
        ledger.begin(window, Mode::FullChain).unwrap();
        for (event, offset) in [
            (Event::Admitted, 10),
            (Event::Committed, 20),
            (Event::Received, 30),
            (Event::Acked, 40),
        ] {
            ledger
                .observe(1, event, start + Duration::from_millis(offset), 1024)
                .unwrap();
        }
        let summary = ledger.summarize(window, Mode::FullChain).unwrap();
        assert_eq!(summary.backlog_start, 0);
        assert_eq!(summary.backlog_end, 0);
        assert_eq!(summary.backlog_slope_per_sec, 0.0);
    }

    #[test]
    fn receive_only_backlog_keeps_unacked_delivery_at_window_end() {
        let start = Instant::now();
        let window = Window::new(start, start + Duration::from_secs(1)).unwrap();
        let ledger = ledger(1, 4096);
        ledger.begin(window, Mode::ReceiveOnly).unwrap();
        ledger
            .record_receive_generation(1, start + Duration::from_millis(10))
            .unwrap();
        ledger
            .observe(1, Event::Received, start + Duration::from_millis(20), 1024)
            .unwrap();
        ledger
            .record_receive_generation(1, start + Duration::from_millis(30))
            .unwrap();
        ledger
            .observe(2, Event::Received, start + Duration::from_millis(40), 1024)
            .unwrap();
        ledger
            .observe(2, Event::Acked, start + Duration::from_millis(50), 1024)
            .unwrap();
        ledger
            .observe(1, Event::Acked, window.end + Duration::from_nanos(1), 1024)
            .unwrap();
        let summary = ledger.summarize(window, Mode::ReceiveOnly).unwrap();
        assert_eq!(summary.backlog_start, 0);
        assert_eq!(summary.backlog_end, 1);
        assert_eq!(summary.backlog_slope_per_sec, 1.0);
    }

    #[test]
    fn full_chain_latency_summaries_separate_receive_and_ack_endpoints() {
        let start = Instant::now();
        let window = Window::new(start, start + Duration::from_secs(1)).unwrap();
        let ledger = ledger(1, 4096 + SAMPLE_BUDGET_BYTES);
        ledger.begin(window, Mode::FullChain).unwrap();
        for (event, offset) in [
            (Event::Admitted, 10),
            (Event::Committed, 20),
            (Event::Received, 50),
            (Event::Acked, 110),
        ] {
            ledger
                .observe(1, event, start + Duration::from_nanos(offset), 64)
                .unwrap();
        }
        let summary = ledger.summarize(window, Mode::FullChain).unwrap();
        let receive = summary.produce_to_receive_latency.unwrap();
        let ack = summary.produce_to_ack_latency.unwrap();
        assert_eq!(receive.p50_ns, 40);
        assert_eq!(ack.p50_ns, 100);
        assert_eq!(summary.p50_ns, 40);
    }

    #[test]
    fn smoke_window_includes_measured_samples_and_excludes_warmup() {
        let start = Instant::now();
        let ledger = ledger(1, 4096 + SAMPLE_BUDGET_BYTES);
        let warmup_start = start.checked_sub(Duration::from_nanos(40)).unwrap();
        for (event, offset) in [
            (Event::Admitted, 0),
            (Event::Committed, 10),
            (Event::Received, 20),
            (Event::Acked, 30),
        ] {
            ledger
                .observe(0, event, warmup_start + Duration::from_nanos(offset), 64)
                .unwrap();
        }
        ledger.open_smoke(start, Mode::FullChain).unwrap();
        for (event, offset) in [
            (Event::Admitted, 10),
            (Event::Committed, 20),
            (Event::Received, 50),
            (Event::Acked, 110),
        ] {
            ledger
                .observe(1, event, start + Duration::from_nanos(offset), 64)
                .unwrap();
        }
        let window = ledger
            .close_smoke(start + Duration::from_nanos(60))
            .unwrap();
        assert_eq!(window.end, start + Duration::from_nanos(111));
        let summary = ledger.summarize(window, Mode::FullChain).unwrap();
        assert_eq!(summary.messages, 1);
        assert_eq!(summary.raw_bytes, 64);
        assert_eq!(summary.p50_ns, 40);
        assert_eq!(summary.produce_to_ack_latency.unwrap().p50_ns, 100);
    }

    #[test]
    fn every_mode_requires_all_lifecycle_events_inside_the_window() {
        let start = Instant::now();
        let window = Window::new(start, start + Duration::from_secs(1)).unwrap();
        let before_end = window.end - Duration::from_nanos(1);
        let after_end = window.end + Duration::from_nanos(1);
        for mode in [Mode::SendOnly, Mode::ReceiveOnly, Mode::FullChain] {
            let ledger = ledger(4, 4096 + 2 * SAMPLE_BUDGET_BYTES);
            ledger
                .observe(0, Event::Committed, start - Duration::from_nanos(1), 1024)
                .unwrap();
            if mode == Mode::ReceiveOnly {
                ledger
                    .record_receive_generation(1, start - Duration::from_nanos(1))
                    .unwrap();
            }
            ledger.begin(window, mode).unwrap();
            for (seq, at) in [(1, before_end), (2, window.end), (3, after_end)] {
                match mode {
                    Mode::SendOnly => {
                        ledger.observe(seq, Event::Admitted, at, 1024).unwrap();
                        ledger.observe(seq, Event::Committed, at, 1024).unwrap();
                    }
                    Mode::ReceiveOnly => {
                        ledger.record_receive_generation(1, at).unwrap();
                        ledger.observe(seq, Event::Received, at, 1024).unwrap();
                        ledger.observe(seq, Event::Acked, at, 1024).unwrap();
                    }
                    Mode::FullChain => {
                        for event in [
                            Event::Admitted,
                            Event::Committed,
                            Event::Received,
                            Event::Acked,
                        ] {
                            ledger.observe(seq, event, at, 1024).unwrap();
                        }
                    }
                }
            }
            let summary = ledger.summarize(window, mode).unwrap();
            assert_eq!(summary.messages, 1);
            assert_eq!(summary.backlog_start, 1);
            assert_eq!(
                summary.backlog_end,
                match mode {
                    Mode::SendOnly => 2,
                    Mode::ReceiveOnly => 1,
                    Mode::FullChain => 1,
                }
            );
            assert_eq!(
                summary.backlog_slope_per_sec,
                if mode == Mode::SendOnly { 1.0 } else { 0.0 }
            );
            if mode != Mode::FullChain {
                assert!(summary.produce_to_ack_latency.is_none());
            }
        }
    }

    #[test]
    fn rejected_duplicate_event_preserves_original_timestamp() {
        let start = Instant::now();
        let window = Window::new(start, start + Duration::from_secs(1)).unwrap();
        let ledger = ledger(1, 4096);
        ledger.begin(window, Mode::SendOnly).unwrap();
        ledger.observe(1, Event::Admitted, start, 1024).unwrap();
        ledger
            .observe(1, Event::Committed, start + Duration::from_millis(10), 1024)
            .unwrap();
        assert!(
            ledger
                .observe(1, Event::Committed, window.end, 1024)
                .is_err()
        );
        let summary = ledger.summarize(window, Mode::SendOnly).unwrap();
        assert_eq!(summary.messages, 1);
        assert_eq!(summary.p50_ns, 10_000_000);
    }

    #[test]
    fn timed_send_and_full_chain_compact_completed_samples() {
        let start = Instant::now();
        let window = Window::new(start, start + Duration::from_secs(1)).unwrap();
        for mode in [Mode::SendOnly, Mode::FullChain] {
            let budget_limit = if mode == Mode::FullChain {
                512 * 1024
            } else {
                256 * 1024
            };
            let budget = Arc::new(Budget::new(
                budget_limit + WindowLedger::required_lane_bytes(4).unwrap(),
            ));
            let ledger = WindowLedger::new(4, budget.clone()).unwrap();
            ledger.begin(window, mode).unwrap();
            for sequence in 0..20_000_u64 {
                let at = start + Duration::from_nanos(sequence + 1);
                ledger.observe(sequence, Event::Admitted, at, 64).unwrap();
                ledger
                    .observe(sequence, Event::Committed, at + Duration::from_nanos(1), 64)
                    .unwrap();
                if mode == Mode::FullChain {
                    ledger
                        .observe(sequence, Event::Received, at + Duration::from_nanos(2), 64)
                        .unwrap();
                    ledger
                        .observe(sequence, Event::Acked, at + Duration::from_nanos(3), 64)
                        .unwrap();
                }
            }
            assert!(
                ledger
                    .lanes
                    .iter()
                    .all(|lane| lane.0.lock().unwrap().samples.is_empty())
            );
            assert!(budget.used() <= budget_limit + WindowLedger::required_lane_bytes(4).unwrap());
            let summary = ledger.summarize(window, mode).unwrap();
            assert_eq!(summary.messages, 20_000);
            if mode == Mode::SendOnly {
                assert_eq!(summary.backlog_start, 0);
                assert_eq!(summary.backlog_end, 20_000);
                assert_eq!(summary.backlog_slope_per_sec, 20_000.0);
            }
        }
    }

    #[test]
    fn coalesced_retirement_bounds_stalled_gaps_and_reclaims_budget() {
        for descending in [false, true] {
            let latency_chunks = 20_001_usize.div_ceil(LATENCY_CHUNK_SAMPLES);
            let latency_budget =
                latency_chunks * LATENCY_CHUNK_SAMPLES * std::mem::size_of::<u64>();
            let lane_bytes = WindowLedger::required_lane_bytes(1).unwrap();
            let active_budget =
                2 * SAMPLE_BUDGET_BYTES + RETIRED_INTERVAL_BUDGET_BYTES + lane_bytes;
            let budget = Arc::new(Budget::new(active_budget + latency_budget));
            let ledger = WindowLedger::new(1, budget.clone()).unwrap();
            let start = Instant::now();
            let window = Window::new(start, start + Duration::from_secs(1)).unwrap();
            ledger.begin(window, Mode::ReceiveOnly).unwrap();
            ledger.observe(0, Event::Received, start, 64).unwrap();
            let sequences: Box<dyn Iterator<Item = u64>> = if descending {
                Box::new((1..=20_000).rev())
            } else {
                Box::new(1..=20_000)
            };
            for sequence in sequences {
                let at = start + Duration::from_nanos(sequence);
                ledger.observe(sequence, Event::Received, at, 64).unwrap();
                ledger.observe(sequence, Event::Acked, at, 64).unwrap();
                let lane = ledger.lanes[0].0.lock().unwrap();
                assert!(lane.retirement.interval_count() <= 1);
                assert!(lane.retirement.charged_bytes() <= RETIRED_INTERVAL_BUDGET_BYTES);
                assert!(budget.used() <= active_budget + latency_budget);
            }
            assert!(
                ledger
                    .observe(10_000, Event::Received, window.end, 64)
                    .is_err()
            );
            {
                let lane = ledger.lanes[0].0.lock().unwrap();
                assert_eq!(lane.retirement.interval_count(), 1);
                assert_eq!(
                    lane.retirement.charged_bytes(),
                    RETIRED_INTERVAL_BUDGET_BYTES
                );
            }
            ledger
                .observe(0, Event::Acked, start + Duration::from_nanos(20_001), 64)
                .unwrap();
            let lane = ledger.lanes[0].0.lock().unwrap();
            assert_eq!(lane.retirement.retired_through(), Some(20_000));
            assert_eq!(lane.retirement.interval_count(), 0);
            assert_eq!(lane.retirement.charged_bytes(), 0);
            assert!(lane.samples.is_empty());
            drop(lane);
            assert!(budget.used() <= latency_budget + lane_bytes);
        }
    }

    #[test]
    fn receive_generation_backlog_tracks_seed_groups_replays_and_drain() {
        let start = Instant::now();
        let window = Window::new(start, start + Duration::from_secs(1)).unwrap();
        let ledger = ledger(1, 16 * 1024);
        for _ in 0..2 {
            ledger.record_receive_generation(3, start).unwrap();
        }
        ledger.begin(window, Mode::ReceiveOnly).unwrap();
        for seq in 0..6_u64 {
            let at = start + Duration::from_millis(10);
            ledger.observe(seq, Event::Received, at, 64).unwrap();
            ledger
                .observe(seq, Event::Acked, at + Duration::from_nanos(1), 64)
                .unwrap();
        }
        assert_eq!(ledger.lanes[0].0.lock().unwrap().committed_start, 6);
        ledger
            .record_receive_generation(3, start + Duration::from_millis(20))
            .unwrap();
        for seq in 6..9_u64 {
            let at = start + Duration::from_millis(30);
            ledger.observe(seq, Event::Received, at, 64).unwrap();
            ledger
                .observe(seq, Event::Acked, at + Duration::from_nanos(1), 64)
                .unwrap();
        }
        ledger
            .record_receive_generation(3, start + Duration::from_millis(40))
            .unwrap();
        for seq in 9..11_u64 {
            let at = start + Duration::from_millis(50);
            ledger.observe(seq, Event::Received, at, 64).unwrap();
            ledger
                .observe(seq, Event::Acked, at + Duration::from_nanos(1), 64)
                .unwrap();
        }
        let summary = ledger.summarize(window, Mode::ReceiveOnly).unwrap();
        assert_eq!(summary.backlog_start, 6);
        assert_eq!(summary.backlog_end, 1);
        assert_eq!(summary.backlog_slope_per_sec, -5.0);
        assert_eq!(ledger.lanes[0].0.lock().unwrap().acked_end, 11);
        assert_eq!(ledger.lanes[0].0.lock().unwrap().committed_end, 12);
    }

    #[test]
    fn replay_generations_compact_completed_samples_within_budget() {
        let start = Instant::now();
        let window = Window::new(start, start + Duration::from_secs(1)).unwrap();
        let budget = Arc::new(Budget::new(
            256 * 1024 + WindowLedger::required_lane_bytes(4).unwrap(),
        ));
        let ledger = WindowLedger::new(4, budget.clone()).unwrap();
        ledger.begin(window, Mode::ReceiveOnly).unwrap();
        let mut total = 0_u64;
        for generation in 0..4_u64 {
            ledger
                .record_receive_generation(2000, start + Duration::from_nanos(generation + 1))
                .unwrap();
            for sequence in 0..2000_u64 {
                let key = generation * 2000 + sequence;
                let at = start + Duration::from_nanos(key + 1);
                ledger.observe(key, Event::Received, at, 64).unwrap();
                ledger
                    .observe(key, Event::Acked, at + Duration::from_nanos(5), 64)
                    .unwrap();
                total += 1;
            }
            assert!(
                ledger
                    .lanes
                    .iter()
                    .all(|lane| lane.0.lock().unwrap().samples.len() == 0)
            );
        }
        assert!(budget.used() <= 256 * 1024 + WindowLedger::required_lane_bytes(4).unwrap());
        let summary = ledger.summarize(window, Mode::ReceiveOnly).unwrap();
        assert_eq!(summary.messages, total);
        assert_eq!(summary.backlog_start, 0);
        assert_eq!(summary.backlog_end, 0);
        assert_eq!(summary.backlog_slope_per_sec, 0.0);
    }
}
