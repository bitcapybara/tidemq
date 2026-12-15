use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use tidemq_protocol::Id;
use tidemq_sdk::{AckReceipt, Client, Producer, QueueConsumer, ReceivedMessage};
use tokio::{task::JoinSet, time::Instant};

use super::{
    Args, Mode,
    ledger::{self, Ledger},
    window::{Event, Mode as WindowMode, Window, WindowLedger},
};

pub type SharedLedger = Arc<Ledger>;
pub type SharedWindowLedger = Arc<WindowLedger>;

struct PendingDelivery {
    sequence: usize,
    sample_sequence: u64,
    message_bytes: u32,
    boundary: DeliveryBoundary,
    delivery: ReceivedMessage,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct DeliveryBoundary {
    shard: String,
    offset: u64,
}

struct CumulativeAckBatcher<T> {
    pending: Vec<T>,
    boundary: Option<DeliveryBoundary>,
}

impl<T> Default for CumulativeAckBatcher<T> {
    fn default() -> Self {
        Self {
            pending: Vec::new(),
            boundary: None,
        }
    }
}

impl<T> CumulativeAckBatcher<T> {
    fn with_capacity(capacity: usize) -> Result<Self> {
        let mut pending = Vec::new();
        pending.try_reserve_exact(capacity)?;
        Ok(Self {
            pending,
            boundary: None,
        })
    }

    fn should_flush_before(&self, next: &DeliveryBoundary) -> bool {
        self.boundary.as_ref().is_some_and(|previous| {
            previous.shard != next.shard || previous.offset.checked_add(1) != Some(next.offset)
        })
    }

    fn push(&mut self, delivery: T, boundary: DeliveryBoundary, batch_size: usize) -> bool {
        if self.pending.is_empty() {
            self.boundary = Some(boundary.clone());
        }
        self.pending.push(delivery);
        self.boundary = Some(boundary);
        self.pending.len() >= batch_size
    }

    async fn flush_with<F, Fut>(&mut self, flush: F) -> Result<usize>
    where
        F: FnOnce(Vec<T>) -> Fut,
        Fut: Future<Output = (Vec<T>, Result<()>)>,
    {
        if self.pending.is_empty() {
            return Ok(0);
        }
        let count = self.pending.len();
        let batch = std::mem::take(&mut self.pending);
        let (batch, result) = flush(batch).await;
        self.pending = batch;
        result?;
        self.boundary = None;
        Ok(count)
    }
}

fn delivery_boundary(delivery: &ReceivedMessage) -> Result<DeliveryBoundary> {
    let message_id = delivery.message_id().to_string();
    let (routing, offset) = message_id
        .rsplit_once(':')
        .context("Message ID is missing its offset")?;
    let (_, shard) = routing
        .rsplit_once(':')
        .context("Message ID is missing its shard")?;
    Ok(DeliveryBoundary {
        shard: shard.to_owned(),
        offset: offset.parse().context("Message ID offset is invalid")?,
    })
}

pub fn elapsed(started: Instant) -> Result<u64> {
    Ok(u64::try_from(started.elapsed().as_nanos())?)
}

pub fn lock(ledger: &SharedLedger) -> &Ledger {
    ledger.as_ref()
}

// Keep the receive-only workload dimensions explicit at the replay boundary.
#[allow(clippy::too_many_arguments)]
async fn run_receive_only(
    args: &Args,
    client: &Client,
    producer: &Producer,
    topic: &str,
    ledger: &SharedLedger,
    samples: &SharedWindowLedger,
    run: Id,
    origin: Instant,
) -> Result<(Window, Vec<QueueConsumer>)> {
    let (published, _) = publish(
        args,
        producer,
        ledger,
        samples,
        run,
        origin,
        0,
        Some(args.messages),
        None,
        args.receive_groups,
    )
    .await?;
    ensure!(
        published == args.messages,
        "Receive-only pre-seed did not complete"
    );

    let timed = args.steady_seconds > 0;
    let warmup_end = Instant::now() + Duration::from_secs(args.warmup_seconds);
    let warmup_count = if timed && args.warmup_seconds > 0 {
        args.messages / 2
    } else {
        0
    };
    if warmup_count > 0 {
        let mut warmup_consumers = Vec::new();
        warmup_consumers.try_reserve_exact(args.receive_groups)?;
        for group in 0..args.receive_groups {
            let name = format!("perf-{run}-warm-{group}");
            warmup_consumers.push(build_consumer(client, topic, &name, args).await?);
        }
        let mut tasks = JoinSet::new();
        for (group, consumer) in warmup_consumers.iter().cloned().enumerate() {
            let args = args.clone();
            let ledger = ledger.clone();
            let samples = samples.clone();
            tasks.spawn(async move {
                consume_count(
                    &args,
                    &consumer,
                    &ledger,
                    &samples,
                    run,
                    origin,
                    warmup_count,
                    group,
                    args.receive_groups,
                    0,
                    false,
                    false,
                    None,
                )
                .await
            });
        }
        join_consumers(&mut tasks, "Receive-only warmup group failed").await?;
        for consumer in warmup_consumers {
            consumer.close().await.map_err(anyhow::Error::new)?;
        }
    }
    if timed && Instant::now() < warmup_end {
        tokio::time::sleep_until(warmup_end).await;
    }

    let mut consumers = Vec::new();
    consumers.try_reserve_exact(args.receive_groups)?;
    for group in 0..args.receive_groups {
        let name = format!("perf-{run}-read-{group}-gen-0");
        consumers.push(build_consumer(client, topic, &name, args).await?);
    }
    let start = Instant::now();
    let seed_count = u64::try_from(args.messages)?;
    for _ in 0..args.receive_groups {
        samples.record_receive_generation(seed_count, start)?;
    }
    if timed {
        let end = start + Duration::from_secs(args.steady_seconds);
        let window = Window::new(start, end)?;
        samples.begin(window, WindowMode::ReceiveOnly)?;
        let mut tasks = JoinSet::new();
        for (group, consumer) in consumers.into_iter().enumerate() {
            let args = args.clone();
            let client = client.clone();
            let topic = topic.to_owned();
            let ledger = ledger.clone();
            let samples = samples.clone();
            tasks.spawn(async move {
                consume_receive_generations(
                    &args, &client, &topic, &ledger, &samples, run, origin, consumer, group, end,
                )
                .await
            });
        }
        join_consumers(&mut tasks, "Receive-only group failed").await?;
        Ok((window, Vec::new()))
    } else {
        samples.open_smoke(start, WindowMode::ReceiveOnly)?;
        let mut tasks = JoinSet::new();
        for (group, consumer) in consumers.iter().cloned().enumerate() {
            let args = args.clone();
            let ledger = ledger.clone();
            let samples = samples.clone();
            tasks.spawn(async move {
                consume_count(
                    &args,
                    &consumer,
                    &ledger,
                    &samples,
                    run,
                    origin,
                    args.messages,
                    group,
                    args.receive_groups,
                    0,
                    true,
                    false,
                    None,
                )
                .await
            });
        }
        join_consumers(&mut tasks, "Receive-only smoke group failed").await?;
        let end = Instant::now();
        let window = samples.close_smoke(end)?;
        for consumer in consumers {
            consumer.close().await.map_err(anyhow::Error::new)?;
        }
        Ok((window, Vec::new()))
    }
}

// Keep the generation identity and window explicit at the consumer loop boundary.
#[allow(clippy::too_many_arguments)]
async fn consume_receive_generations(
    args: &Args,
    client: &Client,
    topic: &str,
    ledger: &SharedLedger,
    samples: &SharedWindowLedger,
    run: Id,
    origin: Instant,
    mut consumer: QueueConsumer,
    group: usize,
    end: Instant,
) -> Result<()> {
    let mut generation = 0_usize;
    loop {
        let sample_offset =
            generation_sample_offset(generation, args.messages, args.receive_groups)?;
        consume_count(
            args,
            &consumer,
            ledger,
            samples,
            run,
            origin,
            args.messages,
            group,
            args.receive_groups,
            sample_offset,
            true,
            false,
            Some(end),
        )
        .await?;
        consumer.close().await.map_err(anyhow::Error::new)?;
        if Instant::now() >= end {
            break;
        }
        generation = generation
            .checked_add(1)
            .context("Receive generation overflow")?;
        let name = format!("perf-{run}-read-{group}-gen-{generation}");
        consumer = build_consumer(client, topic, &name, args).await?;
        let opened_at = Instant::now();
        if opened_at >= end {
            consumer.close().await.map_err(anyhow::Error::new)?;
            break;
        }
        samples.record_receive_generation(u64::try_from(args.messages)?, opened_at)?;
    }
    Ok(())
}

fn generation_sample_offset(generation: usize, messages: usize, groups: usize) -> Result<usize> {
    generation
        .checked_mul(messages)
        .and_then(|value| value.checked_mul(groups))
        .context("Receive generation sample offset overflow")
}

async fn join_consumers(tasks: &mut JoinSet<Result<()>>, context: &'static str) -> Result<()> {
    while let Some(result) = tasks.join_next().await {
        if let Err(error) = result.context(context).and_then(|result| result) {
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
            return Err(error);
        }
    }
    Ok(())
}

pub async fn run_window(
    args: &Args,
    client: &Client,
    producer: &Producer,
    topic: &str,
    ledger: &SharedLedger,
    samples: &SharedWindowLedger,
) -> Result<(Window, Vec<QueueConsumer>)> {
    let origin = Instant::now();
    let run = ledger.run_id;
    let mut next_sequence = 0_usize;
    let mut consumers = Vec::new();
    consumers.try_reserve_exact(args.receive_groups)?;

    if args.mode == Mode::FullChain {
        consumers.push(build_consumer(client, topic, &format!("perf-{run}"), args).await?);
    }

    let timed = args.steady_seconds > 0;
    if args.warmup_seconds > 0 && timed && args.mode != Mode::ReceiveOnly {
        let warm_start = Instant::now();
        let warm_end = warm_start + Duration::from_secs(args.warmup_seconds);
        let warm_count = args.messages.min(
            args.concurrency
                .checked_mul(args.producer_batch_size)
                .context("Warmup message count overflow")?
                .max(1),
        );
        let (published, next) = publish(
            args,
            producer,
            ledger,
            samples,
            run,
            origin,
            next_sequence,
            Some(warm_count),
            Some(warm_end),
            1,
        )
        .await?;
        next_sequence = next;
        if args.mode == Mode::FullChain {
            consume_count(
                args,
                consumers
                    .first()
                    .context("Full-chain warmup consumer is unavailable")?,
                ledger,
                samples,
                run,
                origin,
                published,
                0,
                1,
                0,
                true,
                true,
                None,
            )
            .await?;
        }
        if Instant::now() < warm_end {
            tokio::time::sleep_until(warm_end).await;
        }
    }

    if args.mode == Mode::ReceiveOnly {
        return run_receive_only(args, client, producer, topic, ledger, samples, run, origin).await;
    }

    let steady_start = Instant::now();
    let steady_end = if timed {
        steady_start + Duration::from_secs(args.steady_seconds)
    } else {
        steady_start
    };
    let window = if timed {
        Window::new(steady_start, steady_end)?
    } else {
        Window::new(steady_start, steady_start + Duration::from_nanos(1))?
    };
    let mode = match args.mode {
        Mode::SendOnly => WindowMode::SendOnly,
        Mode::ReceiveOnly => WindowMode::ReceiveOnly,
        Mode::FullChain => WindowMode::FullChain,
    };
    if timed {
        samples.begin(window, mode)?;
    } else {
        samples.open_smoke(window.start, mode)?;
    }

    match args.mode {
        Mode::SendOnly => {
            let limit = if timed { None } else { Some(args.messages) };
            let (_, _next) = publish(
                args,
                producer,
                ledger,
                samples,
                run,
                origin,
                next_sequence,
                limit,
                timed.then_some(steady_end),
                1,
            )
            .await?;
            if timed {
                tokio::time::sleep_until(steady_end).await;
            }
        }
        Mode::FullChain => {
            let consumer = consumers
                .first()
                .context("Full-chain consumer is unavailable")?;
            if timed {
                let stopped = Arc::new(AtomicBool::new(false));
                let produced = Arc::new(AtomicUsize::new(0));
                let acknowledged = Arc::new(AtomicUsize::new(0));
                let mut consumer_tasks = spawn_timed_consumers(
                    args,
                    consumer,
                    ledger.clone(),
                    samples.clone(),
                    run,
                    origin,
                    stopped.clone(),
                    produced.clone(),
                    acknowledged.clone(),
                    0,
                    1,
                );
                let (count, _next) = publish_timed(
                    args,
                    producer,
                    ledger,
                    samples,
                    run,
                    origin,
                    next_sequence,
                    steady_end,
                    produced.clone(),
                )
                .await?;
                stopped.store(true, Ordering::Release);
                while let Some(result) = consumer_tasks.join_next().await {
                    result.context("Full-chain consumer task failed")??;
                }
                ensure!(
                    count == acknowledged.load(Ordering::Acquire),
                    "Full-chain window left unacknowledged messages"
                );
            } else {
                let (published, _next) = publish(
                    args,
                    producer,
                    ledger,
                    samples,
                    run,
                    origin,
                    next_sequence,
                    Some(args.messages),
                    None,
                    1,
                )
                .await?;
                consume_count(
                    args, consumer, ledger, samples, run, origin, published, 0, 1, 0, true, true,
                    None,
                )
                .await?;
            }
        }
        Mode::ReceiveOnly => {}
    }

    if !timed {
        let smoke_window = samples.close_smoke(Instant::now())?;
        return Ok((smoke_window, consumers));
    }
    Ok((window, consumers))
}

// Keep benchmark dimensions explicit at the producer boundary.
#[allow(clippy::too_many_arguments)]
async fn publish(
    args: &Args,
    producer: &Producer,
    ledger: &SharedLedger,
    samples: &SharedWindowLedger,
    run: Id,
    origin: Instant,
    first_sequence: usize,
    count: Option<usize>,
    deadline: Option<Instant>,
    sample_groups: usize,
) -> Result<(usize, usize)> {
    ensure!(sample_groups > 0, "At least one sample group is required");
    let next = Arc::new(AtomicUsize::new(first_sequence));
    let committed = Arc::new(AtomicUsize::new(0));
    let limit = count
        .map(|count| {
            first_sequence
                .checked_add(count)
                .context("Message sequence limit overflow")
        })
        .transpose()?;
    let mut tasks = JoinSet::new();
    for _ in 0..args.concurrency {
        let next = next.clone();
        let committed = committed.clone();
        let producer = producer.clone();
        let ledger = ledger.clone();
        let samples = samples.clone();
        let batch_size = args.producer_batch_size;
        let size = args.message_bytes;
        tasks.spawn(async move {
            loop {
                let mut batch = Vec::new();
                batch.try_reserve_exact(batch_size)?;
                while batch.len() < batch_size {
                    if deadline.is_some_and(|end| Instant::now() >= end) {
                        break;
                    }
                    let sequence = claim_sequence(&next, limit)?;
                    let Some(sequence) = sequence else {
                        break;
                    };
                    let at = Instant::now();
                    let time = u64::try_from(at.duration_since(origin).as_nanos())?;
                    ledger.start(sequence, time)?;
                    let bytes = u32::try_from(size)?;
                    for group in 0..sample_groups {
                        let sample_sequence = sequence
                            .checked_mul(sample_groups)
                            .and_then(|value| value.checked_add(group))
                            .context("Sample group sequence overflow")?;
                        samples.observe(
                            u64::try_from(sample_sequence)?,
                            Event::Admitted,
                            at,
                            bytes,
                        )?;
                    }
                    batch.push((sequence, ledger::message(run, sequence, size)?));
                }
                if batch.is_empty() {
                    break;
                }
                let outcomes = if batch.len() == 1 {
                    let (sequence, message) =
                        batch.pop().context("Single-message batch is empty")?;
                    vec![(
                        sequence,
                        producer.send(message).await.map_err(anyhow::Error::new),
                    )]
                } else {
                    let sequences = batch
                        .iter()
                        .map(|(sequence, _)| *sequence)
                        .collect::<Vec<_>>();
                    let messages = batch.into_iter().map(|(_, message)| message).collect();
                    let result = producer
                        .send_batch(messages)
                        .await
                        .map_err(anyhow::Error::new)?;
                    ensure!(
                        result.outcomes.len() == sequences.len(),
                        "Publish batch omitted a send outcome"
                    );
                    sequences
                        .into_iter()
                        .zip(
                            result
                                .outcomes
                                .into_iter()
                                .map(|outcome| outcome.map_err(anyhow::Error::new)),
                        )
                        .collect()
                };
                for (sequence, outcome) in outcomes {
                    let receipt = outcome
                        .with_context(|| format!("Send failed at business sequence {sequence}"))?;
                    let at = Instant::now();
                    let time = u64::try_from(at.duration_since(origin).as_nanos())?;
                    ledger.commit(sequence, receipt.message_id().to_string(), time)?;
                    let bytes = u32::try_from(size)?;
                    for group in 0..sample_groups {
                        let sample_sequence = sequence
                            .checked_mul(sample_groups)
                            .and_then(|value| value.checked_add(group))
                            .context("Sample group sequence overflow")?;
                        samples.observe(
                            u64::try_from(sample_sequence)?,
                            Event::Committed,
                            at,
                            bytes,
                        )?;
                    }
                    committed.fetch_add(1, Ordering::AcqRel);
                }
            }
            Ok::<(), anyhow::Error>(())
        });
    }
    while let Some(result) = tasks.join_next().await {
        if let Err(error) = result
            .context("Producer task failed")
            .and_then(|result| result)
        {
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
            return Err(error);
        }
    }
    Ok((
        committed.load(Ordering::Acquire),
        next.load(Ordering::Acquire),
    ))
}

// Keep benchmark dimensions explicit at the timed producer boundary.
#[allow(clippy::too_many_arguments)]
async fn publish_timed(
    args: &Args,
    producer: &Producer,
    ledger: &SharedLedger,
    samples: &SharedWindowLedger,
    run: Id,
    origin: Instant,
    first_sequence: usize,
    deadline: Instant,
    produced: Arc<AtomicUsize>,
) -> Result<(usize, usize)> {
    let (count, next) = publish(
        args,
        producer,
        ledger,
        samples,
        run,
        origin,
        first_sequence,
        None,
        Some(deadline),
        1,
    )
    .await?;
    produced.store(count, Ordering::Release);
    Ok((count, next))
}

fn claim_sequence(next: &AtomicUsize, limit: Option<usize>) -> Result<Option<usize>> {
    loop {
        let current = next.load(Ordering::Acquire);
        if limit.is_some_and(|end| current >= end) {
            return Ok(None);
        }
        let following = current
            .checked_add(1)
            .context("Business sequence overflow")?;
        if next
            .compare_exchange(current, following, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return Ok(Some(current));
        }
    }
}

// Keep benchmark dimensions explicit at the timed consumer boundary.
#[allow(clippy::too_many_arguments)]
fn spawn_timed_consumers(
    args: &Args,
    consumer: &QueueConsumer,
    ledger: SharedLedger,
    samples: SharedWindowLedger,
    run: Id,
    origin: Instant,
    stopped: Arc<AtomicBool>,
    produced: Arc<AtomicUsize>,
    acknowledged: Arc<AtomicUsize>,
    group: usize,
    group_count: usize,
) -> JoinSet<Result<()>> {
    let mut tasks = JoinSet::new();
    let workers = if args.ack_batch_size == 1 {
        args.concurrency
    } else {
        1
    };
    for _ in 0..workers {
        let consumer = consumer.clone();
        let ledger = ledger.clone();
        let samples = samples.clone();
        let stopped = stopped.clone();
        let produced = produced.clone();
        let acknowledged = acknowledged.clone();
        let args = args.clone();
        tasks.spawn(async move {
            let mut batcher = CumulativeAckBatcher::with_capacity(args.ack_batch_size)?;
            loop {
                let total = produced.load(Ordering::Acquire);
                let acked = acknowledged.load(Ordering::Acquire);
                if stopped.load(Ordering::Acquire) && acked >= total {
                    break;
                }
                if stopped.load(Ordering::Acquire) && acked + batcher.pending.len() >= total {
                    let count = flush_cumulative_batcher(
                        &mut batcher,
                        &consumer,
                        &ledger,
                        &samples,
                        origin,
                        true,
                        true,
                    )
                    .await?;
                    acknowledged.fetch_add(count, Ordering::AcqRel);
                    break;
                }
                match tokio::time::timeout(Duration::from_millis(20), consumer.receive()).await {
                    Ok(Ok(delivery)) => {
                        if args.ack_batch_size == 1 {
                            process_delivery(
                                &args,
                                &consumer,
                                &ledger,
                                &samples,
                                run,
                                origin,
                                delivery,
                                group,
                                group_count,
                                0,
                                true,
                                true,
                            )
                            .await?;
                            acknowledged.fetch_add(1, Ordering::AcqRel);
                        } else {
                            let item = prepare_delivery(
                                &args,
                                &ledger,
                                &samples,
                                run,
                                origin,
                                delivery,
                                group,
                                group_count,
                                0,
                                true,
                                true,
                            )
                            .await?;
                            if batcher.should_flush_before(&item.boundary) {
                                let count = flush_cumulative_batcher(
                                    &mut batcher,
                                    &consumer,
                                    &ledger,
                                    &samples,
                                    origin,
                                    true,
                                    true,
                                )
                                .await?;
                                acknowledged.fetch_add(count, Ordering::AcqRel);
                            }
                            let boundary = item.boundary.clone();
                            if batcher.push(item, boundary, args.ack_batch_size) {
                                let count = flush_cumulative_batcher(
                                    &mut batcher,
                                    &consumer,
                                    &ledger,
                                    &samples,
                                    origin,
                                    true,
                                    true,
                                )
                                .await?;
                                acknowledged.fetch_add(count, Ordering::AcqRel);
                            }
                        }
                    }
                    Ok(Err(error)) => return Err(anyhow::Error::new(error)),
                    Err(_) => {
                        let count = flush_cumulative_batcher(
                            &mut batcher,
                            &consumer,
                            &ledger,
                            &samples,
                            origin,
                            true,
                            true,
                        )
                        .await?;
                        acknowledged.fetch_add(count, Ordering::AcqRel);
                    }
                }
            }
            Ok(())
        });
    }
    tasks
}

// Keep benchmark dimensions explicit at the bounded consumer boundary.
#[allow(clippy::too_many_arguments)]
async fn consume_count(
    args: &Args,
    consumer: &QueueConsumer,
    ledger: &SharedLedger,
    samples: &SharedWindowLedger,
    run: Id,
    origin: Instant,
    count: usize,
    group: usize,
    group_count: usize,
    sample_offset: usize,
    record_samples: bool,
    track_delivery: bool,
    deadline: Option<Instant>,
) -> Result<()> {
    let mut tasks = JoinSet::new();
    let lanes = if args.ack_batch_size == 1 {
        args.concurrency
    } else {
        1
    };
    let workers = count.min(lanes);
    for worker in 0..workers {
        let consumer = consumer.clone();
        let ledger = ledger.clone();
        let samples = samples.clone();
        let args = args.clone();
        tasks.spawn(async move {
            let mut batcher = CumulativeAckBatcher::with_capacity(args.ack_batch_size)?;
            for _ in (worker..count).step_by(workers) {
                let delivery = match deadline {
                    Some(end) => {
                        let remaining = end.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            break;
                        }
                        match tokio::time::timeout(remaining, consumer.receive()).await {
                            Ok(result) => result.map_err(anyhow::Error::new)?,
                            Err(_) => break,
                        }
                    }
                    None => consumer.receive().await.map_err(anyhow::Error::new)?,
                };
                if args.ack_batch_size == 1 {
                    process_delivery(
                        &args,
                        &consumer,
                        &ledger,
                        &samples,
                        run,
                        origin,
                        delivery,
                        group,
                        group_count,
                        sample_offset,
                        record_samples,
                        track_delivery,
                    )
                    .await?;
                } else {
                    let item = prepare_delivery(
                        &args,
                        &ledger,
                        &samples,
                        run,
                        origin,
                        delivery,
                        group,
                        group_count,
                        sample_offset,
                        record_samples,
                        track_delivery,
                    )
                    .await?;
                    if batcher.should_flush_before(&item.boundary) {
                        flush_cumulative_batcher(
                            &mut batcher,
                            &consumer,
                            &ledger,
                            &samples,
                            origin,
                            record_samples,
                            track_delivery,
                        )
                        .await?;
                    }
                    let boundary = item.boundary.clone();
                    if batcher.push(item, boundary, args.ack_batch_size) {
                        flush_cumulative_batcher(
                            &mut batcher,
                            &consumer,
                            &ledger,
                            &samples,
                            origin,
                            record_samples,
                            track_delivery,
                        )
                        .await?;
                    }
                }
            }
            flush_cumulative_batcher(
                &mut batcher,
                &consumer,
                &ledger,
                &samples,
                origin,
                record_samples,
                track_delivery,
            )
            .await?;
            Ok::<(), anyhow::Error>(())
        });
    }
    while let Some(result) = tasks.join_next().await {
        if let Err(error) = result
            .context("Consumer task failed")
            .and_then(|result| result)
        {
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
            return Err(error);
        }
    }
    Ok(())
}

// Keep benchmark dimensions explicit at the delivery verification boundary.
#[allow(clippy::too_many_arguments)]
async fn prepare_delivery(
    args: &Args,
    ledger: &SharedLedger,
    samples: &SharedWindowLedger,
    run: Id,
    origin: Instant,
    delivery: ReceivedMessage,
    group: usize,
    group_count: usize,
    sample_offset: usize,
    record_samples: bool,
    track_delivery: bool,
) -> Result<PendingDelivery> {
    let sequence = ledger::sequence(run, delivery.key(), delivery.payload(), args.message_bytes)?;
    let sample_sequence = sample_offset
        .checked_add(
            sequence
                .checked_mul(group_count)
                .and_then(|value| value.checked_add(group))
                .context("Receive group sequence overflow")?,
        )
        .context("Receive group sequence overflow")?;
    if track_delivery {
        let deadline = Instant::now() + Duration::from_secs(args.request_timeout_seconds);
        while !ledger.committed(sequence)? {
            ensure!(
                Instant::now() < deadline,
                "Delivery arrived before its publish receipt was recorded"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    let received_at = Instant::now();
    if record_samples {
        samples.observe(
            u64::try_from(sample_sequence)?,
            Event::Received,
            received_at,
            u32::try_from(args.message_bytes)?,
        )?;
    }
    if track_delivery {
        ledger.receive(
            sequence,
            delivery.message_id().to_string(),
            u64::try_from(received_at.duration_since(origin).as_nanos())?,
        )?;
    }
    let boundary = delivery_boundary(&delivery)?;
    Ok(PendingDelivery {
        sequence,
        sample_sequence: u64::try_from(sample_sequence)?,
        message_bytes: u32::try_from(args.message_bytes)?,
        boundary,
        delivery,
    })
}

// Keep the delivery metadata together while an ordered cumulative ACK batch is pending.
#[allow(clippy::too_many_arguments)] // Passes the workload context without introducing another wrapper type.
async fn process_delivery(
    args: &Args,
    consumer: &QueueConsumer,
    ledger: &SharedLedger,
    samples: &SharedWindowLedger,
    run: Id,
    origin: Instant,
    delivery: ReceivedMessage,
    group: usize,
    group_count: usize,
    sample_offset: usize,
    record_samples: bool,
    track_delivery: bool,
) -> Result<()> {
    let pending = prepare_delivery(
        args,
        ledger,
        samples,
        run,
        origin,
        delivery,
        group,
        group_count,
        sample_offset,
        record_samples,
        track_delivery,
    )
    .await?;
    acknowledge_pending(
        consumer,
        ledger,
        samples,
        origin,
        &[pending],
        record_samples,
        track_delivery,
    )
    .await
}

async fn acknowledge_pending(
    consumer: &QueueConsumer,
    ledger: &SharedLedger,
    samples: &SharedWindowLedger,
    origin: Instant,
    pending: &[PendingDelivery],
    record_samples: bool,
    track_delivery: bool,
) -> Result<()> {
    let last = pending.last().context("ACK batch is empty")?;
    let receipt = consumer
        .ack(&last.delivery)
        .await
        .map_err(anyhow::Error::new)?;
    ensure!(
        receipt == AckReceipt::Acknowledged,
        "Delivery was not durably acknowledged"
    );
    record_acknowledgements(
        pending,
        ledger,
        samples,
        origin,
        record_samples,
        track_delivery,
    )
}

async fn flush_cumulative_batcher(
    batcher: &mut CumulativeAckBatcher<PendingDelivery>,
    consumer: &QueueConsumer,
    ledger: &SharedLedger,
    samples: &SharedWindowLedger,
    origin: Instant,
    record_samples: bool,
    track_delivery: bool,
) -> Result<usize> {
    // ReceivedMessage.data.partition is private in tidemq-sdk; ack_cumulative splits proofs by partition internally.
    batcher
        .flush_with(|mut batch| async {
            let result = async {
                let last = batch.last().context("Cumulative ACK batch is empty")?;
                let receipt = consumer
                    .ack_cumulative(&last.delivery)
                    .await
                    .map_err(anyhow::Error::new)?;
                ensure!(
                    receipt == AckReceipt::Acknowledged,
                    "Cumulative delivery was not durably acknowledged"
                );
                record_acknowledgements(
                    &batch,
                    ledger,
                    samples,
                    origin,
                    record_samples,
                    track_delivery,
                )?;
                Ok(())
            }
            .await;
            if result.is_ok() {
                batch.clear();
            }
            (batch, result)
        })
        .await
}

fn record_acknowledgements(
    pending: &[PendingDelivery],
    ledger: &SharedLedger,
    samples: &SharedWindowLedger,
    origin: Instant,
    record_samples: bool,
    track_delivery: bool,
) -> Result<()> {
    let acked_at = Instant::now();
    for delivery in pending {
        if record_samples {
            samples.observe(
                delivery.sample_sequence,
                Event::Acked,
                acked_at,
                delivery.message_bytes,
            )?;
        }
        if track_delivery {
            ledger.ack(
                delivery.sequence,
                u64::try_from(acked_at.duration_since(origin).as_nanos())?,
            )?;
        }
    }
    Ok(())
}

async fn build_consumer(
    client: &Client,
    topic: &str,
    group: &str,
    args: &Args,
) -> Result<QueueConsumer> {
    client
        .new_queue_consumer(topic, group)
        .prefetch_messages(args.prefetch_messages)
        .prefetch_bytes(args.prefetch_bytes)
        .build()
        .await
        .map_err(anyhow::Error::new)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cumulative_batcher_flushes_boundaries_limits_timeouts_drains_and_errors() {
        let mut batcher = CumulativeAckBatcher::default();
        let mut ledger_acked = Vec::new();
        let mut window_acked = Vec::new();
        let batch_size = 3;
        let a10 = DeliveryBoundary {
            shard: "a".into(),
            offset: 10,
        };
        let a11 = DeliveryBoundary {
            shard: "a".into(),
            offset: 11,
        };
        let b1 = DeliveryBoundary {
            shard: "b".into(),
            offset: 1,
        };
        let a20 = DeliveryBoundary {
            shard: "a".into(),
            offset: 20,
        };

        assert!(!batcher.push(1, a10.clone(), batch_size));
        assert!(!batcher.should_flush_before(&a11));
        assert!(!batcher.push(2, a11, batch_size));
        assert!(batcher.should_flush_before(&b1));
        let flushed = batcher
            .flush_with(|mut batch| async {
                ledger_acked.extend(batch.iter().copied());
                window_acked.extend(batch.iter().copied());
                batch.clear();
                (batch, Ok(()))
            })
            .await
            .unwrap();
        assert_eq!(flushed, 2);
        assert!(!batcher.push(30, b1.clone(), batch_size));
        let b3 = DeliveryBoundary {
            shard: "b".into(),
            offset: 3,
        };
        assert!(batcher.should_flush_before(&b3));
        let gap_flush = batcher
            .flush_with(|mut batch| async {
                ledger_acked.extend(batch.iter().copied());
                window_acked.extend(batch.iter().copied());
                batch.clear();
                (batch, Ok(()))
            })
            .await
            .unwrap();
        assert_eq!(gap_flush, 1);
        assert!(!batcher.push(3, b3.clone(), batch_size));
        assert!(!batcher.push(
            4,
            DeliveryBoundary {
                shard: "b".into(),
                offset: 4,
            },
            batch_size,
        ));
        assert!(batcher.push(
            5,
            DeliveryBoundary {
                shard: "b".into(),
                offset: 5,
            },
            batch_size,
        ));
        let full = batcher
            .flush_with(|mut batch| async {
                ledger_acked.extend(batch.iter().copied());
                window_acked.extend(batch.iter().copied());
                batch.clear();
                (batch, Ok(()))
            })
            .await
            .unwrap();
        assert_eq!(full, 3);

        assert!(!batcher.push(6, a20.clone(), batch_size));
        let timeout = batcher
            .flush_with(|mut batch| async {
                ledger_acked.extend(batch.iter().copied());
                window_acked.extend(batch.iter().copied());
                batch.clear();
                (batch, Ok(()))
            })
            .await
            .unwrap();
        assert_eq!(timeout, 1);
        assert!(!batcher.push(
            7,
            DeliveryBoundary {
                shard: "a".into(),
                offset: 21,
            },
            batch_size,
        ));
        let drain = batcher
            .flush_with(|mut batch| async {
                ledger_acked.extend(batch.iter().copied());
                window_acked.extend(batch.iter().copied());
                batch.clear();
                (batch, Ok(()))
            })
            .await
            .unwrap();
        assert_eq!(drain, 1);

        assert!(!batcher.push(
            8,
            DeliveryBoundary {
                shard: "a".into(),
                offset: 30
            },
            batch_size,
        ));
        let failed = batcher
            .flush_with(|batch| async move { (batch, Err(anyhow::anyhow!("ACK failed"))) })
            .await;
        assert!(failed.is_err());
        assert_eq!(ledger_acked, vec![1, 2, 30, 3, 4, 5, 6, 7]);
        assert_eq!(window_acked, vec![1, 2, 30, 3, 4, 5, 6, 7]);
        assert_eq!(batcher.pending.len(), 1);
    }

    #[test]
    fn receive_generation_offsets_are_disjoint_and_checked() {
        let first = generation_sample_offset(0, 16, 3).unwrap();
        let second = generation_sample_offset(1, 16, 3).unwrap();
        assert_eq!(first, 0);
        assert_eq!(second, 48);
        assert!(generation_sample_offset(usize::MAX, 16, 3).is_err());
    }
}

pub async fn idle(consumer: &QueueConsumer, seconds: u64) -> Result<u64> {
    let started = Instant::now();
    match tokio::time::timeout(Duration::from_secs(seconds), consumer.receive()).await {
        Err(_) => elapsed(started),
        Ok(Ok(delivery)) => anyhow::bail!("Unexpected idle delivery {}", delivery.message_id()),
        Ok(Err(error)) => Err(error).context("Idle consumer failed"),
    }
}

pub async fn check_tail(consumer: &QueueConsumer) -> Result<()> {
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Some(delivery) = consumer.try_receive()? {
            anyhow::bail!(
                "Unexpected extra delivery after complete ledger: {}",
                delivery.message_id()
            );
        }
    }
    Ok(())
}
