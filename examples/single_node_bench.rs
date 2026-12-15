//! Bounded real-SDK measurements against a separate service process.

#[path = "single_node_bench/ledger.rs"]
mod ledger;
#[path = "single_node_bench/window.rs"]
mod window;
#[path = "single_node_bench/workload.rs"]
mod workload;

use std::{net::SocketAddr, path::PathBuf, process::ExitCode, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use clap::{Parser, ValueEnum};
use serde::Serialize;
use tidemq_protocol::Id;
use tidemq_sdk::{
    Client, Credentials, MetricsSnapshot, PolicyUpdate, QueueConsumer, ResourceLimits, TlsTrust,
};
use tokio::{io::AsyncWriteExt, time::timeout};

#[derive(Clone, Copy, Debug, PartialEq, Serialize, ValueEnum)]
enum Case {
    Traffic,
    Idle,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, ValueEnum)]
pub enum Mode {
    SendOnly,
    ReceiveOnly,
    #[default]
    FullChain,
}

#[derive(Clone, Parser, Serialize)]
#[command(about = "Bounded standalone real-SDK throughput, latency and idle measurement")]
struct Args {
    #[arg(long)]
    endpoint: SocketAddr,
    #[arg(long)]
    #[serde(skip)]
    ca: PathBuf,
    #[arg(long)]
    #[serde(skip)]
    token_file: PathBuf,
    /// Must not exist. Private reports include the complete identity and sequence ledger.
    #[arg(long)]
    #[serde(skip)]
    output_dir: PathBuf,
    #[arg(long, value_enum, default_value_t = Case::Traffic)]
    case: Case,
    #[arg(long, value_enum, default_value_t = Mode::FullChain)]
    mode: Mode,
    #[arg(long, default_value_t = 60)]
    steady_seconds: u64,
    #[arg(long, default_value_t = 5)]
    warmup_seconds: u64,
    #[arg(long, default_value_t = 2048)]
    messages: usize,
    #[arg(long, default_value_t = 1024)]
    message_bytes: usize,
    /// Shared original producer and Queue consumer, with this many send and ACK workers.
    #[arg(long, default_value_t = 4)]
    concurrency: usize,
    /// Number of ordered deliveries covered by one cumulative ACK.
    #[arg(long, default_value_t = 1)]
    ack_batch_size: usize,
    /// Number of same-route publishes sent in one durable batch request.
    #[arg(long, default_value_t = 1)]
    producer_batch_size: usize,
    /// Number of topic partitions used by the opt-in multi-group fixture.
    #[arg(long, default_value_t = 1)]
    topic_partitions: u32,
    #[arg(long, default_value_t = 1)]
    data_shards: usize,
    #[arg(long, default_value_t = 1)]
    connections_per_shard: usize,
    #[arg(long, default_value_t = 256)]
    prefetch_messages: u32,
    #[arg(long, default_value_t = 8 * 1024 * 1024)]
    prefetch_bytes: u32,
    #[arg(long, default_value = "explicit")]
    batch_mode: String,
    #[arg(long, default_value_t = 1024 * 1024)]
    max_batch_bytes: usize,
    #[arg(long, default_value_t = 200)]
    max_delay_us: u64,
    #[arg(long, default_value_t = 1024 * 1024 * 1024)]
    ledger_budget_bytes: usize,
    #[arg(long, default_value_t = 1)]
    receive_groups: usize,
    #[arg(long, default_value_t = 10)]
    idle_seconds: u64,
    #[arg(long, default_value_t = 120)]
    timeout_seconds: u64,
    /// Existing SDK request budget, including original-identity recovery.
    #[arg(long, default_value_t = 10)]
    request_timeout_seconds: u64,
    /// Publish ready.json, then wait for the harness to create output-dir/start.
    #[arg(long)]
    wait_for_start: bool,
    /// Retain integrity evidence, but omit timing summaries from profiled runs.
    #[arg(long)]
    profiled: bool,
}

impl Args {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.endpoint.ip().is_loopback() && self.endpoint.port() > 0,
            "A loopback endpoint with a nonzero port is required"
        );
        ensure!(self.messages > 0, "Messages must be greater than zero");
        ensure!(
            (32..=65_536).contains(&self.message_bytes),
            "Message bytes must fit the current 32-byte to 64-KiB SDK limit"
        );
        ensure!(
            (1..=32).contains(&self.concurrency) && self.concurrency <= self.messages,
            "Concurrency must be in 1..=32 and not exceed messages"
        );
        ensure!(
            (1..=256).contains(&self.ack_batch_size),
            "ACK batch size must be in 1..=256"
        );
        ensure!(
            (1..=4096).contains(&self.producer_batch_size),
            "Producer batch size must be in 1..=4096"
        );
        ensure!(
            (1..=16).contains(&self.topic_partitions),
            "Topic partitions above 16 are unsupported by the current server"
        );
        ensure!(
            self.data_shards == 1,
            "data-shards > 1 is unsupported by the current server"
        );
        ensure!(
            self.connections_per_shard == 1,
            "connections-per-shard > 1 is unsupported by the current SDK"
        );
        ensure!(
            self.prefetch_messages == 256,
            "Only the current SDK default prefetch-messages=256 is supported"
        );
        ensure!(
            self.prefetch_bytes == 8 * 1024 * 1024,
            "Only the current SDK default prefetch-bytes=8388608 is supported"
        );
        ensure!(
            self.batch_mode == "explicit",
            "Only batch-mode=explicit is supported by the current SDK"
        );
        ensure!(
            self.max_batch_bytes == 1024 * 1024,
            "Non-default max-batch-bytes is unsupported by the current SDK"
        );
        ensure!(
            self.max_delay_us == 200,
            "Non-default max-delay-us is unsupported by the current SDK"
        );
        ensure!(
            (1..=64).contains(&self.receive_groups),
            "Receive groups must be in 1..=64"
        );
        ensure!(
            self.mode == Mode::ReceiveOnly || self.receive_groups == 1,
            "receive-groups > 1 is only supported in receive-only mode"
        );
        ensure!(
            self.steady_seconds == 0
                || self
                    .warmup_seconds
                    .checked_add(self.steady_seconds)
                    .context("Warmup and steady duration overflow")?
                    < self.timeout_seconds,
            "Warmup plus steady duration must fit below the total timeout"
        );
        let active_publishers = self
            .concurrency
            .checked_mul(self.producer_batch_size)
            .context("Active publisher count overflow")?;
        let window_lanes = self
            .concurrency
            .checked_mul(self.receive_groups)
            .context("Window lane count overflow")?;
        let active_samples = if self.mode == Mode::ReceiveOnly {
            self.messages
                .checked_mul(self.receive_groups)
                .context("Receive-only seed sample count overflow")?
        } else {
            active_publishers
        };
        let window_memory = window::WindowLedger::required_active_bytes(active_samples)?
            .checked_add(window::WindowLedger::required_lane_bytes(window_lanes)?)
            .context("Minimum window ledger budget overflow")?;
        let minimum_memory = ledger::Ledger::required_bytes(active_publishers)?
            .checked_add(window_memory)
            .context("Minimum active ledger budget overflow")?;
        ensure!(
            minimum_memory <= self.ledger_budget_bytes,
            "Active benchmark state exceeds --ledger-budget-bytes"
        );
        ensure!(
            (1..=60).contains(&self.idle_seconds),
            "Idle seconds must be in 1..=60"
        );
        ensure!(
            (15..=600).contains(&self.timeout_seconds) && self.idle_seconds < self.timeout_seconds,
            "Timeout must be in 15..=600 and exceed idle seconds"
        );
        ensure!(
            (1..=120).contains(&self.request_timeout_seconds)
                && self.request_timeout_seconds < self.timeout_seconds,
            "Request timeout must be in 1..=120 and below the total timeout"
        );
        Ok(())
    }
}

#[derive(Serialize)]
struct Report<'a> {
    schema_version: u32,
    status: &'static str,
    configuration: &'a Args,
    elapsed_ns: Option<u64>,
    acknowledged_messages_per_second: Option<f64>,
    payload_bytes: Option<u64>,
    payload_bytes_per_second: Option<f64>,
    raw_bytes_per_sec: Option<f64>,
    gb_per_sec: Option<f64>,
    gib_per_sec: Option<f64>,
    msg_per_sec: Option<f64>,
    wire_bytes: Option<u64>,
    wire_bytes_per_second: Option<f64>,
    replication_bytes: Option<u64>,
    replication_bytes_per_second: Option<f64>,
    send_commit_latency: Option<ledger::Latency>,
    produce_to_receive_latency: Option<window::LatencySummary>,
    produce_to_ack_latency: Option<window::LatencySummary>,
    backlog_start: Option<u64>,
    backlog_end: Option<u64>,
    backlog_slope_per_sec: Option<f64>,
    #[serde(skip)]
    measurement_window: Option<window::Window>,
    sdk_before: Option<serde_json::Value>,
    sdk_after: Option<serde_json::Value>,
    sdk_after_tail: Option<serde_json::Value>,
    sdk_after_close: Option<serde_json::Value>,
    unresolved_sends: Vec<String>,
    unresolved_acks: Option<usize>,
    close_complete: bool,
    failure: Option<String>,
    failure_sdk_kind: Option<String>,
    failure_outcome_unknown: Option<bool>,
}

#[tokio::main(worker_threads = 4)]
async fn main() -> ExitCode {
    match run(&Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Measurement failed: {error:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: &Args) -> Result<()> {
    args.validate()?;
    let mut builder = tokio::fs::DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);
    builder
        .create(&args.output_dir)
        .await
        .context("Create a new output directory")?;
    let budget = Arc::new(ledger::Budget::new(args.ledger_budget_bytes));
    let ledger = Arc::new(ledger::Ledger::new(
        Id::new_v7()?,
        budget.clone(),
        args.concurrency,
        args.mode != Mode::FullChain,
    )?);
    let window_lanes = args
        .concurrency
        .checked_mul(args.receive_groups)
        .context("Window lane count overflow")?;
    let samples = Arc::new(window::WindowLedger::new(window_lanes, budget)?);
    let mut report = Report {
        schema_version: 2,
        status: "failed",
        configuration: args,
        elapsed_ns: None,
        acknowledged_messages_per_second: None,
        payload_bytes: None,
        payload_bytes_per_second: None,
        raw_bytes_per_sec: None,
        gb_per_sec: None,
        gib_per_sec: None,
        msg_per_sec: None,
        wire_bytes: None,
        wire_bytes_per_second: None,
        replication_bytes: None,
        replication_bytes_per_second: None,
        send_commit_latency: None,
        produce_to_receive_latency: None,
        produce_to_ack_latency: None,
        backlog_start: None,
        backlog_end: None,
        backlog_slope_per_sec: None,
        measurement_window: None,
        sdk_before: None,
        sdk_after: None,
        sdk_after_tail: None,
        sdk_after_close: None,
        unresolved_sends: Vec::new(),
        unresolved_acks: None,
        close_complete: false,
        failure: None,
        failure_sdk_kind: None,
        failure_outcome_unknown: None,
    };
    let mut client = None;
    let result = timeout(Duration::from_secs(args.timeout_seconds), async {
        let mut client_builder = Client::builder(
            args.endpoint.to_string(),
            TlsTrust::ca_file(&args.ca),
            Credentials::token_file(&args.token_file),
        )
        .request_timeout(Duration::from_secs(args.request_timeout_seconds));
        if args.producer_batch_size > 64 {
            let pending_requests = args.producer_batch_size.saturating_mul(4).max(512);
            client_builder = client_builder
                .pending_requests(u32::try_from(pending_requests)?)
                .pending_bytes(64 * 1024 * 1024);
        }
        client = Some(client_builder.build().await?);
        measure(
            args,
            client.as_ref().context("Client is unavailable")?,
            &ledger,
            &samples,
            &mut report,
        )
        .await
    })
    .await
    .context("Original measurement deadline exceeded")
    .and_then(|result| result);
    if let Err(error) = &result {
        failure(&mut report, error);
    }
    if let Some(client) = client {
        close_client(&client, &mut report).await;
    }
    if result.is_ok() && report.failure.is_none() {
        match summarize(&ledger, &samples, &mut report) {
            Ok(()) => report.status = "passed",
            Err(error) => failure(&mut report, &error),
        }
    }
    let ledger_bytes = serde_json::to_vec(&serde_json::json!({
        "run_id": workload::lock(&ledger).run_id,
        "entries": workload::lock(&ledger).entry_count()?,
    }))?;
    write(args, "ledger.json", ledger_bytes).await?;
    write(args, "report.json", serde_json::to_vec_pretty(&report)?).await?;
    ensure!(
        report.status == "passed",
        "Measurement invalid; see report.json and ledger.json"
    );
    Ok(())
}

async fn close_client(client: &Client, report: &mut Report<'_>) {
    match timeout(Duration::from_secs(5), client.close()).await {
        Ok(Ok(close))
            if close.local_cleanup_complete()
                && close.unresolved_joins() == 0
                && close.unresolved_sends() == 0
                && close.unresolved_acks() == 0
                && close.unresolved_reads() == 0 =>
        {
            report.close_complete = true
        }
        Ok(Ok(close)) => {
            report
                .failure
                .get_or_insert_with(|| format!("SDK close incomplete: {close:?}"));
        }
        Ok(Err(error)) => {
            report.failure.get_or_insert_with(|| {
                format!("SDK close failed: {:#}", anyhow::Error::new(error))
            });
        }
        Err(error) => {
            report.failure.get_or_insert_with(|| {
                format!("SDK close timed out: {:#}", anyhow::Error::new(error))
            });
        }
    }
    let after = client.metrics().snapshot();
    report.sdk_after_close = Some(metrics(after));
    if after.unknown != 0 {
        report
            .failure
            .get_or_insert_with(|| "SDK observed an Unknown outcome during this run".into());
    }
}

fn failure(report: &mut Report<'_>, error: &anyhow::Error) {
    report.failure = Some(format!("{error:#}"));
    if let Some(error) = error
        .chain()
        .find_map(|source| source.downcast_ref::<tidemq_sdk::Error>())
    {
        report.failure_sdk_kind = Some(format!("{:?}", error.kind()));
        report.failure_outcome_unknown = Some(error.outcome_unknown());
    }
}

async fn measure(
    args: &Args,
    client: &Client,
    ledger: &workload::SharedLedger,
    samples: &workload::SharedWindowLedger,
    report: &mut Report<'_>,
) -> Result<()> {
    let run = workload::lock(ledger).run_id;
    let tenant_name = format!("perf-{run}");
    let admin = client.admin();
    let tenant = admin
        .create_tenant(&tenant_name)
        .await
        .context("Create benchmark tenant")?;
    admin
        .create_namespace(tenant, "default")
        .await
        .context("Create benchmark namespace")?;
    let quota_update = admin
        .set_tenant_limits(
            tenant,
            ResourceLimits::builder()
                .publish_bytes_per_second(2_000_000_000)
                .consume_bytes_per_second(2_000_000_000)
                .build()?,
        )
        .await
        .context("Raise benchmark tenant throughput limits")?;
    ensure!(
        matches!(quota_update, PolicyUpdate::Applied),
        "Benchmark tenant throughput limits were superseded"
    );
    let topic = format!("{tenant_name}/default/messages");
    admin
        .create_topic_with_partitions(&topic, args.topic_partitions)
        .await
        .context("Create benchmark topic")?;
    let pending_bytes = args
        .producer_batch_size
        .checked_mul(8 * 1024)
        .context("Producer pending byte budget overflow")?
        .clamp(8 * 1024 * 1024, 32 * 1024 * 1024);
    let producer = client
        .new_producer(&topic)
        .max_pending_sends(u32::try_from(args.producer_batch_size.max(64))?)
        .max_pending_bytes(u32::try_from(pending_bytes)?)
        .build()
        .await?;
    let mut consumers = if args.case == Case::Idle {
        vec![build_consumer(client, &topic, "perf", args).await?]
    } else {
        Vec::new()
    };
    write(
        args,
        "ready.json",
        serde_json::to_vec(&serde_json::json!({"topic":topic,"run_id":run}))?,
    )
    .await?;
    if args.wait_for_start {
        wait_marker(args, "start").await?;
    }
    let before = client.metrics().snapshot();
    report.sdk_before = Some(metrics(before));
    ensure!(
        before.unknown == 0,
        "SDK observed an Unknown outcome during setup"
    );
    let result = match args.case {
        Case::Traffic => {
            let (window, built) =
                workload::run_window(args, client, &producer, &topic, ledger, samples).await?;
            report.measurement_window = Some(window);
            let elapsed = u64::try_from(window.end.duration_since(window.start).as_nanos())?;
            consumers = built;
            Ok(elapsed)
        }
        Case::Idle => {
            workload::idle(
                consumers.first().context("Idle consumer is unavailable")?,
                args.idle_seconds,
            )
            .await
        }
    };
    report.sdk_after = Some(metrics(client.metrics().snapshot()));
    report.unresolved_sends = producer
        .pending_sends()
        .await?
        .iter()
        .map(|pending| format!("{pending:?}"))
        .collect();
    let mut pending_acks = 0_usize;
    for consumer in &consumers {
        pending_acks = pending_acks
            .checked_add(consumer.pending_acks().await?.len())
            .context("Pending ACK count overflow")?;
    }
    report.unresolved_acks = Some(pending_acks);
    report.elapsed_ns = Some(result?);
    ensure!(
        client.metrics().snapshot().unknown == before.unknown,
        "SDK observed an Unknown outcome; measurement is invalid"
    );
    ensure!(
        report.unresolved_sends.is_empty() && report.unresolved_acks == Some(0),
        "Original Pending operations remain unresolved"
    );
    for consumer in &consumers {
        workload::check_tail(consumer).await?;
    }
    if !consumers.is_empty() {
        report.sdk_after_tail = Some(metrics(client.metrics().snapshot()));
    }
    write(args, "finished.json", b"{}\n".to_vec()).await?;
    if args.wait_for_start {
        wait_marker(args, "collected").await?;
    }
    for consumer in consumers {
        consumer.close().await?;
    }
    producer.close().await?;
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

fn summarize(
    ledger: &workload::SharedLedger,
    samples: &workload::SharedWindowLedger,
    report: &mut Report<'_>,
) -> Result<()> {
    if report.configuration.mode == Mode::FullChain {
        workload::lock(ledger).complete()?;
    } else {
        workload::lock(ledger).complete_send_only()?;
    }
    if report.configuration.case != Case::Traffic || report.configuration.profiled {
        return Ok(());
    }
    let window = report.measurement_window.context("Missing steady window")?;
    let mode = match report.configuration.mode {
        Mode::SendOnly => window::Mode::SendOnly,
        Mode::ReceiveOnly => window::Mode::ReceiveOnly,
        Mode::FullChain => window::Mode::FullChain,
    };
    let summary = samples.summarize(window, mode)?;
    report.payload_bytes = Some(summary.raw_bytes);
    report.payload_bytes_per_second = Some(summary.raw_bytes_per_sec);
    report.raw_bytes_per_sec = Some(summary.raw_bytes_per_sec);
    report.gb_per_sec = Some(summary.gb_per_sec);
    report.gib_per_sec = Some(summary.gib_per_sec);
    report.msg_per_sec = Some(summary.msg_per_sec);
    report.acknowledged_messages_per_second = Some(summary.msg_per_sec);
    report.backlog_start = Some(summary.backlog_start);
    report.backlog_end = Some(summary.backlog_end);
    report.backlog_slope_per_sec = Some(summary.backlog_slope_per_sec);
    let latency = ledger::Latency {
        samples: usize::try_from(summary.messages)?,
        p50_ns: summary.p50_ns,
        p95_ns: summary.p95_ns,
        p99_ns: summary.p99_ns,
        p999_ns: summary.p999_ns,
    };
    if report.configuration.mode == Mode::SendOnly {
        report.send_commit_latency = Some(latency);
    } else if report.configuration.mode == Mode::FullChain {
        report.produce_to_receive_latency = summary.produce_to_receive_latency;
        report.produce_to_ack_latency = summary.produce_to_ack_latency;
    } else {
        report.produce_to_receive_latency = Some(window::LatencySummary {
            samples: usize::try_from(summary.messages)?,
            p50_ns: summary.p50_ns,
            p95_ns: summary.p95_ns,
            p99_ns: summary.p99_ns,
            p999_ns: summary.p999_ns,
        });
    }
    Ok(())
}

fn metrics(value: MetricsSnapshot) -> serde_json::Value {
    serde_json::json!({"requests":value.requests,"retries":value.retries,"unknown":value.unknown,
        "deliveries":value.deliveries,"acknowledged":value.acknowledged,"pending_sends":value.pending_sends,
        "active_deliveries":value.active_deliveries,"admitted_bytes":value.admitted_bytes,
        "request_duration_ns":value.request_duration_ns,"admission_wait_ns":value.admission_wait_ns})
}

async fn wait_marker(args: &Args, name: &str) -> Result<()> {
    loop {
        match tokio::fs::symlink_metadata(args.output_dir.join(name)).await {
            Ok(metadata) => {
                ensure!(
                    metadata.is_file() && metadata.len() == 0,
                    "Harness marker must be an empty regular file"
                );
                return Ok(());
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            Err(error) => return Err(error.into()),
        }
    }
}

async fn write(args: &Args, name: &str, bytes: Vec<u8>) -> Result<()> {
    ensure!(bytes.len() <= 128 * 1024 * 1024, "Artifact exceeds 128 MiB");
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options.open(args.output_dir.join(name)).await?;
    file.write_all(&bytes).await?;
    file.sync_all().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args() -> Args {
        Args::try_parse_from([
            "bench",
            "--endpoint",
            "127.0.0.1:7410",
            "--ca",
            "ca.pem",
            "--token-file",
            "token",
            "--output-dir",
            "new-output",
        ])
        .unwrap()
    }

    #[test]
    fn payload_above_512_mib_passes_bounded_active_budget_validation() {
        let mut value = args();
        let payload_bytes = 512 * 1024 * 1024 + 1;
        value.messages = 3_033_169;
        value.message_bytes = 177;
        value.ledger_budget_bytes = 1024 * 1024;
        assert_eq!(
            value.messages.checked_mul(value.message_bytes),
            Some(payload_bytes)
        );
        assert!(value.validate().is_ok());
    }

    #[test]
    fn active_memory_budget_does_not_scale_with_timed_message_count() {
        let mut value = args();
        value.ledger_budget_bytes = 1024 * 1024;
        value.messages = usize::MAX;
        assert!(value.validate().is_ok());
        value.mode = Mode::ReceiveOnly;
        assert!(value.validate().is_err());
    }

    #[test]
    fn cli_enforces_budget_and_current_sdk_capabilities() {
        let mut value = args();
        value.validate().unwrap();
        value.messages = 0;
        assert!(value.validate().is_err());
        value.messages = usize::MAX;
        assert!(value.validate().is_ok());
        value.messages = 2048;
        value.ledger_budget_bytes = 1;
        assert!(value.validate().is_err());
        value.ledger_budget_bytes = 1024 * 1024 * 1024;
        value.message_bytes = 256 * 1024 + 1;
        assert!(value.validate().is_err());
        value.message_bytes = 65_536;
        assert!(value.validate().is_ok());
        value.message_bytes = 65_537;
        assert!(value.validate().is_err());
        value.message_bytes = 1024;
        value.messages = 4;
        value.concurrency = 5;
        assert!(value.validate().is_err());
        value.concurrency = 4;
        value.ack_batch_size = 257;
        assert!(value.validate().is_err());
        value.ack_batch_size = 1;
        value.producer_batch_size = 4_097;
        assert!(value.validate().is_err());
        value.producer_batch_size = 1;
        value.topic_partitions = 32;
        assert!(value.validate().is_err());
        value.topic_partitions = 1;
        value.data_shards = 4;
        assert!(value.validate().is_err());
        value.data_shards = 1;
        value.connections_per_shard = 2;
        assert!(value.validate().is_err());
        value.connections_per_shard = 1;
        value.receive_groups = 2;
        assert!(value.validate().is_err());
        value.receive_groups = 1;
        value.timeout_seconds = 601;
        assert!(value.validate().is_err());
        value.timeout_seconds = 120;
        value.endpoint = "192.0.2.1:7410".parse().unwrap();
        assert!(value.validate().is_err());
    }

    #[test]
    fn receive_groups_are_bounded_by_mode_and_lane_memory_is_budgeted() {
        let mut value = args();
        for mode in [Mode::SendOnly, Mode::FullChain] {
            value.mode = mode;
            value.receive_groups = 2;
            assert!(value.validate().is_err());
        }

        value.mode = Mode::ReceiveOnly;
        value.receive_groups = 65;
        assert!(value.validate().is_err());

        value.receive_groups = 2;
        let lanes = value.concurrency * value.receive_groups;
        let lane_bytes = window::WindowLedger::required_lane_bytes(lanes).unwrap();
        let active_samples = value.messages * value.receive_groups;
        let minimum_memory = ledger::Ledger::required_bytes(value.concurrency).unwrap()
            + window::WindowLedger::required_active_bytes(active_samples).unwrap()
            + lane_bytes;
        value.ledger_budget_bytes = minimum_memory - 1;
        assert!(value.validate().is_err());
        value.ledger_budget_bytes = minimum_memory;
        assert!(value.validate().is_ok());
    }

    #[test]
    fn configuration_never_serializes_credentials_or_private_paths() {
        let text = serde_json::to_string(&args()).unwrap();
        for hidden in ["token_file", "ca.pem", "new-output"] {
            assert!(!text.contains(hidden));
        }
    }

    #[test]
    fn request_deadline_remains_bounded_by_the_original_task_deadline() {
        let mut value = args();
        value.request_timeout_seconds = 30;
        value.validate().unwrap();
        value.request_timeout_seconds = 0;
        assert!(value.validate().is_err());
        value.request_timeout_seconds = 120;
        assert!(value.validate().is_err());
        value.timeout_seconds = 600;
        value.validate().unwrap();
        value.request_timeout_seconds = 121;
        assert!(value.validate().is_err());
    }

    #[tokio::test]
    async fn failed_setup_retains_a_failed_report_and_unsubmitted_identity_ledger() {
        let mut value = args();
        value.output_dir =
            std::env::temp_dir().join(format!("tidemq-perf-{}", Id::new_v7().unwrap()));
        value.ca = value.output_dir.join("missing-ca.pem");
        value.token_file = value.output_dir.join("missing.token");
        value.messages = 4;
        assert!(run(&value).await.is_err());
        let report: serde_json::Value = serde_json::from_slice(
            &tokio::fs::read(value.output_dir.join("report.json"))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(report.get("status").unwrap(), "failed");
        assert!(
            report
                .get("acknowledged_messages_per_second")
                .unwrap()
                .is_null()
        );
        let ledger: serde_json::Value = serde_json::from_slice(
            &tokio::fs::read(value.output_dir.join("ledger.json"))
                .await
                .unwrap(),
        )
        .unwrap();
        let entries = ledger.get("entries").and_then(serde_json::Value::as_u64);
        assert_eq!(entries, Some(0));
        assert!(run(&value).await.is_err());
        tokio::fs::remove_dir_all(value.output_dir).await.unwrap();
    }
}
