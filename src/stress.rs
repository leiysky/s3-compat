use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use clap::ValueEnum;
use futures::TryStreamExt;
use opendal::Buffer;
use opendal::Operator;
use serde::Serialize;
use tokio::task::JoinSet;

use crate::Cancellation;
use crate::Diagnostic;
use crate::OP_CONCURRENCY;
use crate::READ_CHUNK_SIZE;
use crate::RetryTracker;
use crate::TestFailure;
use crate::TestResult;
use crate::TestSuccess;
use crate::WRITE_CHUNK_SIZE;
use crate::delete_operator;
use crate::diagnostic_summary;
use crate::fast_read_operator;
use crate::fetch_ranges;
use crate::make_data;
use crate::make_object_payload;
use crate::print_diagnostic;
use crate::read_operator;
use crate::verify_buffer_equal;
use crate::verify_equal;
use crate::verify_range_count;
use crate::write_operator;

const ERROR_SAMPLE_LIMIT: usize = 3;
const LATENCY_SAMPLE_LIMIT: usize = 100_000;
const MAX_CONCURRENCY: usize = 64;
const MAX_WRITE_VERIFY_SAMPLES: usize = 100;
const MAX_ESTIMATED_CLIENT_MEMORY_BYTES: u64 = 8 * GIB;
const MIB: f64 = 1024.0 * 1024.0;
const GIB: u64 = 1024 * 1024 * 1024;

#[derive(Debug, Clone, clap::Args)]
pub(crate) struct StressArgs {
    /// Compatibility checks to run before applying load.
    #[arg(long, value_enum, default_value_t = Preflight::Functional)]
    preflight: Preflight,

    /// Workload to execute.
    #[arg(long, value_enum, default_value_t = Workload::Mixed)]
    workload: Workload,

    /// Requested workload duration, for example 30s, 5m, or 1h.
    #[arg(long, default_value = "60s", value_parser = parse_duration)]
    duration: Duration,

    /// Number of concurrent workers.
    #[arg(long, default_value_t = 4)]
    concurrency: usize,

    /// Size of stress objects in MiB.
    #[arg(long, default_value_t = 64, value_parser = clap::value_parser!(u64).range(17..=1024))]
    pub(crate) object_size_mib: u64,

    /// Number of immutable objects prepared for read and mixed workloads.
    #[arg(long, default_value_t = 4)]
    seed_objects: usize,

    /// Size of each random range read in KiB.
    #[arg(long, default_value_t = 256, value_parser = clap::value_parser!(u64).range(1..))]
    range_size_kib: u64,

    /// Maximum cumulative data written by the stress workload in GiB.
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..))]
    max_total_gib: u64,

    /// Number of successful multipart writes sampled across the workload and read back.
    #[arg(long, default_value_t = 3)]
    write_verify_samples: usize,

    /// Fail when the observed error rate exceeds this fraction.
    #[arg(long, default_value_t = 0.01)]
    max_error_rate: f64,

    /// Optional minimum successful multipart write throughput in MiB/s.
    #[arg(long)]
    min_write_mib_s: Option<f64>,

    /// Optional minimum successful full-read throughput in MiB/s.
    #[arg(long)]
    min_read_mib_s: Option<f64>,

    /// Optional maximum aggregate p99 operation latency in milliseconds.
    #[arg(long)]
    max_p99_ms: Option<f64>,
}

impl StressArgs {
    pub(crate) fn preflight(&self) -> Preflight {
        self.preflight
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.duration.is_zero() {
            return Err("--duration must be greater than zero".to_string());
        }
        if self.concurrency == 0 {
            return Err("--concurrency must be greater than zero".to_string());
        }
        if self.concurrency > MAX_CONCURRENCY {
            return Err(format!(
                "--concurrency must not exceed {MAX_CONCURRENCY} workers"
            ));
        }
        if self.seed_objects == 0 {
            return Err("--seed-objects must be greater than zero".to_string());
        }
        if self.write_verify_samples == 0 || self.write_verify_samples > MAX_WRITE_VERIFY_SAMPLES {
            return Err(format!(
                "--write-verify-samples must be between 1 and {MAX_WRITE_VERIFY_SAMPLES}"
            ));
        }
        if !(0.0..=1.0).contains(&self.max_error_rate) || !self.max_error_rate.is_finite() {
            return Err("--max-error-rate must be a finite value between 0 and 1".to_string());
        }
        for (name, value) in [
            ("--min-write-mib-s", self.min_write_mib_s),
            ("--min-read-mib-s", self.min_read_mib_s),
            ("--max-p99-ms", self.max_p99_ms),
        ] {
            if value.is_some_and(|value| !value.is_finite() || value < 0.0) {
                return Err(format!("{name} must be a finite non-negative value"));
            }
        }

        let object_size = self.object_size_bytes()?;
        let range_size = self.range_size_bytes()?;
        if range_size > object_size {
            return Err("--range-size-kib must not exceed --object-size-mib".to_string());
        }
        let seed_bytes = object_size
            .checked_mul(self.seed_objects as u64)
            .ok_or_else(|| "seed object size overflow".to_string())?;
        if self.needs_seeds() && seed_bytes > self.max_total_bytes()? {
            return Err(format!(
                "seed objects require {seed_bytes} bytes, exceeding --max-total-gib"
            ));
        }
        let per_worker_bytes = match self.workload {
            Workload::Read | Workload::Mixed => object_size,
            Workload::Range => range_size,
            Workload::Write => 0,
        };
        let estimated_client_memory = object_size
            .checked_add(
                per_worker_bytes
                    .checked_mul(self.concurrency as u64)
                    .ok_or_else(|| "estimated client memory overflow".to_string())?,
            )
            .ok_or_else(|| "estimated client memory overflow".to_string())?;
        if estimated_client_memory > MAX_ESTIMATED_CLIENT_MEMORY_BYTES {
            return Err(format!(
                "estimated client buffers require {}MiB, exceeding the 8192MiB safety limit; reduce --concurrency or --object-size-mib",
                estimated_client_memory / 1024 / 1024
            ));
        }
        Ok(())
    }

    fn object_size_bytes(&self) -> Result<u64, String> {
        self.object_size_mib
            .checked_mul(1024 * 1024)
            .ok_or_else(|| "--object-size-mib is too large".to_string())
    }

    fn range_size_bytes(&self) -> Result<u64, String> {
        self.range_size_kib
            .checked_mul(1024)
            .ok_or_else(|| "--range-size-kib is too large".to_string())
    }

    fn max_total_bytes(&self) -> Result<u64, String> {
        self.max_total_gib
            .checked_mul(GIB)
            .ok_or_else(|| "--max-total-gib is too large".to_string())
    }

    fn needs_seeds(&self) -> bool {
        !matches!(self.workload, Workload::Write)
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum Preflight {
    Functional,
    Smoke,
    None,
}

#[derive(Debug, Clone, Copy, ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
enum Workload {
    Write,
    Read,
    Range,
    Mixed,
}

impl Workload {
    fn as_str(self) -> &'static str {
        match self {
            Self::Write => "write",
            Self::Read => "read",
            Self::Range => "range",
            Self::Mixed => "mixed",
        }
    }
}

impl std::fmt::Display for Workload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct PerformanceReport {
    workload: Workload,
    requested_duration_ms: u64,
    actual_duration_ms: u64,
    concurrency: usize,
    object_size_bytes: u64,
    range_size_bytes: u64,
    max_total_bytes: u64,
    write_budget_consumed_bytes: u64,
    cap_reached: bool,
    interrupted: bool,
    stop_reason: String,
    attempted: u64,
    succeeded: u64,
    failed: u64,
    error_rate: f64,
    setup_retry_count: u32,
    retry_count: u32,
    fallback_count: u64,
    successful_multipart_writes: u64,
    write_verification_requested: usize,
    write_verification_selected: usize,
    write_verification_completed: usize,
    incomplete_multipart_uploads_possible: bool,
    ops_per_second: f64,
    aggregate_mib_per_second: f64,
    latency_sampling: &'static str,
    aggregate_latency_observations: u64,
    aggregate_latency_samples: usize,
    aggregate_latency_ms: LatencyReport,
    operations: Vec<OperationReport>,
}

impl PerformanceReport {
    pub(crate) fn incomplete_multipart_uploads_possible(&self) -> bool {
        self.incomplete_multipart_uploads_possible
    }
}

#[derive(Debug, Serialize)]
struct OperationReport {
    operation: &'static str,
    attempted: u64,
    succeeded: u64,
    failed: u64,
    bytes: u64,
    retry_count: u32,
    fallback_count: u64,
    ops_per_second: f64,
    mib_per_second: f64,
    latency_observations: u64,
    latency_samples: usize,
    latency_ms: LatencyReport,
    error_samples: Vec<Diagnostic>,
    fallback_samples: Vec<Diagnostic>,
}

#[derive(Debug, Default, Serialize)]
struct LatencyReport {
    p50: f64,
    p95: f64,
    p99: f64,
    max: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum OperationKind {
    Write,
    Read,
    Range,
    Delete,
    List,
}

impl OperationKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Write => "multipart_write",
            Self::Read => "full_read",
            Self::Range => "range_read",
            Self::Delete => "delete",
            Self::List => "recursive_list",
        }
    }
}

#[derive(Default)]
struct MutableStats {
    attempted: u64,
    succeeded: u64,
    failed: u64,
    bytes: u64,
    retry_count: u32,
    fallback_count: u64,
    latency_observations: u64,
    latency_us: Vec<u64>,
    max_latency_us: u64,
    sample_salt: u64,
    error_samples: Vec<Diagnostic>,
    fallback_samples: Vec<Diagnostic>,
}

impl MutableStats {
    fn with_salt(sample_salt: u64) -> Self {
        Self {
            sample_salt,
            ..Self::default()
        }
    }

    fn record(&mut self, outcome: OperationOutcome, elapsed: Duration) {
        self.attempted += 1;
        self.retry_count = self.retry_count.saturating_add(outcome.retry_count);
        self.record_latency(duration_us(elapsed));
        if let Some(diagnostic) = outcome.fallback {
            self.fallback_count += 1;
            if self.fallback_samples.len() < ERROR_SAMPLE_LIMIT {
                self.fallback_samples.push(diagnostic);
            }
        }
        match outcome.result {
            Ok(()) => {
                self.succeeded += 1;
                self.bytes = self.bytes.saturating_add(outcome.bytes);
            }
            Err(diagnostic) => {
                self.failed += 1;
                if self.error_samples.len() < ERROR_SAMPLE_LIMIT {
                    self.error_samples.push(diagnostic);
                }
            }
        }
    }

    fn merge(&mut self, mut other: Self) {
        self.attempted = self.attempted.saturating_add(other.attempted);
        self.succeeded = self.succeeded.saturating_add(other.succeeded);
        self.failed = self.failed.saturating_add(other.failed);
        self.bytes = self.bytes.saturating_add(other.bytes);
        self.retry_count = self.retry_count.saturating_add(other.retry_count);
        self.fallback_count = self.fallback_count.saturating_add(other.fallback_count);
        let self_observations = self.latency_observations;
        let other_observations = other.latency_observations;
        merge_latency_reservoirs(
            &mut self.latency_us,
            self_observations,
            &mut other.latency_us,
            other_observations,
            self.sample_salt ^ other.sample_salt,
        );
        self.latency_observations = self_observations.saturating_add(other_observations);
        self.max_latency_us = self.max_latency_us.max(other.max_latency_us);
        self.sample_salt = mix64(self.sample_salt ^ other.sample_salt ^ self.latency_observations);
        let remaining_errors = ERROR_SAMPLE_LIMIT.saturating_sub(self.error_samples.len());
        self.error_samples
            .extend(other.error_samples.into_iter().take(remaining_errors));
        let remaining_fallbacks = ERROR_SAMPLE_LIMIT.saturating_sub(self.fallback_samples.len());
        self.fallback_samples
            .extend(other.fallback_samples.into_iter().take(remaining_fallbacks));
    }

    fn record_latency(&mut self, value: u64) {
        self.latency_observations = self.latency_observations.saturating_add(1);
        self.max_latency_us = self.max_latency_us.max(value);
        if self.latency_us.len() < LATENCY_SAMPLE_LIMIT {
            self.latency_us.push(value);
            return;
        }

        let index = reservoir_index(self.latency_observations, self.sample_salt);
        if index < LATENCY_SAMPLE_LIMIT as u64 {
            self.latency_us[index as usize] = value;
        }
    }
}

#[derive(Default)]
struct WorkerStats {
    operations: BTreeMap<OperationKind, MutableStats>,
    sample_salt: u64,
}

impl WorkerStats {
    fn new(worker_id: usize) -> Self {
        Self {
            operations: BTreeMap::new(),
            sample_salt: mix64(worker_id as u64 ^ 0x6c61_7465_6e63_792d),
        }
    }

    fn record(&mut self, outcome: OperationOutcome, elapsed: Duration) {
        let kind = outcome.kind;
        let sample_salt = mix64(self.sample_salt ^ kind as u64);
        self.operations
            .entry(kind)
            .or_insert_with(|| MutableStats::with_salt(sample_salt))
            .record(outcome, elapsed);
    }

    fn merge(&mut self, other: Self) {
        for (kind, stats) in other.operations {
            if let Some(current) = self.operations.get_mut(&kind) {
                current.merge(stats);
            } else {
                self.operations.insert(kind, stats);
            }
        }
    }
}

struct OperationOutcome {
    kind: OperationKind,
    bytes: u64,
    retry_count: u32,
    fallback: Option<Diagnostic>,
    result: Result<(), Diagnostic>,
}

struct Shared {
    op: Operator,
    workload: Workload,
    base_payload: Buffer,
    object_size: u64,
    range_size: u64,
    seed_paths: Arc<Vec<String>>,
    created_paths: Arc<Mutex<Vec<String>>>,
    write_verify_paths: Arc<Mutex<Vec<String>>>,
    write_verify_sample_limit: usize,
    successful_write_count: Arc<AtomicU64>,
    next_id: Arc<AtomicU64>,
    cumulative_written: Arc<AtomicU64>,
    max_total_bytes: u64,
    cap_reached: Arc<AtomicBool>,
    incomplete_multipart_uploads_possible: Arc<AtomicBool>,
    running: Arc<AtomicBool>,
    cancellation: Cancellation,
    request_timeout: Duration,
}

pub(crate) async fn run(
    op: &Operator,
    args: &StressArgs,
    cancellation: &Cancellation,
    request_timeout: Duration,
) -> TestResult {
    let object_size = args.object_size_bytes().map_err(config_failure)?;
    let range_size = args.range_size_bytes().map_err(config_failure)?;
    let max_total_bytes = args.max_total_bytes().map_err(config_failure)?;
    let object_size_usize = usize::try_from(object_size)
        .map_err(|_| config_failure("stress object size does not fit this platform".to_string()))?;
    let base_payload = Buffer::from(make_data(object_size_usize));

    let mut seed_paths = Vec::new();
    let mut setup_retries = 0u32;
    if args.needs_seeds() {
        for index in 0..args.seed_objects {
            if cancellation.is_cancelled() {
                return Ok(interrupted_setup(setup_retries, "stress seed setup"));
            }
            let path = format!("stress/seeds/{index}.bin");
            let payload = make_object_payload(&base_payload, &path);
            let tracker = RetryTracker::new("stress seed write", &path);
            let write_op = write_operator(op, tracker.clone());
            let upload = write_op
                .write_with(&path, payload)
                .chunk(WRITE_CHUNK_SIZE)
                .concurrent(OP_CONCURRENCY);
            match tokio::time::timeout(request_timeout, upload).await {
                Ok(Ok(_)) => {}
                Ok(Err(err)) => {
                    return Err(TestFailure::new(
                        setup_retries.saturating_add(tracker.count()),
                        Diagnostic::opendal("multipart upload (stress seed)", Some(&path), err),
                    ));
                }
                Err(_) if cancellation.is_cancelled() => {
                    return Ok(interrupted_setup(
                        setup_retries.saturating_add(tracker.count()),
                        "stress seed upload",
                    ));
                }
                Err(_) => {
                    return Err(TestFailure::new(
                        setup_retries.saturating_add(tracker.count()),
                        Diagnostic::message(
                            "stress seed upload deadline exceeded",
                            "multipart upload (stress seed)",
                            Some(&path),
                            "the upload did not finish before --request-timeout",
                        )
                        .class("timeout")
                        .detail("timeout_ms", duration_ms(request_timeout)),
                    ));
                }
            }
            setup_retries = setup_retries.saturating_add(tracker.count());
            seed_paths.push(path);
        }

        if cancellation.is_cancelled() {
            return Ok(interrupted_setup(setup_retries, "stress seed setup"));
        }
        let verify_path = &seed_paths[0];
        let tracker = RetryTracker::new("stress seed verify", verify_path);
        let read_op = read_operator(op, tracker.clone());
        let read = read_op
            .read_with(verify_path)
            .chunk(READ_CHUNK_SIZE)
            .concurrent(OP_CONCURRENCY);
        let actual = match tokio::time::timeout(request_timeout, read).await {
            Ok(Ok(actual)) => actual,
            Ok(Err(err)) => {
                return Err(TestFailure::new(
                    setup_retries.saturating_add(tracker.count()),
                    Diagnostic::opendal("GetObject (verify stress seed)", Some(verify_path), err),
                ));
            }
            Err(_) if cancellation.is_cancelled() => {
                return Ok(interrupted_setup(
                    setup_retries.saturating_add(tracker.count()),
                    "stress seed verification",
                ));
            }
            Err(_) => {
                return Err(TestFailure::new(
                    setup_retries.saturating_add(tracker.count()),
                    Diagnostic::message(
                        "stress seed read deadline exceeded",
                        "GetObject (verify stress seed)",
                        Some(verify_path),
                        "the read did not finish before --request-timeout",
                    )
                    .class("timeout")
                    .detail("timeout_ms", duration_ms(request_timeout)),
                ));
            }
        };
        setup_retries = setup_retries.saturating_add(tracker.count());
        let expected = make_object_payload(&base_payload, verify_path);
        verify_buffer_equal(
            "stress seed",
            "verify stress seed body",
            verify_path,
            &actual,
            &expected,
        )
        .map_err(|diagnostic| TestFailure::new(setup_retries, *diagnostic))?;
    }

    let seed_bytes = object_size.saturating_mul(seed_paths.len() as u64);
    let shared = Arc::new(Shared {
        op: op.clone(),
        workload: args.workload,
        base_payload,
        object_size,
        range_size,
        seed_paths: Arc::new(seed_paths),
        created_paths: Arc::new(Mutex::new(Vec::new())),
        write_verify_paths: Arc::new(Mutex::new(Vec::new())),
        write_verify_sample_limit: args.write_verify_samples,
        successful_write_count: Arc::new(AtomicU64::new(0)),
        next_id: Arc::new(AtomicU64::new(0)),
        cumulative_written: Arc::new(AtomicU64::new(seed_bytes)),
        max_total_bytes,
        cap_reached: Arc::new(AtomicBool::new(false)),
        incomplete_multipart_uploads_possible: Arc::new(AtomicBool::new(false)),
        running: Arc::new(AtomicBool::new(true)),
        cancellation: cancellation.clone(),
        request_timeout,
    });

    println!(
        "LOAD workload={} duration={} concurrency={} object={}MiB range={}KiB max_written={}GiB",
        args.workload,
        humantime::format_duration(args.duration),
        args.concurrency,
        args.object_size_mib,
        args.range_size_kib,
        args.max_total_gib,
    );

    let started = Instant::now();
    let deadline = started + args.duration;
    let mut workers = JoinSet::new();
    for worker_id in 0..args.concurrency {
        let shared = shared.clone();
        workers.spawn(async move { run_worker(shared, worker_id, deadline).await });
    }

    let mut combined = WorkerStats::default();
    let mut join_failure = None;
    while let Some(result) = workers.join_next().await {
        match result {
            Ok(stats) => combined.merge(stats),
            Err(err) if join_failure.is_none() => {
                shared.running.store(false, Ordering::Relaxed);
                workers.abort_all();
                join_failure = Some(err.to_string());
            }
            Err(_) => {}
        }
    }
    shared.running.store(false, Ordering::Relaxed);
    if let Some(message) = join_failure {
        return Err(TestFailure::new(
            setup_retries,
            Diagnostic::message(
                "stress worker task failed",
                "join stress worker",
                Some("stress/"),
                message,
            ),
        ));
    }

    let elapsed = started.elapsed();
    let interrupted = cancellation.is_cancelled();
    let write_verification_selected = lock(&shared.write_verify_paths).len();
    let (write_verification_completed, verification_retries, verification_failure) = if interrupted
    {
        (0, 0, None)
    } else {
        verify_stress_writes(&shared).await
    };
    setup_retries = setup_retries.saturating_add(verification_retries);
    let performance = build_report(
        args,
        combined,
        RunSummary {
            elapsed,
            cumulative_written_bytes: shared.cumulative_written.load(Ordering::Relaxed),
            cap_reached: shared.cap_reached.load(Ordering::Relaxed),
            interrupted,
            setup_retry_count: setup_retries,
            successful_multipart_writes: shared.successful_write_count.load(Ordering::Relaxed),
            write_verification_selected,
            write_verification_completed,
            incomplete_multipart_uploads_possible: shared
                .incomplete_multipart_uploads_possible
                .load(Ordering::Relaxed),
        },
    );
    let total_retries = performance.retry_count;
    if let Some(diagnostic) = verification_failure {
        return Err(TestFailure::new(total_retries, diagnostic).with_performance(performance));
    }
    let violations = if interrupted {
        Vec::new()
    } else {
        threshold_violations(args, &performance)
    };
    if !violations.is_empty() {
        let mut diagnostic = Diagnostic::message(
            "stress acceptance thresholds were not met",
            "evaluate stress workload",
            Some("stress/"),
            violations.join("; "),
        );
        for (index, violation) in violations.iter().enumerate() {
            diagnostic = diagnostic.detail(format!("violation_{}", index + 1), violation);
        }
        return Err(TestFailure::new(total_retries, diagnostic).with_performance(performance));
    }

    let degraded = performance.failed > 0
        || total_retries > 0
        || performance.fallback_count > 0
        || performance.cap_reached
        || performance.interrupted;
    if degraded {
        let diagnostic = Diagnostic::message(
            "stress workload completed with recoverable issues",
            "run stress workload",
            Some("stress/"),
            &performance.stop_reason,
        )
        .detail("failed_operations", performance.failed)
        .detail("retry_count", total_retries)
        .detail("fallback_count", performance.fallback_count)
        .detail("cap_reached", performance.cap_reached)
        .detail("interrupted", performance.interrupted)
        .detail(
            "incomplete_multipart_uploads_possible",
            performance.incomplete_multipart_uploads_possible,
        );
        Ok(TestSuccess::degraded(total_retries, diagnostic).with_performance(performance))
    } else {
        Ok(TestSuccess::passed(total_retries).with_performance(performance))
    }
}

fn interrupted_setup(retry_count: u32, operation: &str) -> TestSuccess {
    TestSuccess::degraded(
        retry_count,
        Diagnostic::message(
            "stress setup interrupted by Ctrl-C",
            operation,
            Some("stress/"),
            "no workload workers were started",
        )
        .detail("interrupted", true),
    )
}

async fn verify_stress_writes(shared: &Shared) -> (usize, u32, Option<Diagnostic>) {
    let paths = lock(&shared.write_verify_paths).clone();
    let mut verified = 0;
    let mut retry_count = 0u32;
    for path in paths {
        if shared.cancellation.is_cancelled() {
            return (verified, retry_count, None);
        }
        let tracker = RetryTracker::new("verify stress multipart write", &path);
        let read_op = read_operator(&shared.op, tracker.clone());
        let read = read_op
            .read_with(&path)
            .chunk(READ_CHUNK_SIZE)
            .concurrent(OP_CONCURRENCY);
        let actual = match tokio::time::timeout(shared.request_timeout, read).await {
            Ok(Ok(actual)) => actual,
            Ok(Err(err)) => {
                retry_count = retry_count.saturating_add(tracker.count());
                return (
                    verified,
                    retry_count,
                    Some(Diagnostic::opendal(
                        "GetObject (verify stress multipart write)",
                        Some(&path),
                        err,
                    )),
                );
            }
            Err(_) if shared.cancellation.is_cancelled() => {
                retry_count = retry_count.saturating_add(tracker.count());
                return (verified, retry_count, None);
            }
            Err(_) => {
                retry_count = retry_count.saturating_add(tracker.count());
                return (
                    verified,
                    retry_count,
                    Some(
                        Diagnostic::message(
                            "stress write verification deadline exceeded",
                            "GetObject (verify stress multipart write)",
                            Some(&path),
                            "the verification read did not finish before --request-timeout",
                        )
                        .class("timeout")
                        .detail("timeout_ms", duration_ms(shared.request_timeout)),
                    ),
                );
            }
        };
        retry_count = retry_count.saturating_add(tracker.count());
        let expected = make_object_payload(&shared.base_payload, &path);
        if let Err(diagnostic) = verify_buffer_equal(
            "stress multipart write",
            "verify stress multipart write body",
            &path,
            &actual,
            &expected,
        ) {
            return (verified, retry_count, Some(*diagnostic));
        }
        verified += 1;
    }
    (verified, retry_count, None)
}

async fn run_worker(shared: Arc<Shared>, worker_id: usize, deadline: Instant) -> WorkerStats {
    let mut stats = WorkerStats::new(worker_id);
    let mut random = (worker_id as u64 + 1).wrapping_mul(0x9e3779b97f4a7c15);
    while shared.running.load(Ordering::Relaxed)
        && !shared.cancellation.is_cancelled()
        && Instant::now() < deadline
    {
        let kind = choose_operation(&shared, &mut random);
        let started = Instant::now();
        let outcome = match tokio::time::timeout(
            shared.request_timeout,
            execute(&shared, kind, worker_id, &mut random),
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(_) => Some(OperationOutcome {
                kind,
                bytes: operation_bytes(&shared, kind),
                retry_count: 0,
                fallback: None,
                result: {
                    if matches!(kind, OperationKind::Write) {
                        shared
                            .incomplete_multipart_uploads_possible
                            .store(true, Ordering::Relaxed);
                    }
                    Err(Diagnostic::message(
                        "stress operation deadline exceeded",
                        kind.as_str(),
                        Some("stress/"),
                        "the operation did not finish before --request-timeout",
                    )
                    .class("timeout")
                    .detail("timeout_ms", duration_ms(shared.request_timeout)))
                },
            }),
        };
        let Some(outcome) = outcome else {
            if matches!(shared.workload, Workload::Write) {
                break;
            }
            continue;
        };
        stats.record(outcome, started.elapsed());
    }
    stats
}

fn operation_bytes(shared: &Shared, kind: OperationKind) -> u64 {
    match kind {
        OperationKind::Write | OperationKind::Read => shared.object_size,
        OperationKind::Range => shared.range_size,
        OperationKind::Delete | OperationKind::List => 0,
    }
}

fn choose_operation(shared: &Shared, random: &mut u64) -> OperationKind {
    match shared.workload {
        Workload::Write => OperationKind::Write,
        Workload::Read => OperationKind::Read,
        Workload::Range => OperationKind::Range,
        Workload::Mixed => match next_random(random) % 100 {
            0..=44 => OperationKind::Read,
            45..=74 => OperationKind::Range,
            75..=84 => OperationKind::Write,
            85..=94 => OperationKind::Delete,
            _ => OperationKind::List,
        },
    }
}

async fn execute(
    shared: &Shared,
    kind: OperationKind,
    worker_id: usize,
    random: &mut u64,
) -> Option<OperationOutcome> {
    match kind {
        OperationKind::Write => write(shared, worker_id).await,
        OperationKind::Read => Some(full_read(shared, random).await),
        OperationKind::Range => Some(range_read(shared, random).await),
        OperationKind::Delete => match pop_created_path(&shared.created_paths) {
            Some(path) => Some(delete(shared, path).await),
            None => Some(full_read(shared, random).await),
        },
        OperationKind::List => Some(list(shared).await),
    }
}

async fn write(shared: &Shared, worker_id: usize) -> Option<OperationOutcome> {
    if !reserve_write(shared) {
        shared.cap_reached.store(true, Ordering::Relaxed);
        return None;
    }
    let id = shared.next_id.fetch_add(1, Ordering::Relaxed);
    let path = format!("stress/writes/{worker_id}/{id}.bin");
    let payload = make_object_payload(&shared.base_payload, &path);
    let tracker = RetryTracker::new("stress multipart write", &path);
    let result = write_operator(&shared.op, tracker.clone())
        .write_with(&path, payload)
        .chunk(WRITE_CHUNK_SIZE)
        .concurrent(OP_CONCURRENCY)
        .await;
    let result = match result {
        Ok(_) => {
            let successful_write = shared
                .successful_write_count
                .fetch_add(1, Ordering::Relaxed)
                + 1;
            let mut verify_paths = lock(&shared.write_verify_paths);
            if verify_paths.len() < shared.write_verify_sample_limit {
                verify_paths.push(path.clone());
            } else {
                let sample_index = reservoir_index(successful_write, 0x7772_6974_652d_7361);
                if sample_index < shared.write_verify_sample_limit as u64 {
                    let replaced =
                        std::mem::replace(&mut verify_paths[sample_index as usize], path.clone());
                    drop(verify_paths);
                    lock(&shared.created_paths).push(replaced);
                } else {
                    drop(verify_paths);
                    lock(&shared.created_paths).push(path.clone());
                }
            }
            Ok(())
        }
        Err(err) => {
            shared
                .incomplete_multipart_uploads_possible
                .store(true, Ordering::Relaxed);
            Err(Diagnostic::opendal(
                "multipart upload (stress)",
                Some(&path),
                err,
            ))
        }
    };
    Some(OperationOutcome {
        kind: OperationKind::Write,
        bytes: shared.object_size,
        retry_count: tracker.count(),
        fallback: None,
        result,
    })
}

async fn full_read(shared: &Shared, random: &mut u64) -> OperationOutcome {
    let path = choose_seed(shared, random);
    let expected = make_object_payload(&shared.base_payload, path);
    let tracker = RetryTracker::new("stress full read", path);
    let result = read_operator(&shared.op, tracker.clone())
        .read_with(path)
        .chunk(READ_CHUNK_SIZE)
        .concurrent(OP_CONCURRENCY)
        .await;
    let result = match result {
        Ok(actual) => verify_buffer_equal(
            "stress full read",
            "verify GetObject body",
            path,
            &actual,
            &expected,
        )
        .map_err(|diagnostic| *diagnostic),
        Err(err) => Err(Diagnostic::opendal(
            "GetObject (stress full read)",
            Some(path),
            err,
        )),
    };
    OperationOutcome {
        kind: OperationKind::Read,
        bytes: shared.object_size,
        retry_count: tracker.count(),
        fallback: None,
        result,
    }
}

async fn range_read(shared: &Shared, random: &mut u64) -> OperationOutcome {
    let path = choose_seed(shared, random);
    let max_start = shared.object_size - shared.range_size;
    let start = if max_start == 0 {
        0
    } else {
        next_random(random) % (max_start + 1)
    };
    let range = start..start + shared.range_size;
    let ranges = vec![range.clone()];
    let mut fallback = None;
    let mut retry_count = 0;
    let result = match fetch_ranges(
        &fast_read_operator(&shared.op, shared.range_size),
        path,
        &ranges,
    )
    .await
    {
        Ok(actual) => Ok(actual),
        Err(fast_err) => {
            let fast_diagnostic = Diagnostic::opendal(
                "GetObject with Range (stress fast path)",
                Some(path),
                fast_err,
            );
            let tracker = RetryTracker::new("stress range fallback", path);
            let actual =
                fetch_ranges(&read_operator(&shared.op, tracker.clone()), path, &ranges).await;
            retry_count = tracker.count();
            fallback = Some(fast_diagnostic.clone());
            actual.map_err(|fallback_err| {
                Diagnostic::opendal(
                    "GetObject with Range (stress fallback)",
                    Some(path),
                    fallback_err,
                )
                .detail("fast_path_error", diagnostic_summary(&fast_diagnostic))
            })
        }
    };
    let result = result.and_then(|actual| {
        verify_range_count(
            "stress range",
            "verify ranged GetObject response count",
            path,
            actual.len(),
            ranges.len(),
        )
        .map_err(|diagnostic| *diagnostic)?;
        Ok(actual)
    });
    let result = match result {
        Ok(actual) => {
            let actual = actual
                .into_iter()
                .next()
                .expect("range count verified")
                .to_vec();
            let expected = make_object_payload(&shared.base_payload, path)
                .slice(range.start as usize..range.end as usize)
                .to_vec();
            verify_equal(
                "stress range",
                "verify ranged GetObject body",
                path,
                &actual,
                &expected,
            )
            .map_err(|diagnostic| *diagnostic)
        }
        Err(diagnostic) => Err(diagnostic),
    };
    OperationOutcome {
        kind: OperationKind::Range,
        bytes: shared.range_size,
        retry_count,
        fallback,
        result,
    }
}

async fn delete(shared: &Shared, path: String) -> OperationOutcome {
    let tracker = RetryTracker::new("stress delete", &path);
    let result = delete_operator(&shared.op, tracker.clone())
        .delete_with(&path)
        .await
        .map_err(|err| Diagnostic::opendal("DeleteObject (stress)", Some(&path), err));
    OperationOutcome {
        kind: OperationKind::Delete,
        bytes: 0,
        retry_count: tracker.count(),
        fallback: None,
        result,
    }
}

async fn list(shared: &Shared) -> OperationOutcome {
    let result = async {
        let mut entries = shared.op.lister_with("stress/").recursive(true).await?;
        while entries.try_next().await?.is_some() {}
        Ok::<_, opendal::Error>(())
    }
    .await
    .map_err(|err| Diagnostic::opendal("ListObjectsV2 (stress)", Some("stress/"), err));
    OperationOutcome {
        kind: OperationKind::List,
        bytes: 0,
        retry_count: 0,
        fallback: None,
        result,
    }
}

fn choose_seed<'a>(shared: &'a Shared, random: &mut u64) -> &'a str {
    let index = next_random(random) as usize % shared.seed_paths.len();
    &shared.seed_paths[index]
}

fn reserve_write(shared: &Shared) -> bool {
    reserve_bytes(
        &shared.cumulative_written,
        shared.object_size,
        shared.max_total_bytes,
    )
}

fn reserve_bytes(written: &AtomicU64, size: u64, maximum: u64) -> bool {
    written
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |written| {
            written.checked_add(size).filter(|next| *next <= maximum)
        })
        .is_ok()
}

fn pop_created_path(paths: &Mutex<Vec<String>>) -> Option<String> {
    lock(paths).pop()
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn next_random(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *state
}

fn mix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
    value ^ (value >> 31)
}

fn reservoir_index(observation_count: u64, salt: u64) -> u64 {
    mix64(observation_count ^ salt) % observation_count
}

fn merge_latency_reservoirs(
    left: &mut Vec<u64>,
    left_observations: u64,
    right: &mut Vec<u64>,
    right_observations: u64,
    salt: u64,
) {
    let available = left.len().saturating_add(right.len());
    if available <= LATENCY_SAMPLE_LIMIT {
        left.append(right);
        return;
    }

    let total_observations = left_observations.saturating_add(right_observations);
    let target = LATENCY_SAMPLE_LIMIT.min(available);
    let proportional_left = if total_observations == 0 {
        0
    } else {
        ((target as u128 * left_observations as u128 + total_observations as u128 / 2)
            / total_observations as u128) as usize
    };
    let minimum_left = target.saturating_sub(right.len());
    let maximum_left = target.min(left.len());
    let target_left = proportional_left.clamp(minimum_left, maximum_left);
    let target_right = target - target_left;

    sample_down(left, target_left, mix64(salt ^ left_observations));
    sample_down(right, target_right, mix64(salt ^ right_observations));
    left.append(right);
}

fn sample_down(values: &mut Vec<u64>, target: usize, mut state: u64) {
    if target >= values.len() {
        return;
    }
    for index in 0..target {
        state = mix64(state ^ index as u64);
        let selected = index + state as usize % (values.len() - index);
        values.swap(index, selected);
    }
    values.truncate(target);
}

struct RunSummary {
    elapsed: Duration,
    cumulative_written_bytes: u64,
    cap_reached: bool,
    interrupted: bool,
    setup_retry_count: u32,
    successful_multipart_writes: u64,
    write_verification_selected: usize,
    write_verification_completed: usize,
    incomplete_multipart_uploads_possible: bool,
}

fn build_report(args: &StressArgs, stats: WorkerStats, summary: RunSummary) -> PerformanceReport {
    let elapsed_seconds = summary.elapsed.as_secs_f64().max(f64::EPSILON);
    let mut attempted = 0;
    let mut succeeded = 0;
    let mut failed = 0;
    let mut bytes = 0;
    let mut retry_count = 0u32;
    let mut fallback_count = 0;
    let mut aggregate_latency_observations = 0;
    let mut aggregate_max_latency_us = 0;
    let mut aggregate_latency = Vec::new();
    let mut operations = Vec::new();

    for (kind, mut stats) in stats.operations {
        attempted += stats.attempted;
        succeeded += stats.succeeded;
        failed += stats.failed;
        bytes += stats.bytes;
        retry_count = retry_count.saturating_add(stats.retry_count);
        fallback_count += stats.fallback_count;
        let mut aggregate_input = stats.latency_us.clone();
        merge_latency_reservoirs(
            &mut aggregate_latency,
            aggregate_latency_observations,
            &mut aggregate_input,
            stats.latency_observations,
            kind as u64 ^ 0x6167_6772_6567_6174,
        );
        aggregate_latency_observations =
            aggregate_latency_observations.saturating_add(stats.latency_observations);
        aggregate_max_latency_us = aggregate_max_latency_us.max(stats.max_latency_us);
        let latency_samples = stats.latency_us.len();
        let latency_ms = latency_report(&mut stats.latency_us, stats.max_latency_us);
        operations.push(OperationReport {
            operation: kind.as_str(),
            attempted: stats.attempted,
            succeeded: stats.succeeded,
            failed: stats.failed,
            bytes: stats.bytes,
            retry_count: stats.retry_count,
            fallback_count: stats.fallback_count,
            ops_per_second: stats.succeeded as f64 / elapsed_seconds,
            mib_per_second: stats.bytes as f64 / MIB / elapsed_seconds,
            latency_observations: stats.latency_observations,
            latency_samples,
            latency_ms,
            error_samples: stats.error_samples,
            fallback_samples: stats.fallback_samples,
        });
    }
    let aggregate_latency_ms = latency_report(&mut aggregate_latency, aggregate_max_latency_us);
    let error_rate = if attempted == 0 {
        0.0
    } else {
        failed as f64 / attempted as f64
    };
    let stop_reason = if summary.interrupted {
        "Ctrl-C received; in-flight operations completed".to_string()
    } else if summary.cap_reached && matches!(args.workload, Workload::Write) {
        "cumulative write safety cap reached before requested duration".to_string()
    } else if summary.cap_reached {
        "requested duration elapsed; cumulative write cap was reached and mixed writes stopped"
            .to_string()
    } else {
        "requested duration elapsed".to_string()
    };

    PerformanceReport {
        workload: args.workload,
        requested_duration_ms: duration_ms(args.duration),
        actual_duration_ms: duration_ms(summary.elapsed),
        concurrency: args.concurrency,
        object_size_bytes: args.object_size_bytes().unwrap_or(0),
        range_size_bytes: args.range_size_bytes().unwrap_or(0),
        max_total_bytes: args.max_total_bytes().unwrap_or(0),
        write_budget_consumed_bytes: summary.cumulative_written_bytes,
        cap_reached: summary.cap_reached,
        interrupted: summary.interrupted,
        stop_reason,
        attempted,
        succeeded,
        failed,
        error_rate,
        setup_retry_count: summary.setup_retry_count,
        retry_count: retry_count.saturating_add(summary.setup_retry_count),
        fallback_count,
        successful_multipart_writes: summary.successful_multipart_writes,
        write_verification_requested: args.write_verify_samples,
        write_verification_selected: summary.write_verification_selected,
        write_verification_completed: summary.write_verification_completed,
        incomplete_multipart_uploads_possible: summary.incomplete_multipart_uploads_possible,
        ops_per_second: succeeded as f64 / elapsed_seconds,
        aggregate_mib_per_second: bytes as f64 / MIB / elapsed_seconds,
        latency_sampling: "weighted_reservoir",
        aggregate_latency_observations,
        aggregate_latency_samples: aggregate_latency.len(),
        aggregate_latency_ms,
        operations,
    }
}

fn threshold_violations(args: &StressArgs, report: &PerformanceReport) -> Vec<String> {
    let mut violations = Vec::new();
    if report.attempted == 0 {
        violations.push("no stress operations completed".to_string());
    }
    if report.error_rate > args.max_error_rate {
        violations.push(format!(
            "error rate {:.4} exceeded maximum {:.4}",
            report.error_rate, args.max_error_rate
        ));
    }
    check_throughput(
        &mut violations,
        report,
        "multipart_write",
        args.min_write_mib_s,
        "write",
    );
    check_throughput(
        &mut violations,
        report,
        "full_read",
        args.min_read_mib_s,
        "read",
    );
    if let Some(max_p99_ms) = args.max_p99_ms
        && report.aggregate_latency_ms.p99 > max_p99_ms
    {
        violations.push(format!(
            "aggregate p99 latency {:.3}ms exceeded maximum {:.3}ms",
            report.aggregate_latency_ms.p99, max_p99_ms
        ));
    }
    violations
}

fn check_throughput(
    violations: &mut Vec<String>,
    report: &PerformanceReport,
    operation: &str,
    threshold: Option<f64>,
    label: &str,
) {
    let Some(threshold) = threshold else {
        return;
    };
    match report
        .operations
        .iter()
        .find(|metrics| metrics.operation == operation)
    {
        Some(metrics) if metrics.mib_per_second < threshold => violations.push(format!(
            "{label} throughput {:.3}MiB/s was below minimum {:.3}MiB/s",
            metrics.mib_per_second, threshold
        )),
        None => violations.push(format!(
            "{label} throughput threshold was set but workload performed no {label} operations"
        )),
        Some(_) => {}
    }
}

fn latency_report(latency_us: &mut [u64], max_latency_us: u64) -> LatencyReport {
    if latency_us.is_empty() {
        return LatencyReport::default();
    }
    latency_us.sort_unstable();
    LatencyReport {
        p50: percentile(latency_us, 0.50) / 1000.0,
        p95: percentile(latency_us, 0.95) / 1000.0,
        p99: percentile(latency_us, 0.99) / 1000.0,
        max: max_latency_us as f64 / 1000.0,
    }
}

fn percentile(values: &[u64], quantile: f64) -> f64 {
    let index = ((values.len() as f64 * quantile).ceil() as usize)
        .saturating_sub(1)
        .min(values.len() - 1);
    values[index] as f64
}

pub(crate) fn print_performance(report: &PerformanceReport) {
    println!("  performance:");
    println!(
        "    workload={} concurrency={} actual={:.2?} stop={}",
        report.workload,
        report.concurrency,
        Duration::from_millis(report.actual_duration_ms),
        report.stop_reason,
    );
    println!(
        "    total: attempted={} succeeded={} failed={} error_rate={:.4} retries={} setup_retries={} fallbacks={} successful_writes={} verified_writes={}/{} selected={} incomplete_multipart_possible={} ops/s={:.2} MiB/s={:.2}",
        report.attempted,
        report.succeeded,
        report.failed,
        report.error_rate,
        report.retry_count,
        report.setup_retry_count,
        report.fallback_count,
        report.successful_multipart_writes,
        report.write_verification_completed,
        report.write_verification_requested,
        report.write_verification_selected,
        report.incomplete_multipart_uploads_possible,
        report.ops_per_second,
        report.aggregate_mib_per_second,
    );
    println!(
        "    aggregate latency ms: p50={:.3} p95={:.3} p99={:.3} max={:.3} samples={}/{}",
        report.aggregate_latency_ms.p50,
        report.aggregate_latency_ms.p95,
        report.aggregate_latency_ms.p99,
        report.aggregate_latency_ms.max,
        report.aggregate_latency_samples,
        report.aggregate_latency_observations,
    );
    for operation in &report.operations {
        println!(
            "    {:<16} attempted={} ok={} err={} retry={} fallback={} ops/s={:.2} MiB/s={:.2} p50/p95/p99/max={:.3}/{:.3}/{:.3}/{:.3}ms samples={}/{}",
            operation.operation,
            operation.attempted,
            operation.succeeded,
            operation.failed,
            operation.retry_count,
            operation.fallback_count,
            operation.ops_per_second,
            operation.mib_per_second,
            operation.latency_ms.p50,
            operation.latency_ms.p95,
            operation.latency_ms.p99,
            operation.latency_ms.max,
            operation.latency_samples,
            operation.latency_observations,
        );
        if let Some(diagnostic) = operation.error_samples.first() {
            println!("    representative error for {}:", operation.operation);
            print_diagnostic(diagnostic);
        }
        if let Some(diagnostic) = operation.fallback_samples.first() {
            println!("    representative fallback for {}:", operation.operation);
            print_diagnostic(diagnostic);
        }
    }
}

fn config_failure(message: String) -> TestFailure {
    TestFailure::new(
        0,
        Diagnostic::message(
            "invalid stress configuration",
            "configure stress workload",
            None,
            message,
        ),
    )
}

fn parse_duration(value: &str) -> Result<Duration, String> {
    humantime::parse_duration(value).map_err(|err| err.to_string())
}

fn duration_ms(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

fn duration_us(duration: Duration) -> u64 {
    duration.as_micros().try_into().unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_uses_nearest_rank() {
        let values = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        assert_eq!(percentile(&values, 0.50), 5.0);
        assert_eq!(percentile(&values, 0.95), 10.0);
        assert_eq!(percentile(&values, 0.99), 10.0);
    }

    #[test]
    fn write_reservation_never_exceeds_cap() {
        let written = AtomicU64::new(0);

        assert!(reserve_bytes(&written, 64, 128));
        assert!(reserve_bytes(&written, 64, 128));
        assert!(!reserve_bytes(&written, 64, 128));
        assert_eq!(written.load(Ordering::Relaxed), 128);
    }

    #[test]
    fn latency_report_is_in_milliseconds() {
        let mut values = vec![1_000, 2_000, 10_000];
        let report = latency_report(&mut values, 25_000);
        assert_eq!(report.p50, 2.0);
        assert_eq!(report.p99, 10.0);
        assert_eq!(report.max, 25.0);
    }

    #[test]
    fn latency_reservoir_is_bounded() {
        let mut stats = MutableStats::default();
        for value in 0..LATENCY_SAMPLE_LIMIT as u64 + 100 {
            stats.record_latency(value);
        }

        assert_eq!(stats.latency_observations, 100_100);
        assert_eq!(stats.latency_us.len(), LATENCY_SAMPLE_LIMIT);
        assert_eq!(stats.max_latency_us, 100_099);
    }

    #[test]
    fn merged_latency_reservoir_is_bounded_and_weighted() {
        let mut left = MutableStats::with_salt(1);
        let mut right = MutableStats::with_salt(2);
        for value in 0..150_000 {
            left.record_latency(value);
        }
        for value in 150_000..450_000 {
            right.record_latency(value);
        }

        left.merge(right);

        assert_eq!(left.latency_observations, 450_000);
        assert_eq!(left.latency_us.len(), LATENCY_SAMPLE_LIMIT);
        assert_eq!(left.max_latency_us, 449_999);
        let values_from_left = left
            .latency_us
            .iter()
            .filter(|value| **value < 150_000)
            .count();
        assert!((32_000..=35_000).contains(&values_from_left));
    }
}
