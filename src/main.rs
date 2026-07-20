use std::collections::BTreeMap;
use std::env;
use std::fmt;
use std::fs;
use std::future::Future;
use std::ops::Range;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use clap::Parser;
use clap::Subcommand;
use clap::ValueEnum;
use clap::ValueHint;
use futures::TryStreamExt;
use opendal::Buffer;
use opendal::Executor;
use opendal::HttpTransporter;
use opendal::OperationContext;
use opendal::Operator;
use opendal::layers::RetryEvent;
use opendal::layers::RetryInterceptor;
use opendal::layers::RetryLayer;
use opendal::layers::TimeoutLayer;
use opendal_http_transport_reqwest::ReqwestTransport;
use reqwest::ClientBuilder;
use serde::Serialize;
use sha2::Digest;
use sha2::Sha256;

mod stress;

const OPENDAL_VERSION: &str = "0.58.0";
const PROFILE_ID: &str = "opendal-analytics-v1";
const PROFILE_VERSION: u32 = 1;
const READ_CHUNK_SIZE: usize = 4 * 1024 * 1024;
const READ_GAP_SIZE: usize = 64 * 1024;
const WRITE_CHUNK_SIZE: usize = 16 * 1024 * 1024;
const OP_CONCURRENCY: usize = 32;
const FAST_READ_THROUGHPUT_MIB_PER_SECOND: u64 = 20;
const FAST_READ_LATENCY_BASELINE: Duration = Duration::from_millis(100);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(15);
const POOL_MAX_IDLE_PER_CPU: usize = 10;
const TCP_KEEPALIVE: Duration = Duration::from_secs(15);
const TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);
const TCP_KEEPALIVE_RETRIES: u32 = 3;
const SLOW_READ_RETRY_MIN_DELAY: Duration = Duration::from_secs(1);
const SLOW_READ_RETRY_MAX_DELAY: Duration = Duration::from_secs(5);
const SLOW_READ_RETRY_MAX_TIMES: usize = 5;
const WRITE_IO_TIMEOUT: Duration = Duration::from_secs(30);
const WRITE_RETRY_MIN_DELAY: Duration = Duration::from_millis(500);
const WRITE_RETRY_MAX_DELAY: Duration = Duration::from_secs(10);
const WRITE_RETRY_MAX_TIMES: usize = 30;
const DELETE_RETRY_MIN_DELAY: Duration = Duration::from_secs(1);
const DELETE_RETRY_MAX_DELAY: Duration = Duration::from_secs(10);
const DELETE_RETRY_MAX_TIMES: usize = 30;
const RETRY_LOG_LIMIT: u32 = 3;

static REDACTIONS: OnceLock<Vec<String>> = OnceLock::new();

type ConfigResult<T> = std::result::Result<T, ConfigError>;
type TestResult = std::result::Result<TestSuccess, TestFailure>;

#[derive(Debug)]
struct ConfigError(String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for ConfigError {}

#[derive(Debug, Clone, Copy, Serialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
enum AddressingStyle {
    Path,
    VirtualHost,
}

impl fmt::Display for AddressingStyle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Path => f.write_str("path"),
            Self::VirtualHost => f.write_str("virtual-host"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
enum AuthenticationMode {
    Anonymous,
    Static,
    DefaultChain,
}

impl fmt::Display for AuthenticationMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Anonymous => f.write_str("anonymous"),
            Self::Static => f.write_str("static"),
            Self::DefaultChain => f.write_str("default-chain"),
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "s3-compat",
    version,
    long_version = concat!(
        env!("CARGO_PKG_VERSION"),
        "\nOpenDAL 0.58.0",
        "\nCompatibility profile opendal-analytics-v1"
    ),
    about = "Test an S3-compatible service against a versioned OpenDAL analytics workload"
)]
struct Args {
    /// S3-compatible endpoint, for example https://s3.example.com.
    #[arg(long, global = true)]
    endpoint: Option<String>,

    /// Bucket that already exists and can be modified by this test.
    #[arg(long, global = true)]
    bucket: Option<String>,

    /// S3 signing region.
    #[arg(long, default_value = "us-east-1", global = true)]
    region: String,

    /// Access key ID. Prefer S3_COMPAT_ACCESS_KEY_ID or AWS_ACCESS_KEY_ID.
    #[arg(long, global = true)]
    access_key_id: Option<String>,

    /// Secret access key. Prefer S3_COMPAT_SECRET_ACCESS_KEY or AWS_SECRET_ACCESS_KEY.
    #[arg(long, global = true)]
    secret_access_key: Option<String>,

    /// Send unsigned requests and ignore credentials from the environment.
    #[arg(long, global = true)]
    anonymous: bool,

    /// S3 request addressing style.
    #[arg(
        long,
        value_enum,
        default_value_t = AddressingStyle::Path,
        global = true
    )]
    addressing_style: AddressingStyle,

    /// Hard deadline for each test case or stress operation.
    #[arg(
        long,
        default_value = "60s",
        value_parser = parse_duration,
        global = true
    )]
    request_timeout: Duration,

    /// Prefix below which the test creates its isolated run directory.
    #[arg(long, default_value = "s3-compat/", global = true)]
    prefix: String,

    /// Preserve test objects for inspection instead of cleaning them up.
    #[arg(long, global = true)]
    keep: bool,

    /// Write a machine-readable report to this JSON file.
    #[arg(long, value_hint = ValueHint::FilePath, global = true)]
    report_json: Option<PathBuf>,

    #[command(subcommand)]
    scenario: Scenario,
}

#[derive(Debug, Subcommand)]
enum Scenario {
    /// Quickly verify credentials and basic S3 operations.
    Smoke,
    /// Run the complete compatibility profile.
    Functional(FunctionalArgs),
    /// Run a guarded concurrent load test after a compatibility preflight.
    Stress(stress::StressArgs),
}

impl Scenario {
    fn name(&self) -> &'static str {
        match self {
            Self::Smoke => "smoke",
            Self::Functional(_) => "functional",
            Self::Stress(_) => "stress",
        }
    }

    fn object_size(&self) -> ConfigResult<usize> {
        let size_mib = match self {
            Self::Smoke => return Ok(4),
            Self::Functional(args) => args.object_size_mib,
            Self::Stress(args) => {
                args.validate().map_err(ConfigError)?;
                args.object_size_mib
            }
        };
        usize::try_from(size_mib)
            .ok()
            .and_then(|size| size.checked_mul(1024 * 1024))
            .ok_or_else(|| ConfigError("object size is too large for this platform".to_string()))
    }

    fn compatibility_level(&self) -> CompatibilityLevel {
        match self {
            Self::Smoke => CompatibilityLevel::Smoke,
            Self::Functional(_) => CompatibilityLevel::Functional,
            Self::Stress(args) => match args.preflight() {
                stress::Preflight::Functional => CompatibilityLevel::Functional,
                stress::Preflight::Smoke => CompatibilityLevel::Smoke,
                stress::Preflight::None => CompatibilityLevel::None,
            },
        }
    }
}

#[derive(Debug, clap::Args)]
struct FunctionalArgs {
    /// Size of the object used for multipart and range tests, in MiB.
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u64).range(17..=1024))]
    object_size_mib: u64,
}

#[derive(Debug)]
struct Config {
    endpoint: String,
    bucket: String,
    region: String,
    access_key_id: Option<String>,
    secret_access_key: Option<String>,
    anonymous: bool,
    addressing_style: AddressingStyle,
    request_timeout: Duration,
    root: String,
    object_size: usize,
    keep: bool,
    report_json: Option<PathBuf>,
    scenario: Scenario,
}

impl Config {
    fn from_args(args: Args) -> ConfigResult<Self> {
        let endpoint = required_arg_or_env(args.endpoint, "S3_COMPAT_ENDPOINT", "--endpoint")?;
        let bucket = required_arg_or_env(args.bucket, "S3_COMPAT_BUCKET", "--bucket")?;
        if args.anonymous && (args.access_key_id.is_some() || args.secret_access_key.is_some()) {
            return Err(ConfigError(
                "--anonymous cannot be combined with --access-key-id or --secret-access-key"
                    .to_string(),
            ));
        }
        let (access_key_id, secret_access_key) = if args.anonymous {
            (None, None)
        } else {
            (
                arg_or_env(
                    args.access_key_id,
                    &["S3_COMPAT_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"],
                ),
                arg_or_env(
                    args.secret_access_key,
                    &["S3_COMPAT_SECRET_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY"],
                ),
            )
        };

        if access_key_id.is_some() != secret_access_key.is_some() {
            return Err(ConfigError(
                "access key ID and secret access key must be provided together".to_string(),
            ));
        }

        let run_id = uuid::Uuid::now_v7();
        let prefix = normalize_prefix(&args.prefix);
        let object_size = args.scenario.object_size()?;
        if args.request_timeout.is_zero() {
            return Err(ConfigError(
                "--request-timeout must be greater than zero".to_string(),
            ));
        }

        Ok(Self {
            endpoint,
            bucket,
            region: args.region,
            access_key_id,
            secret_access_key,
            anonymous: args.anonymous,
            addressing_style: args.addressing_style,
            request_timeout: args.request_timeout,
            root: format!("{prefix}{run_id}/"),
            object_size,
            keep: args.keep,
            report_json: args.report_json,
            scenario: args.scenario,
        })
    }

    fn authentication_mode(&self) -> AuthenticationMode {
        if self.anonymous {
            AuthenticationMode::Anonymous
        } else if self.access_key_id.is_some() {
            AuthenticationMode::Static
        } else {
            AuthenticationMode::DefaultChain
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct Cancellation {
    cancelled: Arc<AtomicBool>,
}

impl Cancellation {
    fn cancel(&self) {
        self.cancelled.store(true, Ordering::Relaxed);
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Clone, Serialize)]
struct Diagnostic {
    summary: String,
    operation: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    object: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    opendal_kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_class: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    s3_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<String>,
    message: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    details: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    raw_error: Option<String>,
}

impl Diagnostic {
    fn message(
        summary: impl Into<String>,
        operation: impl Into<String>,
        object: Option<&str>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            summary: summary.into(),
            operation: operation.into(),
            object: object.map(str::to_string),
            opendal_kind: None,
            error_status: None,
            error_class: None,
            http_status: None,
            s3_code: None,
            request_id: None,
            message: message.into(),
            details: BTreeMap::new(),
            raw_error: None,
        }
    }

    fn opendal(operation: &str, object: Option<&str>, err: opendal::Error) -> Self {
        let message = redact(err.message());
        let raw_error = redact(&format!("{err:?}"));
        let opendal_kind = err.kind().to_string();
        let error_status = error_status(&err).to_string();
        let error_class = if is_timeout_error(&message, &raw_error) {
            Some("timeout".to_string())
        } else {
            None
        };
        let http_status = extract_http_status(&raw_error);
        let s3_code = extract_debug_field(&message, "code");
        let request_id = extract_debug_field(&message, "request_id")
            .filter(|value| !value.is_empty())
            .or_else(|| extract_request_id_header(&raw_error));
        let mut classification = opendal_kind.clone();
        if let Some(code) = &s3_code {
            classification.push_str(" / ");
            classification.push_str(code);
        }
        if error_class.as_deref() == Some("timeout") {
            classification.push_str(" / Timeout");
        }
        if let Some(status) = http_status {
            classification.push_str(&format!(" (HTTP {status})"));
        }

        Self {
            summary: format!("{operation} failed: {classification}"),
            operation: operation.to_string(),
            object: object.map(str::to_string),
            opendal_kind: Some(opendal_kind),
            error_status: Some(error_status),
            error_class,
            http_status,
            s3_code,
            request_id,
            message,
            details: BTreeMap::new(),
            raw_error: Some(raw_error),
        }
    }

    fn detail(mut self, key: impl Into<String>, value: impl ToString) -> Self {
        self.details.insert(key.into(), value.to_string());
        self
    }

    fn class(mut self, class: impl Into<String>) -> Self {
        self.error_class = Some(class.into());
        self
    }
}

struct TestSuccess {
    retry_count: u32,
    degraded: Option<Diagnostic>,
    performance: Option<stress::PerformanceReport>,
}

impl TestSuccess {
    fn passed(retry_count: u32) -> Self {
        Self {
            retry_count,
            degraded: None,
            performance: None,
        }
    }

    fn degraded(retry_count: u32, diagnostic: Diagnostic) -> Self {
        Self {
            retry_count,
            degraded: Some(diagnostic),
            performance: None,
        }
    }

    fn with_performance(mut self, performance: stress::PerformanceReport) -> Self {
        self.performance = Some(performance);
        self
    }
}

struct TestFailure {
    retry_count: u32,
    diagnostic: Diagnostic,
    performance: Option<stress::PerformanceReport>,
}

impl TestFailure {
    fn new(retry_count: u32, diagnostic: Diagnostic) -> Self {
        Self {
            retry_count,
            diagnostic,
            performance: None,
        }
    }

    fn with_performance(mut self, performance: stress::PerformanceReport) -> Self {
        self.performance = Some(performance);
        self
    }
}

#[derive(Clone)]
struct RetryTracker {
    case: String,
    object: String,
    count: Arc<AtomicU32>,
}

impl RetryTracker {
    fn new(case: &str, object: &str) -> Self {
        Self {
            case: case.to_string(),
            object: object.to_string(),
            count: Arc::new(AtomicU32::new(0)),
        }
    }

    fn count(&self) -> u32 {
        self.count.load(Ordering::Relaxed)
    }
}

impl RetryInterceptor for RetryTracker {
    fn intercept(&self, event: RetryEvent<'_>) {
        let count = self.count.fetch_add(1, Ordering::Relaxed) + 1;
        if count <= RETRY_LOG_LIMIT {
            println!(
                "RETRY {:<28} attempt={} op={:?} wait={:.2?} kind={} status={} object={} message={}",
                self.case,
                event.attempt,
                event.op,
                event.retry_after,
                event.err.kind(),
                error_status(event.err),
                self.object,
                one_line(&redact(event.err.message())),
            );
        } else if count == RETRY_LOG_LIMIT + 1 {
            println!(
                "RETRY {:<28} further retry messages suppressed for object={}",
                self.case, self.object
            );
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
enum CaseStatus {
    Pass,
    Degraded,
    Fail,
    Skip,
}

impl CaseStatus {
    fn allows_dependents(self) -> bool {
        matches!(self, Self::Pass | Self::Degraded)
    }
}

impl fmt::Display for CaseStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pass => f.write_str("PASS"),
            Self::Degraded => f.write_str("DEGRADED"),
            Self::Fail => f.write_str("FAIL"),
            Self::Skip => f.write_str("SKIP"),
        }
    }
}

#[derive(Debug, Serialize)]
struct CaseReport {
    name: String,
    status: CaseStatus,
    duration_ms: u64,
    retry_count: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    diagnostic: Option<Diagnostic>,
    #[serde(skip_serializing_if = "Option::is_none")]
    performance: Option<stress::PerformanceReport>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
enum SuiteStatus {
    Compatible,
    Degraded,
    Incompatible,
}

impl fmt::Display for SuiteStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Compatible => f.write_str("COMPATIBLE"),
            Self::Degraded => f.write_str("DEGRADED"),
            Self::Incompatible => f.write_str("INCOMPATIBLE"),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum ArtifactState {
    Cleaned,
    Preserved,
    PossiblyPreserved,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum CompatibilityLevel {
    None,
    Smoke,
    Functional,
}

#[derive(Debug, Serialize)]
struct CompatibilityReport {
    level: CompatibilityLevel,
    verified: bool,
}

#[derive(Debug, Serialize)]
struct ProfileReport {
    id: &'static str,
    version: u32,
    engine: &'static str,
    opendal_version: &'static str,
    read_chunk_size_bytes: usize,
    read_gap_size_bytes: usize,
    write_chunk_size_bytes: usize,
    operation_concurrency: usize,
    fast_read_throughput_mib_per_second: u64,
    fast_read_latency_baseline_ms: u64,
    slow_read_retry_min_delay_ms: u64,
    slow_read_retry_max_delay_ms: u64,
    slow_read_retry_max_times: usize,
    slow_read_retry_jitter: bool,
    write_io_timeout_ms: u64,
    write_retry_min_delay_ms: u64,
    write_retry_max_delay_ms: u64,
    write_retry_max_times: usize,
    write_retry_jitter: bool,
    delete_retry_min_delay_ms: u64,
    delete_retry_max_delay_ms: u64,
    delete_retry_max_times: usize,
    delete_retry_jitter: bool,
    connect_timeout_ms: u64,
    pool_idle_timeout_ms: u64,
    pool_max_idle_per_host: usize,
    tcp_keepalive_ms: u64,
    tcp_keepalive_interval_ms: u64,
    tcp_keepalive_retries: u32,
    http_version: &'static str,
    tls_backend: &'static str,
    proxy_disabled: bool,
}

impl ProfileReport {
    fn current() -> Self {
        Self {
            id: PROFILE_ID,
            version: PROFILE_VERSION,
            engine: "opendal-s3",
            opendal_version: OPENDAL_VERSION,
            read_chunk_size_bytes: READ_CHUNK_SIZE,
            read_gap_size_bytes: READ_GAP_SIZE,
            write_chunk_size_bytes: WRITE_CHUNK_SIZE,
            operation_concurrency: OP_CONCURRENCY,
            fast_read_throughput_mib_per_second: FAST_READ_THROUGHPUT_MIB_PER_SECOND,
            fast_read_latency_baseline_ms: duration_ms(FAST_READ_LATENCY_BASELINE),
            slow_read_retry_min_delay_ms: duration_ms(SLOW_READ_RETRY_MIN_DELAY),
            slow_read_retry_max_delay_ms: duration_ms(SLOW_READ_RETRY_MAX_DELAY),
            slow_read_retry_max_times: SLOW_READ_RETRY_MAX_TIMES,
            slow_read_retry_jitter: true,
            write_io_timeout_ms: duration_ms(WRITE_IO_TIMEOUT),
            write_retry_min_delay_ms: duration_ms(WRITE_RETRY_MIN_DELAY),
            write_retry_max_delay_ms: duration_ms(WRITE_RETRY_MAX_DELAY),
            write_retry_max_times: WRITE_RETRY_MAX_TIMES,
            write_retry_jitter: true,
            delete_retry_min_delay_ms: duration_ms(DELETE_RETRY_MIN_DELAY),
            delete_retry_max_delay_ms: duration_ms(DELETE_RETRY_MAX_DELAY),
            delete_retry_max_times: DELETE_RETRY_MAX_TIMES,
            delete_retry_jitter: true,
            connect_timeout_ms: duration_ms(CONNECT_TIMEOUT),
            pool_idle_timeout_ms: duration_ms(POOL_IDLE_TIMEOUT),
            pool_max_idle_per_host: pool_max_idle_per_host(),
            tcp_keepalive_ms: duration_ms(TCP_KEEPALIVE),
            tcp_keepalive_interval_ms: duration_ms(TCP_KEEPALIVE_INTERVAL),
            tcp_keepalive_retries: TCP_KEEPALIVE_RETRIES,
            http_version: "HTTP/1.1",
            tls_backend: "reqwest-default-tls",
            proxy_disabled: true,
        }
    }
}

#[derive(Debug, Serialize)]
struct ArtifactReport {
    state: ArtifactState,
    root: String,
    reason: String,
}

#[derive(Debug, Default, Serialize)]
struct Summary {
    passed: usize,
    degraded: usize,
    failed: usize,
    skipped: usize,
    retry_count: u32,
}

#[derive(Debug, Serialize)]
struct Report {
    schema_version: u32,
    tool_version: &'static str,
    profile: ProfileReport,
    started_at_unix_ms: u64,
    duration_ms: u64,
    endpoint: String,
    bucket: String,
    region: String,
    scenario: String,
    addressing_style: AddressingStyle,
    authentication_mode: AuthenticationMode,
    request_timeout_ms: u64,
    compatibility: CompatibilityReport,
    root: String,
    object_size_bytes: usize,
    result: SuiteStatus,
    summary: Summary,
    artifacts: ArtifactReport,
    cases: Vec<CaseReport>,
    #[serde(skip)]
    started: Instant,
}

impl Report {
    fn new(config: &Config) -> Self {
        Self {
            schema_version: 5,
            tool_version: env!("CARGO_PKG_VERSION"),
            profile: ProfileReport::current(),
            started_at_unix_ms: unix_time_ms(),
            duration_ms: 0,
            endpoint: redact(&config.endpoint),
            bucket: config.bucket.clone(),
            region: config.region.clone(),
            scenario: config.scenario.name().to_string(),
            addressing_style: config.addressing_style,
            authentication_mode: config.authentication_mode(),
            request_timeout_ms: duration_ms(config.request_timeout),
            compatibility: CompatibilityReport {
                level: config.scenario.compatibility_level(),
                verified: false,
            },
            root: config.root.clone(),
            object_size_bytes: config.object_size,
            result: SuiteStatus::Compatible,
            summary: Summary::default(),
            artifacts: ArtifactReport {
                state: ArtifactState::PossiblyPreserved,
                root: config.root.clone(),
                reason: "test is still running".to_string(),
            },
            cases: Vec::new(),
            started: Instant::now(),
        }
    }

    fn set_compatibility_verified(&mut self, verified: bool) {
        self.compatibility.verified = verified;
    }

    fn incomplete_multipart_uploads_possible(&self) -> bool {
        self.cases.iter().any(|case| {
            case.performance
                .as_ref()
                .is_some_and(stress::PerformanceReport::incomplete_multipart_uploads_possible)
                || (case.status == CaseStatus::Fail
                    && (case.name.to_ascii_lowercase().contains("multipart")
                        || case.diagnostic.as_ref().is_some_and(|diagnostic| {
                            diagnostic
                                .operation
                                .to_ascii_lowercase()
                                .contains("multipart")
                        })))
        })
    }

    async fn case<F>(&mut self, name: &str, test: F) -> CaseStatus
    where
        F: Future<Output = TestResult>,
    {
        let started = Instant::now();
        let result = test.await;
        self.record_case(name, started.elapsed(), result)
    }

    async fn scenario_case<F>(
        &mut self,
        name: &str,
        cancellation: &Cancellation,
        timeout: Duration,
        test: F,
    ) -> CaseStatus
    where
        F: Future<Output = TestResult>,
    {
        if cancellation.is_cancelled() {
            self.skip(name, "not started because Ctrl-C was received");
            return CaseStatus::Skip;
        }

        let started = Instant::now();
        let result = match tokio::time::timeout(timeout, test).await {
            Ok(result) => result,
            Err(_) if cancellation.is_cancelled() => Ok(TestSuccess::degraded(
                0,
                Diagnostic::message(
                    "test case interrupted after Ctrl-C",
                    "wait for in-flight test case",
                    None,
                    "the in-flight case did not finish before the request timeout",
                )
                .class("timeout")
                .detail("timeout_ms", duration_ms(timeout)),
            )),
            Err(_) => Err(TestFailure::new(
                0,
                Diagnostic::message(
                    "test case deadline exceeded",
                    "run test case",
                    None,
                    "the test case did not finish before --request-timeout",
                )
                .class("timeout")
                .detail("timeout_ms", duration_ms(timeout)),
            )),
        };
        self.record_case(name, started.elapsed(), result)
    }

    async fn deadline_case<F>(&mut self, name: &str, timeout: Duration, test: F) -> CaseStatus
    where
        F: Future<Output = TestResult>,
    {
        let started = Instant::now();
        let result = tokio::time::timeout(timeout, test)
            .await
            .unwrap_or_else(|_| {
                Err(TestFailure::new(
                    0,
                    Diagnostic::message(
                        "test case deadline exceeded",
                        "run test case",
                        None,
                        "the test case did not finish before --request-timeout",
                    )
                    .class("timeout")
                    .detail("timeout_ms", duration_ms(timeout)),
                ))
            });
        self.record_case(name, started.elapsed(), result)
    }

    fn record_case(&mut self, name: &str, elapsed: Duration, result: TestResult) -> CaseStatus {
        let duration_ms = duration_ms(elapsed);
        let case = match result {
            Ok(success) => match success.degraded.or_else(|| {
                (success.retry_count > 0).then(|| {
                    Diagnostic::message(
                        "operation succeeded after retrying",
                        name,
                        None,
                        "the operation eventually succeeded, but one or more transient attempts failed",
                    )
                    .detail("retry_count", success.retry_count)
                })
            }) {
                Some(diagnostic) => CaseReport {
                    name: name.to_string(),
                    status: CaseStatus::Degraded,
                    duration_ms,
                    retry_count: success.retry_count,
                    reason: None,
                    diagnostic: Some(diagnostic),
                    performance: success.performance,
                },
                None => CaseReport {
                    name: name.to_string(),
                    status: CaseStatus::Pass,
                    duration_ms,
                    retry_count: success.retry_count,
                    reason: None,
                    diagnostic: None,
                    performance: success.performance,
                },
            },
            Err(failure) => CaseReport {
                name: name.to_string(),
                status: CaseStatus::Fail,
                duration_ms,
                retry_count: failure.retry_count,
                reason: None,
                diagnostic: Some(failure.diagnostic),
                performance: failure.performance,
            },
        };
        let status = case.status;
        print_case(&case);
        self.cases.push(case);
        status
    }

    fn failure(&mut self, name: &str, diagnostic: Diagnostic) {
        let case = CaseReport {
            name: name.to_string(),
            status: CaseStatus::Fail,
            duration_ms: 0,
            retry_count: 0,
            reason: None,
            diagnostic: Some(diagnostic),
            performance: None,
        };
        print_case(&case);
        self.cases.push(case);
    }

    fn skip(&mut self, name: &str, reason: &str) {
        let case = CaseReport {
            name: name.to_string(),
            status: CaseStatus::Skip,
            duration_ms: 0,
            retry_count: 0,
            reason: Some(reason.to_string()),
            diagnostic: None,
            performance: None,
        };
        print_case(&case);
        self.cases.push(case);
    }

    fn finish(&mut self, artifacts: ArtifactReport) {
        self.duration_ms = duration_ms(self.started.elapsed());
        self.artifacts = artifacts;
        self.summary = Summary {
            passed: self
                .cases
                .iter()
                .filter(|case| case.status == CaseStatus::Pass)
                .count(),
            degraded: self
                .cases
                .iter()
                .filter(|case| case.status == CaseStatus::Degraded)
                .count(),
            failed: self
                .cases
                .iter()
                .filter(|case| case.status == CaseStatus::Fail)
                .count(),
            skipped: self
                .cases
                .iter()
                .filter(|case| case.status == CaseStatus::Skip)
                .count(),
            retry_count: self.cases.iter().map(|case| case.retry_count).sum(),
        };
        self.result = if self
            .cases
            .iter()
            .any(|case| case.status == CaseStatus::Fail)
        {
            SuiteStatus::Incompatible
        } else if self
            .cases
            .iter()
            .any(|case| matches!(case.status, CaseStatus::Degraded | CaseStatus::Skip))
        {
            SuiteStatus::Degraded
        } else {
            SuiteStatus::Compatible
        };
    }

    fn print_summary(&self) {
        println!();
        println!("RESULT: {}", self.result);
        println!(
            "  passed: {}, degraded: {}, failed: {}, skipped: {}",
            self.summary.passed, self.summary.degraded, self.summary.failed, self.summary.skipped,
        );
        println!(
            "  retries: {}, duration: {:.2?}",
            self.summary.retry_count,
            Duration::from_millis(self.duration_ms)
        );
        println!(
            "  artifacts: {:?} under {} ({})",
            self.artifacts.state, self.artifacts.root, self.artifacts.reason
        );

        for status in [CaseStatus::Fail, CaseStatus::Degraded, CaseStatus::Skip] {
            let cases = self
                .cases
                .iter()
                .filter(|case| case.status == status)
                .collect::<Vec<_>>();
            if cases.is_empty() {
                continue;
            }
            println!("  {status}:");
            for case in cases {
                let summary = case
                    .diagnostic
                    .as_ref()
                    .map(|diagnostic| diagnostic.summary.as_str())
                    .or(case.reason.as_deref())
                    .unwrap_or("no details");
                println!("    - {}: {summary}", case.name);
            }
        }
    }

    fn write_json(&self, path: &PathBuf) -> ConfigResult<()> {
        let json = serde_json::to_vec_pretty(self)
            .map_err(|err| ConfigError(format!("failed to encode JSON report: {err}")))?;
        fs::write(path, json).map_err(|err| {
            ConfigError(format!(
                "failed to write JSON report to {}: {err}",
                path.display()
            ))
        })?;
        println!("JSON report: {}", path.display());
        Ok(())
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let config = match Config::from_args(args) {
        Ok(config) => config,
        Err(err) => {
            eprintln!("configuration error: {err}");
            return ExitCode::from(2);
        }
    };

    install_redactions(&config);
    print_header(&config);
    let cancellation = Cancellation::default();
    let signal_cancellation = cancellation.clone();
    let signal_task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            signal_cancellation.cancel();
            println!("STOP Ctrl-C received; no new test operations will start");
        }
    });
    let mut report = Report::new(&config);
    let op = match make_operator(&config) {
        Ok(op) => op,
        Err(diagnostic) => {
            signal_task.abort();
            report.failure("operator initialization", *diagnostic);
            report.finish(ArtifactReport {
                state: ArtifactState::PossiblyPreserved,
                root: config.root.clone(),
                reason: "operator initialization failed; no cleanup was possible".to_string(),
            });
            return finish(report, &config);
        }
    };

    let compatibility_verified = match &config.scenario {
        Scenario::Smoke => run_smoke(&mut report, &op, &cancellation, config.request_timeout).await,
        Scenario::Functional(_) => {
            run_functional(
                &mut report,
                &op,
                config.object_size,
                &cancellation,
                config.request_timeout,
            )
            .await
        }
        Scenario::Stress(args) => {
            run_stress(
                &mut report,
                &op,
                args,
                &cancellation,
                config.request_timeout,
            )
            .await
        }
    };
    report.set_compatibility_verified(compatibility_verified);

    if cancellation.is_cancelled() {
        report.skip(
            "scenario completion",
            "Ctrl-C interrupted the requested scenario",
        );
    }

    let artifacts = if config.keep {
        report.skip("cleanup", "disabled by --keep");
        ArtifactReport {
            state: ArtifactState::Preserved,
            root: config.root.clone(),
            reason: "--keep was specified".to_string(),
        }
    } else {
        let cleanup_status = report
            .deadline_case("cleanup", config.request_timeout, cleanup(&op))
            .await;
        if cleanup_status.allows_dependents() {
            if cancellation.is_cancelled() || report.incomplete_multipart_uploads_possible() {
                ArtifactReport {
                    state: ArtifactState::PossiblyPreserved,
                    root: config.root.clone(),
                    reason:
                        "object cleanup passed; inspect incomplete multipart uploads after interruption or write failure"
                            .to_string(),
                }
            } else {
                ArtifactReport {
                    state: ArtifactState::Cleaned,
                    root: config.root.clone(),
                    reason: "cleanup passed".to_string(),
                }
            }
        } else {
            ArtifactReport {
                state: ArtifactState::PossiblyPreserved,
                root: config.root.clone(),
                reason: "cleanup failed; inspect or remove this prefix manually".to_string(),
            }
        }
    };

    signal_task.abort();
    report.finish(artifacts);
    finish(report, &config)
}

async fn run_small_object_cases(
    report: &mut Report,
    op: &Operator,
    include_range: bool,
    cancellation: &Cancellation,
    timeout: Duration,
) -> bool {
    let path = "check/read-write-delete";
    let write_status = report
        .scenario_case(
            "small object write",
            cancellation,
            timeout,
            small_write(op, path),
        )
        .await;
    if !write_status.allows_dependents() {
        report.skip("small object read", "small object write did not pass");
        if include_range {
            report.skip("small range read", "small object write did not pass");
        }
        report.skip("small object delete", "small object write did not pass");
        return false;
    }

    let read_status = report
        .scenario_case(
            "small object read",
            cancellation,
            timeout,
            small_read(op, path),
        )
        .await;
    let range_status = if include_range {
        report
            .scenario_case(
                "small range read",
                cancellation,
                timeout,
                small_range_read(op, path),
            )
            .await
    } else {
        CaseStatus::Pass
    };
    let delete_status = report
        .scenario_case(
            "small object delete",
            cancellation,
            timeout,
            small_delete(op, path),
        )
        .await;

    read_status.allows_dependents()
        && range_status.allows_dependents()
        && delete_status.allows_dependents()
}

async fn run_smoke(
    report: &mut Report,
    op: &Operator,
    cancellation: &Cancellation,
    timeout: Duration,
) -> bool {
    let small_ok = run_small_object_cases(report, op, true, cancellation, timeout).await;
    let list_status = report
        .scenario_case("recursive list", cancellation, timeout, recursive_list(op))
        .await;
    small_ok && list_status.allows_dependents()
}

async fn run_functional(
    report: &mut Report,
    op: &Operator,
    object_size: usize,
    cancellation: &Cancellation,
    timeout: Duration,
) -> bool {
    let mut compatible = run_small_object_cases(report, op, false, cancellation, timeout).await;

    let data_path = "data/multipart.bin";
    let data = make_data(object_size);
    let write_status = report
        .scenario_case(
            "chunked multipart write",
            cancellation,
            timeout,
            chunked_write(op, data_path, &data),
        )
        .await;
    if write_status.allows_dependents() {
        let read_status = report
            .scenario_case(
                "chunked full read",
                cancellation,
                timeout,
                chunked_full_read(op, data_path, &data),
            )
            .await;
        let range_status = report
            .scenario_case(
                "multi-range read",
                cancellation,
                timeout,
                multi_range_read(op, data_path, &data),
            )
            .await;
        compatible &= read_status.allows_dependents() && range_status.allows_dependents();
    } else {
        report.skip("chunked full read", "chunked multipart write did not pass");
        report.skip("multi-range read", "chunked multipart write did not pass");
        compatible = false;
    }

    let list_status = report
        .scenario_case("recursive list", cancellation, timeout, recursive_list(op))
        .await;
    if list_status.allows_dependents() {
        let delete_status = report
            .scenario_case("batch delete", cancellation, timeout, batch_delete(op))
            .await;
        compatible &= delete_status.allows_dependents();
    } else {
        report.skip("batch delete", "recursive list did not pass");
        compatible = false;
    }
    compatible
}

async fn run_stress(
    report: &mut Report,
    op: &Operator,
    args: &stress::StressArgs,
    cancellation: &Cancellation,
    timeout: Duration,
) -> bool {
    let (preflight_ok, compatibility_verified) = match args.preflight() {
        stress::Preflight::Functional => {
            println!("Functional preflight:");
            let passed = run_functional(report, op, 20 * 1024 * 1024, cancellation, timeout).await;
            (passed, passed)
        }
        stress::Preflight::Smoke => {
            println!("Smoke preflight:");
            let passed = run_smoke(report, op, cancellation, timeout).await;
            (passed, passed)
        }
        stress::Preflight::None => {
            println!("Preflight disabled by --preflight none");
            report.skip(
                "compatibility preflight",
                "disabled by --preflight none; stress results do not prove S3 compatibility",
            );
            (true, false)
        }
    };
    if preflight_ok && !cancellation.is_cancelled() {
        println!();
        println!("Stress workload:");
        report
            .case(
                "stress workload",
                stress::run(op, args, cancellation, timeout),
            )
            .await;
    } else {
        let reason = if cancellation.is_cancelled() {
            "Ctrl-C was received before the workload started"
        } else {
            "compatibility preflight did not pass"
        };
        report.skip("stress workload", reason);
    }
    compatibility_verified
}

fn finish(report: Report, config: &Config) -> ExitCode {
    report.print_summary();
    if let Some(path) = &config.report_json
        && let Err(err) = report.write_json(path)
    {
        eprintln!("report error: {err}");
        return ExitCode::from(2);
    }

    match report.result {
        SuiteStatus::Compatible => ExitCode::SUCCESS,
        SuiteStatus::Incompatible => ExitCode::FAILURE,
        SuiteStatus::Degraded => ExitCode::from(3),
    }
}

fn print_header(config: &Config) {
    println!("S3 compatibility suite v{}", env!("CARGO_PKG_VERSION"));
    println!("profile:  {PROFILE_ID}");
    println!("OpenDAL:  {OPENDAL_VERSION}");
    println!("endpoint: {}", redact(&config.endpoint));
    println!("bucket:   {}", config.bucket);
    println!("region:   {}", config.region);
    println!("root:     {}", config.root);
    println!("style:    {}", config.addressing_style);
    println!("auth:     {}", config.authentication_mode());
    println!(
        "timeout:  {}",
        humantime::format_duration(config.request_timeout)
    );
    println!("scenario: {}", config.scenario.name());
    println!();
}

fn make_operator(config: &Config) -> std::result::Result<Operator, Box<Diagnostic>> {
    let mut builder = opendal::services::S3::default()
        .bucket(&config.bucket)
        .region(&config.region)
        .root(&config.root)
        .endpoint(&config.endpoint);
    if config.anonymous {
        builder = builder.skip_signature();
    } else {
        if let Some(access_key_id) = &config.access_key_id {
            builder = builder.access_key_id(access_key_id);
        }
        if let Some(secret_access_key) = &config.secret_access_key {
            builder = builder.secret_access_key(secret_access_key);
        }
    }
    if matches!(config.addressing_style, AddressingStyle::VirtualHost) {
        builder = builder.enable_virtual_host_style();
    }

    let op = Operator::new(builder)
        .map_err(|err| Box::new(Diagnostic::opendal("initialize S3 backend", None, err)))?;
    let client = ClientBuilder::new()
        .no_proxy()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(config.request_timeout)
        .pool_idle_timeout(Some(POOL_IDLE_TIMEOUT))
        .pool_max_idle_per_host(pool_max_idle_per_host())
        .tcp_keepalive(Some(TCP_KEEPALIVE))
        .tcp_keepalive_interval(Some(TCP_KEEPALIVE_INTERVAL))
        .tcp_keepalive_retries(Some(TCP_KEEPALIVE_RETRIES))
        .http1_only()
        .build()
        .map_err(|err| {
            Box::new(Diagnostic::message(
                "HTTP client initialization failed",
                "initialize HTTP client",
                None,
                err.to_string(),
            ))
        })?;
    let context = OperationContext::from_parts(
        HttpTransporter::new(ReqwestTransport::new(client)),
        Executor::new(),
    );

    Ok(op.with_context(context).layer(
        TimeoutLayer::new()
            .with_timeout(config.request_timeout)
            .with_io_timeout(config.request_timeout),
    ))
}

fn pool_max_idle_per_host() -> usize {
    std::thread::available_parallelism()
        .map(|cpus| cpus.get())
        .unwrap_or(1)
        * POOL_MAX_IDLE_PER_CPU
}

async fn small_write(op: &Operator, path: &str) -> TestResult {
    const DATA: &[u8] = &[6, 5, 4, 3];
    op.write_with(path, DATA)
        .await
        .map(|_| TestSuccess::passed(0))
        .map_err(|err| TestFailure::new(0, Diagnostic::opendal("PutObject", Some(path), err)))
}

async fn small_read(op: &Operator, path: &str) -> TestResult {
    const DATA: &[u8] = &[6, 5, 4, 3];
    let actual = op
        .read_with(path)
        .await
        .map_err(|err| TestFailure::new(0, Diagnostic::opendal("GetObject", Some(path), err)))?;
    verify_equal(
        "small object",
        "verify GetObject body",
        path,
        &actual.to_vec(),
        DATA,
    )
    .map_err(|diagnostic| TestFailure::new(0, *diagnostic))?;
    Ok(TestSuccess::passed(0))
}

async fn small_range_read(op: &Operator, path: &str) -> TestResult {
    const EXPECTED: &[u8] = &[5, 4];
    let actual = op.read_with(path).range(1..3).await.map_err(|err| {
        TestFailure::new(
            0,
            Diagnostic::opendal("GetObject with Range", Some(path), err).detail("range", "1..3"),
        )
    })?;
    verify_equal(
        "small range",
        "verify ranged GetObject body",
        path,
        &actual.to_vec(),
        EXPECTED,
    )
    .map_err(|diagnostic| TestFailure::new(0, *diagnostic))?;
    Ok(TestSuccess::passed(0))
}

async fn small_delete(op: &Operator, path: &str) -> TestResult {
    op.delete_with(path)
        .await
        .map_err(|err| TestFailure::new(0, Diagnostic::opendal("DeleteObject", Some(path), err)))?;

    let exists = op.exists(path).await.map_err(|err| {
        TestFailure::new(
            0,
            Diagnostic::opendal("HeadObject (verify DeleteObject)", Some(path), err),
        )
    })?;
    if exists {
        return Err(TestFailure::new(
            0,
            Diagnostic::message(
                "object remains after DeleteObject",
                "verify DeleteObject result",
                Some(path),
                "HeadObject still found the object after deletion",
            ),
        ));
    }

    Ok(TestSuccess::passed(0))
}

async fn chunked_write(op: &Operator, path: &str, data: &[u8]) -> TestResult {
    let tracker = RetryTracker::new("chunked multipart write", path);
    write_operator(op, tracker.clone())
        .write_with(path, Buffer::from(data.to_vec()))
        .chunk(WRITE_CHUNK_SIZE)
        .concurrent(OP_CONCURRENCY)
        .await
        .map(|_| TestSuccess::passed(tracker.count()))
        .map_err(|err| {
            TestFailure::new(
                tracker.count(),
                Diagnostic::opendal(
                    "multipart upload (CreateMultipartUpload/UploadPart/CompleteMultipartUpload)",
                    Some(path),
                    err,
                )
                .detail("chunk_size_bytes", WRITE_CHUNK_SIZE)
                .detail("concurrency", OP_CONCURRENCY)
                .detail("object_size_bytes", data.len()),
            )
        })
}

async fn chunked_full_read(op: &Operator, path: &str, expected: &[u8]) -> TestResult {
    let tracker = RetryTracker::new("chunked full read", path);
    let actual = read_operator(op, tracker.clone())
        .read_with(path)
        .chunk(READ_CHUNK_SIZE)
        .concurrent(OP_CONCURRENCY)
        .await
        .map_err(|err| {
            TestFailure::new(
                tracker.count(),
                Diagnostic::opendal("GetObject (chunked full read)", Some(path), err)
                    .detail("chunk_size_bytes", READ_CHUNK_SIZE)
                    .detail("concurrency", OP_CONCURRENCY),
            )
        })?
        .to_vec();
    verify_equal(
        "full object",
        "verify GetObject body",
        path,
        &actual,
        expected,
    )
    .map_err(|diagnostic| TestFailure::new(tracker.count(), *diagnostic))?;
    Ok(TestSuccess::passed(tracker.count()))
}

async fn multi_range_read(op: &Operator, path: &str, data: &[u8]) -> TestResult {
    let ranges = test_ranges(data.len());
    let fetch_size = ranges.iter().map(|range| range.end - range.start).sum();
    let (actual, degraded, retry_count) =
        match fetch_ranges(&fast_read_operator(op, fetch_size), path, &ranges).await {
            Ok(actual) => (actual, None, 0),
            Err(fast_err) => {
                let mut fast_diagnostic =
                    Diagnostic::opendal("GetObject with Range (fast path)", Some(path), fast_err);
                let tracker = RetryTracker::new("multi-range fallback", path);
                let actual = fetch_ranges(&read_operator(op, tracker.clone()), path, &ranges)
                    .await
                    .map_err(|fallback_err| {
                        let diagnostic = Diagnostic::opendal(
                            "GetObject with Range (slow fallback)",
                            Some(path),
                            fallback_err,
                        )
                        .detail("fast_path_error", diagnostic_summary(&fast_diagnostic));
                        TestFailure::new(tracker.count(), diagnostic)
                    })?;
                fast_diagnostic.summary =
                    "fast range read failed; profile slow-read fallback passed".to_string();
                fast_diagnostic.details.insert(
                    "fallback_retry_count".to_string(),
                    tracker.count().to_string(),
                );
                (actual, Some(fast_diagnostic), tracker.count())
            }
        };

    verify_range_count(
        "multi-range read",
        "verify ranged GetObject response count",
        path,
        actual.len(),
        ranges.len(),
    )
    .map_err(|diagnostic| TestFailure::new(retry_count, *diagnostic))?;

    for (index, (range, actual)) in ranges.iter().zip(actual).enumerate() {
        verify_equal(
            &format!("range {index} ({range:?})"),
            "verify ranged GetObject body",
            path,
            &actual.to_vec(),
            &data[range.start as usize..range.end as usize],
        )
        .map_err(|diagnostic| TestFailure::new(retry_count, *diagnostic))?;
    }

    Ok(match degraded {
        Some(diagnostic) => TestSuccess::degraded(retry_count, diagnostic),
        None => TestSuccess::passed(retry_count),
    })
}

async fn fetch_ranges(
    op: &Operator,
    path: &str,
    ranges: &[Range<u64>],
) -> std::result::Result<Vec<Buffer>, opendal::Error> {
    op.reader_with(path)
        .gap(READ_GAP_SIZE)
        .chunk(READ_CHUNK_SIZE)
        .concurrent(OP_CONCURRENCY)
        .await?
        .fetch(ranges.to_vec())
        .await
}

async fn recursive_list(op: &Operator) -> TestResult {
    let objects = [
        ("list/one", b"one".as_slice()),
        ("list/nested/two", b"two-two".as_slice()),
        ("list/nested/deep/three", b"three".as_slice()),
    ];
    for (path, data) in objects {
        op.write_with(path, data).await.map_err(|err| {
            TestFailure::new(
                0,
                Diagnostic::opendal("PutObject (list setup)", Some(path), err),
            )
        })?;
    }

    let mut entries = op
        .lister_with("list/")
        .recursive(true)
        .await
        .map_err(|err| {
            TestFailure::new(
                0,
                Diagnostic::opendal("ListObjectsV2 (recursive)", Some("list/"), err),
            )
        })?;
    let mut found = Vec::new();
    while let Some(entry) = entries.try_next().await.map_err(|err| {
        TestFailure::new(
            0,
            Diagnostic::opendal("ListObjectsV2 (page fetch)", Some("list/"), err),
        )
    })? {
        if !entry.metadata().is_dir() {
            found.push((entry.path().to_string(), entry.metadata().content_length()));
        }
    }
    found.sort();

    let expected = vec![
        ("list/nested/deep/three".to_string(), 5),
        ("list/nested/two".to_string(), 7),
        ("list/one".to_string(), 3),
    ];
    if found != expected {
        let diagnostic = Diagnostic::message(
            "recursive list result mismatch",
            "verify ListObjectsV2 result",
            Some("list/"),
            "returned objects or content lengths differ from expected values",
        )
        .detail("actual", format!("{found:?}"))
        .detail("expected", format!("{expected:?}"));
        return Err(TestFailure::new(0, diagnostic));
    }
    Ok(TestSuccess::passed(0))
}

async fn batch_delete(op: &Operator) -> TestResult {
    let paths = ["list/one", "list/nested/two", "list/nested/deep/three"];
    let tracker = RetryTracker::new("batch delete", "list/**");
    delete_operator(op, tracker.clone())
        .delete_iter(paths)
        .await
        .map_err(|err| {
            TestFailure::new(
                tracker.count(),
                Diagnostic::opendal("DeleteObjects", Some("list/**"), err)
                    .detail("object_count", paths.len()),
            )
        })?;

    let mut entries = op
        .lister_with("list/")
        .recursive(true)
        .await
        .map_err(|err| {
            TestFailure::new(
                tracker.count(),
                Diagnostic::opendal("ListObjectsV2 (verify DeleteObjects)", Some("list/"), err),
            )
        })?;
    while let Some(entry) = entries.try_next().await.map_err(|err| {
        TestFailure::new(
            tracker.count(),
            Diagnostic::opendal(
                "ListObjectsV2 page fetch (verify DeleteObjects)",
                Some("list/"),
                err,
            ),
        )
    })? {
        if !entry.metadata().is_dir() {
            return Err(TestFailure::new(
                tracker.count(),
                Diagnostic::message(
                    "object remains after DeleteObjects",
                    "verify DeleteObjects result",
                    Some(entry.path()),
                    "recursive listing returned an object that should have been deleted",
                ),
            ));
        }
    }
    Ok(TestSuccess::passed(tracker.count()))
}

async fn cleanup(op: &Operator) -> TestResult {
    let mut entries = op.lister_with("/").recursive(true).await.map_err(|err| {
        TestFailure::new(
            0,
            Diagnostic::opendal("ListObjectsV2 (cleanup)", Some("/"), err),
        )
    })?;
    let mut paths = Vec::new();
    while let Some(entry) = entries.try_next().await.map_err(|err| {
        TestFailure::new(
            0,
            Diagnostic::opendal("ListObjectsV2 page fetch (cleanup)", Some("/"), err),
        )
    })? {
        if !entry.metadata().is_dir() {
            paths.push(entry.path().to_string());
        }
    }

    let tracker = RetryTracker::new("cleanup", "/**");
    let object_count = paths.len();
    delete_operator(op, tracker.clone())
        .delete_iter(paths)
        .await
        .map_err(|err| {
            TestFailure::new(
                tracker.count(),
                Diagnostic::opendal("DeleteObjects (cleanup)", Some("/**"), err)
                    .detail("object_count", object_count),
            )
        })?;

    let mut entries = op.lister_with("/").recursive(true).await.map_err(|err| {
        TestFailure::new(
            tracker.count(),
            Diagnostic::opendal("ListObjectsV2 (verify cleanup)", Some("/"), err),
        )
    })?;
    let mut remaining_count = 0usize;
    let mut remaining_samples = Vec::new();
    while let Some(entry) = entries.try_next().await.map_err(|err| {
        TestFailure::new(
            tracker.count(),
            Diagnostic::opendal("ListObjectsV2 page fetch (verify cleanup)", Some("/"), err),
        )
    })? {
        if !entry.metadata().is_dir() {
            remaining_count += 1;
            if remaining_samples.len() < 10 {
                remaining_samples.push(entry.path().to_string());
            }
        }
    }
    if remaining_count > 0 {
        return Err(TestFailure::new(
            tracker.count(),
            Diagnostic::message(
                "objects remain after cleanup",
                "verify cleanup result",
                Some("/"),
                "recursive listing found objects after DeleteObjects returned success",
            )
            .detail("deleted_object_count", object_count)
            .detail("remaining_object_count", remaining_count)
            .detail("remaining_object_samples", format!("{remaining_samples:?}")),
        ));
    }
    Ok(TestSuccess::passed(tracker.count()))
}

fn read_operator(op: &Operator, tracker: RetryTracker) -> Operator {
    op.clone().layer(
        RetryLayer::new()
            .with_jitter()
            .with_min_delay(SLOW_READ_RETRY_MIN_DELAY)
            .with_max_delay(SLOW_READ_RETRY_MAX_DELAY)
            .with_max_times(SLOW_READ_RETRY_MAX_TIMES)
            .with_notify(tracker),
    )
}

fn fast_read_operator(op: &Operator, fetch_size: u64) -> Operator {
    let throughput_baseline = (FAST_READ_THROUGHPUT_MIB_PER_SECOND * 1024 * 1024) as f64;
    let timeout = Duration::from_secs_f64(fetch_size as f64 / throughput_baseline)
        + FAST_READ_LATENCY_BASELINE;
    op.clone().layer(
        TimeoutLayer::new()
            .with_io_timeout(timeout)
            .with_timeout(timeout),
    )
}

fn write_operator(op: &Operator, tracker: RetryTracker) -> Operator {
    op.clone()
        .layer(TimeoutLayer::new().with_io_timeout(WRITE_IO_TIMEOUT))
        .layer(
            RetryLayer::new()
                .with_jitter()
                .with_min_delay(WRITE_RETRY_MIN_DELAY)
                .with_max_delay(WRITE_RETRY_MAX_DELAY)
                .with_max_times(WRITE_RETRY_MAX_TIMES)
                .with_notify(tracker),
        )
}

fn delete_operator(op: &Operator, tracker: RetryTracker) -> Operator {
    op.clone().layer(
        RetryLayer::new()
            .with_jitter()
            .with_min_delay(DELETE_RETRY_MIN_DELAY)
            .with_max_delay(DELETE_RETRY_MAX_DELAY)
            .with_max_times(DELETE_RETRY_MAX_TIMES)
            .with_notify(tracker),
    )
}

fn make_data(len: usize) -> Vec<u8> {
    let mut data = Vec::with_capacity(len);
    let mut state = 0x243f_6a88_85a3_08d3u64;
    while data.len() < len {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = state;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        value ^= value >> 31;

        let bytes = value.to_le_bytes();
        let remaining = len - data.len();
        data.extend_from_slice(&bytes[..remaining.min(bytes.len())]);
    }
    data
}

pub(crate) fn make_object_payload(base: &Buffer, identity: &str) -> Buffer {
    if base.is_empty() {
        return Buffer::new();
    }

    let tag = Sha256::digest(identity.as_bytes());
    let prefix_length = tag.len().min(base.len());
    Buffer::from(tag[..prefix_length].to_vec())
        .chain(base.slice(prefix_length..))
        .collect()
}

fn test_ranges(len: usize) -> Vec<Range<u64>> {
    let len = len as u64;
    vec![
        0..37,
        READ_CHUNK_SIZE as u64 - 19..READ_CHUNK_SIZE as u64 + 43,
        READ_CHUNK_SIZE as u64 + 32 * 1024..READ_CHUNK_SIZE as u64 + 32 * 1024 + 101,
        len - 257..len,
    ]
}

fn verify_equal(
    label: &str,
    operation: &str,
    object: &str,
    actual: &[u8],
    expected: &[u8],
) -> std::result::Result<(), Box<Diagnostic>> {
    if actual == expected {
        return Ok(());
    }

    let first_difference = actual
        .iter()
        .zip(expected)
        .position(|(actual, expected)| actual != expected)
        .unwrap_or(actual.len().min(expected.len()));
    let mut diagnostic = Diagnostic::message(
        format!("{label} data mismatch"),
        operation,
        Some(object),
        "object content differs from the deterministic test payload",
    )
    .detail("actual_length", actual.len())
    .detail("expected_length", expected.len())
    .detail("actual_sha256", sha256_hex(actual))
    .detail("expected_sha256", sha256_hex(expected))
    .detail("first_difference_offset", first_difference);
    if let Some(byte) = actual.get(first_difference) {
        diagnostic = diagnostic.detail("actual_byte", byte);
    }
    if let Some(byte) = expected.get(first_difference) {
        diagnostic = diagnostic.detail("expected_byte", byte);
    }
    Err(Box::new(diagnostic))
}

pub(crate) fn verify_range_count(
    label: &str,
    operation: &str,
    object: &str,
    actual: usize,
    expected: usize,
) -> std::result::Result<(), Box<Diagnostic>> {
    if actual == expected {
        return Ok(());
    }

    Err(Box::new(
        Diagnostic::message(
            format!("{label} response count mismatch"),
            operation,
            Some(object),
            "the number of returned range bodies differs from the number requested",
        )
        .detail("actual_range_count", actual)
        .detail("expected_range_count", expected),
    ))
}

pub(crate) fn verify_buffer_equal(
    label: &str,
    operation: &str,
    object: &str,
    actual: &Buffer,
    expected: &Buffer,
) -> std::result::Result<(), Box<Diagnostic>> {
    let mut first_difference = None;
    if actual.len() == expected.len() {
        let mut actual_chunks = actual.clone();
        let mut expected_chunks = expected.clone();
        let mut actual_chunk = actual_chunks.next();
        let mut expected_chunk = expected_chunks.next();
        let mut actual_offset = 0;
        let mut expected_offset = 0;
        let mut absolute_offset = 0;

        while let (Some(actual), Some(expected)) = (&actual_chunk, &expected_chunk) {
            let length = (actual.len() - actual_offset).min(expected.len() - expected_offset);
            let actual_slice = &actual[actual_offset..actual_offset + length];
            let expected_slice = &expected[expected_offset..expected_offset + length];
            if let Some(offset) = actual_slice
                .iter()
                .zip(expected_slice)
                .position(|(actual, expected)| actual != expected)
            {
                first_difference = Some(absolute_offset + offset);
                break;
            }

            absolute_offset += length;
            actual_offset += length;
            expected_offset += length;
            if actual_offset == actual.len() {
                actual_chunk = actual_chunks.next();
                actual_offset = 0;
            }
            if expected_offset == expected.len() {
                expected_chunk = expected_chunks.next();
                expected_offset = 0;
            }
        }
        if first_difference.is_none() && absolute_offset == actual.len() {
            return Ok(());
        }
    }

    let first_difference = first_difference.unwrap_or(actual.len().min(expected.len()));
    Err(Box::new(
        Diagnostic::message(
            format!("{label} data mismatch"),
            operation,
            Some(object),
            "object content differs from the deterministic test payload",
        )
        .detail("actual_length", actual.len())
        .detail("expected_length", expected.len())
        .detail("actual_sha256", sha256_buffer_hex(actual))
        .detail("expected_sha256", sha256_buffer_hex(expected))
        .detail("first_difference_offset", first_difference),
    ))
}

fn sha256_hex(data: &[u8]) -> String {
    encode_hex(&Sha256::digest(data))
}

fn sha256_buffer_hex(data: &Buffer) -> String {
    let mut digest = Sha256::new();
    for chunk in data.clone() {
        digest.update(chunk);
    }
    encode_hex(&digest.finalize())
}

fn encode_hex(digest: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(digest.len() * 2);
    for byte in digest.iter().copied() {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}

fn print_case(case: &CaseReport) {
    let retry_suffix = if case.retry_count == 0 {
        String::new()
    } else {
        format!(", retries={}", case.retry_count)
    };
    println!(
        "{:<8} {:<28} {:>8.2?}{}",
        case.status,
        case.name,
        Duration::from_millis(case.duration_ms),
        retry_suffix
    );
    if let Some(reason) = &case.reason {
        println!("  reason: {reason}");
    }
    if let Some(diagnostic) = &case.diagnostic {
        print_diagnostic(diagnostic);
    }
    if let Some(performance) = &case.performance {
        stress::print_performance(performance);
    }
}

fn print_diagnostic(diagnostic: &Diagnostic) {
    println!("  summary: {}", diagnostic.summary);
    println!("  operation: {}", diagnostic.operation);
    if let Some(object) = &diagnostic.object {
        println!("  object: {object} (relative to test root)");
    }
    if let Some(kind) = &diagnostic.opendal_kind {
        println!("  opendal_kind: {kind}");
    }
    if let Some(status) = &diagnostic.error_status {
        println!("  error_status: {status}");
    }
    if let Some(class) = &diagnostic.error_class {
        println!("  error_class: {class}");
    }
    if let Some(status) = diagnostic.http_status {
        println!("  http_status: {status}");
    }
    if let Some(code) = &diagnostic.s3_code {
        println!("  s3_code: {code}");
    }
    if let Some(request_id) = &diagnostic.request_id {
        println!("  request_id: {request_id}");
    }
    println!("  message: {}", one_line(&diagnostic.message));
    for (key, value) in &diagnostic.details {
        println!("  {key}: {}", one_line(value));
    }
    if let Some(raw_error) = &diagnostic.raw_error {
        println!("  raw_error:");
        for line in raw_error.lines() {
            println!("    {line}");
        }
    }
}

fn diagnostic_summary(diagnostic: &Diagnostic) -> String {
    format!(
        "{}; operation={}; kind={}; status={}; class={}; message={}",
        diagnostic.summary,
        diagnostic.operation,
        diagnostic.opendal_kind.as_deref().unwrap_or("unknown"),
        diagnostic.error_status.as_deref().unwrap_or("unknown"),
        diagnostic.error_class.as_deref().unwrap_or("unknown"),
        one_line(&diagnostic.message),
    )
}

fn error_status(err: &opendal::Error) -> &'static str {
    if err.is_temporary() {
        "temporary"
    } else if err.is_persistent() {
        "persistent"
    } else {
        "permanent"
    }
}

fn is_timeout_error(message: &str, raw_error: &str) -> bool {
    let message = message.to_ascii_lowercase();
    let raw_error = raw_error.to_ascii_lowercase();
    message.contains("timeout")
        || message.contains("timed out")
        || raw_error.contains("timeout")
        || raw_error.contains("timed out")
}

fn extract_http_status(text: &str) -> Option<u16> {
    let value = text.split_once("status: ")?.1;
    let digits = value
        .chars()
        .take_while(|character| character.is_ascii_digit())
        .collect::<String>();
    digits.parse().ok()
}

fn extract_debug_field(text: &str, field: &str) -> Option<String> {
    let marker = format!("{field}: \"");
    let value = text.split_once(&marker)?.1;
    Some(value.split_once('"')?.0.to_string())
}

fn extract_request_id_header(text: &str) -> Option<String> {
    [
        "x-amz-request-id",
        "x-obs-request-id",
        "x-tos-request-id",
        "x-cos-request-id",
        "x-oss-request-id",
    ]
    .into_iter()
    .find_map(|header| {
        let marker = format!("\"{header}\": \"");
        let value = text.split_once(&marker)?.1;
        Some(value.split_once('"')?.0.to_string())
    })
}

fn one_line(value: &str) -> String {
    value
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

fn install_redactions(config: &Config) {
    let mut values = [
        config.access_key_id.as_deref(),
        config.secret_access_key.as_deref(),
    ]
    .into_iter()
    .flatten()
    .filter(|value| !value.is_empty())
    .map(str::to_string)
    .collect::<Vec<_>>();
    values.sort_by_key(|value| std::cmp::Reverse(value.len()));
    values.dedup();
    let _ = REDACTIONS.set(values);
}

fn redact(value: &str) -> String {
    let mut redacted = value.to_string();
    if let Some(values) = REDACTIONS.get() {
        for value in values {
            redacted = redacted.replace(value, "[REDACTED]");
        }
    }
    redacted
}

fn normalize_prefix(prefix: &str) -> String {
    let prefix = prefix.trim_matches('/');
    if prefix.is_empty() {
        String::new()
    } else {
        format!("{prefix}/")
    }
}

fn required_arg_or_env(
    value: Option<String>,
    env_name: &str,
    arg_name: &str,
) -> ConfigResult<String> {
    value
        .or_else(|| nonempty_env(env_name))
        .ok_or_else(|| ConfigError(format!("{arg_name} or {env_name} is required")))
}

fn arg_or_env(value: Option<String>, env_names: &[&str]) -> Option<String> {
    value.or_else(|| env_names.iter().find_map(|name| nonempty_env(name)))
}

fn nonempty_env(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.is_empty())
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(duration_ms)
        .unwrap_or(0)
}

fn parse_duration(value: &str) -> Result<Duration, String> {
    humantime::parse_duration(value).map_err(|err| err.to_string())
}

fn duration_ms(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn cli_exposes_package_version() {
        let command = Args::command();
        assert_eq!(command.get_version(), Some(env!("CARGO_PKG_VERSION")));
        assert!(
            command
                .get_long_version()
                .is_some_and(|version| version.contains(OPENDAL_VERSION))
        );
    }

    #[test]
    fn cli_defaults_to_path_style_and_bounded_requests() {
        let args = Args::try_parse_from([
            "s3-compat",
            "--endpoint",
            "http://127.0.0.1:9000",
            "--bucket",
            "bucket",
            "smoke",
        ])
        .unwrap();

        assert!(matches!(args.addressing_style, AddressingStyle::Path));
        assert_eq!(args.request_timeout, Duration::from_secs(60));
        assert!(!args.anonymous);
    }

    #[test]
    fn anonymous_mode_uses_no_credentials() {
        let args = Args::try_parse_from([
            "s3-compat",
            "--endpoint",
            "http://127.0.0.1:9000",
            "--bucket",
            "bucket",
            "--anonymous",
            "smoke",
        ])
        .unwrap();

        let config = Config::from_args(args).unwrap();

        assert!(config.anonymous);
        assert_eq!(config.authentication_mode(), AuthenticationMode::Anonymous);
        assert!(config.access_key_id.is_none());
        assert!(config.secret_access_key.is_none());
    }

    #[test]
    fn anonymous_mode_rejects_explicit_credentials() {
        let args = Args::try_parse_from([
            "s3-compat",
            "--endpoint",
            "http://127.0.0.1:9000",
            "--bucket",
            "bucket",
            "--anonymous",
            "--access-key-id",
            "key",
            "--secret-access-key",
            "secret",
            "smoke",
        ])
        .unwrap();

        let error = Config::from_args(args).unwrap_err();

        assert_eq!(
            error.to_string(),
            "--anonymous cannot be combined with --access-key-id or --secret-access-key"
        );
    }

    #[test]
    fn prefix_is_normalized_for_opendal() {
        assert_eq!(normalize_prefix("/vendor/test/"), "vendor/test/");
        assert_eq!(normalize_prefix("/"), "");
    }

    #[test]
    fn generated_data_is_deterministic_and_nonuniform() {
        assert_eq!(make_data(1024), make_data(1024));
        assert_ne!(&make_data(1024)[..512], &make_data(1024)[512..]);

        let data = make_data(5 * READ_CHUNK_SIZE);
        let chunk_hashes = data
            .chunks_exact(READ_CHUNK_SIZE)
            .map(sha256_hex)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(chunk_hashes.len(), 5);

        let block_size = 64 * 1024;
        let block_hashes = data[..5 * block_size]
            .chunks_exact(block_size)
            .map(sha256_hex)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(block_hashes.len(), 5);
    }

    #[test]
    fn object_payloads_are_deterministic_and_path_distinct() {
        let base = Buffer::from(make_data(1024));
        let first = make_object_payload(&base, "stress/writes/0/1.bin");
        let same = make_object_payload(&base, "stress/writes/0/1.bin");
        let second = make_object_payload(&base, "stress/writes/0/2.bin");

        assert_eq!(first.len(), base.len());
        assert_eq!(sha256_buffer_hex(&first), sha256_buffer_hex(&same));
        assert_ne!(sha256_buffer_hex(&first), sha256_buffer_hex(&second));
    }

    #[test]
    fn ranges_cross_chunk_boundaries_and_fit_test_object() {
        let len = 20 * 1024 * 1024;
        let ranges = test_ranges(len);

        assert!(ranges.iter().all(|range| range.start < range.end));
        assert!(ranges.iter().all(|range| range.end <= len as u64));
        assert!(ranges[1].start < READ_CHUNK_SIZE as u64);
        assert!(ranges[1].end > READ_CHUNK_SIZE as u64);
        assert!(ranges[2].start - ranges[1].end < READ_GAP_SIZE as u64);
    }

    #[test]
    fn opendal_diagnostic_extracts_vendor_fields() {
        let err = opendal::Error::new(
            opendal::ErrorKind::PermissionDenied,
            r#"S3Error { code: "AccessDenied", message: "denied", resource: "", request_id: "request-123" }"#,
        )
        .with_operation("S3::write")
        .with_context(
            "response",
            r#"Parts { status: 403, headers: {"x-amz-request-id": "header-request"} }"#,
        );

        let diagnostic = Diagnostic::opendal("PutObject", Some("test"), err);

        assert_eq!(diagnostic.http_status, Some(403));
        assert_eq!(diagnostic.s3_code.as_deref(), Some("AccessDenied"));
        assert_eq!(diagnostic.request_id.as_deref(), Some("request-123"));
        assert_eq!(diagnostic.error_status.as_deref(), Some("permanent"));
    }

    #[test]
    fn opendal_diagnostic_classifies_timeouts() {
        let err = opendal::Error::new(
            opendal::ErrorKind::Unexpected,
            "io operation timeout reached",
        )
        .set_temporary();

        let diagnostic = Diagnostic::opendal("GetObject", Some("test"), err);

        assert_eq!(diagnostic.error_class.as_deref(), Some("timeout"));
        assert!(diagnostic.summary.contains("Timeout"));
    }

    #[test]
    fn data_mismatch_reports_offset_and_hashes() {
        let actual = b"abcdef";
        let expected = b"abcxef";

        let diagnostic = verify_equal("test", "verify", "object", actual, expected).unwrap_err();

        assert_eq!(
            diagnostic.details.get("first_difference_offset"),
            Some(&"3".to_string())
        );
        assert_ne!(
            diagnostic.details.get("actual_sha256"),
            diagnostic.details.get("expected_sha256")
        );
    }

    #[test]
    fn buffer_mismatch_reports_offset_and_hashes() {
        let actual = Buffer::from("abc")
            .chain(Buffer::from("def"))
            .collect::<Buffer>();
        let same = Buffer::from(b"abcdef".to_vec());
        assert!(verify_buffer_equal("test", "verify", "object", &actual, &same).is_ok());

        let actual = Buffer::from("abc")
            .chain(Buffer::from("def"))
            .collect::<Buffer>();
        let expected = Buffer::from(b"abcxef".to_vec());

        let diagnostic =
            verify_buffer_equal("test", "verify", "object", &actual, &expected).unwrap_err();

        assert_eq!(
            diagnostic.details.get("first_difference_offset"),
            Some(&"3".to_string())
        );
        assert_ne!(
            diagnostic.details.get("actual_sha256"),
            diagnostic.details.get("expected_sha256")
        );
    }

    #[test]
    fn range_count_mismatch_is_reported_explicitly() {
        let diagnostic = verify_range_count(
            "multi-range read",
            "verify ranged GetObject response count",
            "object",
            2,
            4,
        )
        .unwrap_err();

        assert_eq!(
            diagnostic.details.get("actual_range_count"),
            Some(&"2".to_string())
        );
        assert_eq!(
            diagnostic.details.get("expected_range_count"),
            Some(&"4".to_string())
        );
    }

    #[test]
    fn successful_retry_marks_case_and_suite_degraded() {
        let mut report = test_report();

        let status = report.record_case(
            "chunked multipart write",
            Duration::from_millis(1),
            Ok(TestSuccess::passed(2)),
        );
        report.finish(test_artifacts());

        assert_eq!(status, CaseStatus::Degraded);
        assert_eq!(report.result, SuiteStatus::Degraded);
        assert_eq!(report.summary.retry_count, 2);
        assert_eq!(report.cases[0].retry_count, 2);
        assert_eq!(
            report.cases[0]
                .diagnostic
                .as_ref()
                .map(|diagnostic| diagnostic.summary.as_str()),
            Some("operation succeeded after retrying")
        );
        assert!(!report.incomplete_multipart_uploads_possible());
    }

    #[test]
    fn suite_status_distinguishes_degraded_and_incompatible() {
        let mut report = test_report();
        report.cases.push(CaseReport {
            name: "fallback".to_string(),
            status: CaseStatus::Degraded,
            duration_ms: 1,
            retry_count: 0,
            reason: None,
            diagnostic: None,
            performance: None,
        });
        report.finish(test_artifacts());
        assert_eq!(report.result, SuiteStatus::Degraded);

        report.cases.push(CaseReport {
            name: "failed".to_string(),
            status: CaseStatus::Fail,
            duration_ms: 1,
            retry_count: 0,
            reason: None,
            diagnostic: None,
            performance: None,
        });
        report.finish(test_artifacts());
        assert_eq!(report.result, SuiteStatus::Incompatible);
    }

    #[test]
    fn json_report_contains_no_credentials() {
        let config = test_config();
        let mut report = Report::new(&config);
        report.finish(test_artifacts());

        let json = serde_json::to_string(&report).unwrap();

        assert!(!json.contains("access-key"));
        assert!(!json.contains("secret-key"));
        assert!(json.contains("\"result\":\"compatible\""));
        assert!(json.contains("\"schema_version\":5"));
        assert!(json.contains("\"authentication_mode\":\"static\""));
        assert!(json.contains(PROFILE_ID));
        assert!(json.contains("\"write_io_timeout_ms\":30000"));
        assert!(json.contains("\"tls_backend\":\"reqwest-default-tls\""));
    }

    #[test]
    fn configured_credentials_are_redacted_from_diagnostics() {
        install_redactions(&test_config());

        let redacted = redact("credential access-key used secret-key");

        assert_eq!(redacted, "credential [REDACTED] used [REDACTED]");
    }

    fn test_config() -> Config {
        Config {
            endpoint: "https://s3.example.com".to_string(),
            bucket: "bucket".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: Some("access-key".to_string()),
            secret_access_key: Some("secret-key".to_string()),
            anonymous: false,
            addressing_style: AddressingStyle::Path,
            request_timeout: Duration::from_secs(60),
            root: "test/run/".to_string(),
            object_size: 20 * 1024 * 1024,
            keep: false,
            report_json: None,
            scenario: Scenario::Functional(FunctionalArgs {
                object_size_mib: 20,
            }),
        }
    }

    fn test_report() -> Report {
        Report::new(&test_config())
    }

    fn test_artifacts() -> ArtifactReport {
        ArtifactReport {
            state: ArtifactState::Cleaned,
            root: "test/run/".to_string(),
            reason: "test".to_string(),
        }
    }
}
