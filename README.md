# s3-compat

`s3-compat` is a standalone CLI for checking whether an S3-compatible storage
service supports a versioned OpenDAL analytics workload. It does not require a
database and does not claim complete Amazon S3 API certification.

The `opendal-analytics-v1` profile uses OpenDAL 0.58.0 and verifies:

- PUT, GET, ranged GET, HEAD, DELETE, recursive ListObjectsV2, and batch delete;
- multipart upload with 16 MiB parts and concurrency 32;
- full reads with 4 MiB chunks and concurrency 32;
- merged multi-range reads and the latency-bounded read fallback path;
- byte-for-byte content integrity; and
- isolated-prefix cleanup after each run.

## Quick start

Use an existing disposable bucket. Each run writes below a unique UUID under
`s3-compat/` and removes that run directory when finished.

```sh
cargo build --release --locked

export S3_COMPAT_ENDPOINT=http://s3.vendor.internal:9000
export S3_COMPAT_BUCKET=s3-compat-test
export S3_COMPAT_ACCESS_KEY_ID=example-access-key
export S3_COMPAT_SECRET_ACCESS_KEY=example-secret-key

./target/release/s3-compat \
  --report-json functional.json \
  functional
```

The default region is `us-east-1` and the default addressing style is path
style. Run `s3-compat --help` for all options.

## Authentication

| Mode | How to select it | Behavior |
| --- | --- | --- |
| Static credentials | Set both `S3_COMPAT_ACCESS_KEY_ID` and `S3_COMPAT_SECRET_ACCESS_KEY`, or use the corresponding CLI options | Signs requests with that AK/SK pair |
| Default AWS chain | Omit static credentials and `--anonymous` | Lets OpenDAL load credentials from its default AWS providers |
| Anonymous | Add `--anonymous` | Sends unsigned requests and ignores credential environment variables |

`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` are fallbacks for the
`S3_COMPAT_*` variables. A partial AK/SK pair is rejected.

For a service with authentication disabled:

```sh
./target/release/s3-compat \
  --endpoint http://s3.vendor.internal:9000 \
  --bucket s3-compat-test \
  --anonymous \
  --report-json functional-anonymous.json \
  functional
```

## Addressing style

Path style is the default. Test virtual-host style separately because it also
depends on DNS, routing, and TLS for `<bucket>.<endpoint-host>`:

```sh
./target/release/s3-compat \
  --addressing-style virtual-host \
  --report-json functional-virtual-host.json \
  functional
```

## Scenarios

| Scenario | Purpose |
| --- | --- |
| `smoke` | Fast routing and basic object-operation check |
| `functional` | Complete compatibility profile; recommended for acceptance testing |
| `stress` | Functional preflight followed by a bounded concurrent workload |

The functional scenario uses a 20 MiB object by default, crossing the 16 MiB
multipart boundary.

Example stress run:

```sh
./target/release/s3-compat --report-json stress.json stress \
  --workload mixed \
  --duration 5m \
  --concurrency 4 \
  --object-size-mib 64 \
  --range-size-kib 256 \
  --max-total-gib 10 \
  --write-verify-samples 3
```

Stress workloads are `write`, `read`, `range`, and `mixed`. Object bodies are
key-specific and verified byte-for-byte. Successful multipart writes are
sampled across the run and read back afterward.

Safety defaults limit concurrency to 64, object size to 1 GiB, cumulative
writes to 10 GiB, estimated client buffers to 8 GiB, and each operation to 60
seconds. Acceptance thresholds are available through `--max-error-rate`,
`--min-write-mib-s`, `--min-read-mib-s`, and `--max-p99-ms`.

## Results

Console output is intended for an operator; `--report-json` writes a
machine-readable schema-v5 report with the profile, authentication and
addressing modes, diagnostics, cleanup state, and stress metrics.

| Exit code | Result | Meaning |
| --- | --- | --- |
| `0` | `COMPATIBLE` | All requested checks and cleanup passed |
| `1` | `INCOMPATIBLE` | At least one check failed |
| `2` | Configuration error | Invalid input or report-writing failure |
| `3` | `DEGRADED` | A retry, fallback, skip, interruption, or safety cap occurred |

Credentials are never serialized and are redacted from captured errors.
Reports still contain the endpoint, bucket, object keys, and vendor response
text, so inspect them before sharing.

Normal cleanup lists and deletes only the run's UUID root, then verifies that
no visible objects remain. `--keep` preserves test objects and returns
`DEGRADED`. After an interruption or multipart failure, inspect incomplete
multipart uploads with the service's administration tools.

## Build and verify

Install Rust 1.91.0 and a native build toolchain, then run:

```sh
cargo fmt --check
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
cargo build --release --locked
./target/release/s3-compat --version
```

The Rust version and dependency graph are pinned by `rust-toolchain.toml` and
`Cargo.lock`. OpenDAL 0.58.0 intentionally defines the compatibility profile
and is a yanked crates.io release, so retain `Cargo.lock` and use `--locked`.
For offline builds, vendor the dependencies on a connected machine first.

CI runs formatting, tests, linting, dependency policy checks, macOS and Linux
builds, plus signed path-style, signed virtual-host, anonymous, and stress
tests against MinIO.

## Scope

The profile deliberately excludes bucket creation, IAM policy behavior, ACLs,
versioning, lifecycle rules, object lock, replication, and server-side
encryption.

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE).
