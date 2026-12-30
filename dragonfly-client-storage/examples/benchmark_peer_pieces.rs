/*
 *     Copyright 2026 The Dragonfly Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! Compares the TCP and RDMA Storage piece paths with checksum and file writes.
use bytes::Bytes;
use bytesize::ByteSize;
use clap::{Args, Parser, Subcommand};
use dragonfly_client_config::dfdaemon::{Config, Rdma};
use dragonfly_client_core::{Error, Result};
use dragonfly_client_rdma::{timing::Stage, MAX_TRANSFER_SIZE};
use dragonfly_client_storage::{
    client::{rdma::RdmaClient, tcp::TCPClient, PieceContentStream},
    rdma::PieceKind,
    server::{rdma::RdmaServer, tcp::TCPServer},
    Storage,
};
use dragonfly_client_util::{
    digest::{Algorithm, Digest},
    id_generator::IDGenerator,
    ratelimiter::new_bandwidth_limiter,
    shutdown::{shutdown_signal, Shutdown},
};
use futures::{stream, StreamExt};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use tempfile::tempdir_in;
use tokio::sync::mpsc;
use tracing::Instrument;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, clap::ValueEnum, PartialEq, Eq)]
enum Protocol {
    Both,
    Tcp,
    Rdma,
}

#[derive(Subcommand)]
enum Command {
    /// Seed and serve the same fixture through both transports.
    Serve {
        #[command(flatten)]
        workload: Workload,
        #[command(flatten)]
        endpoints: Endpoints,
    },
    /// Read, verify and persist the fixture for each matrix entry.
    Run {
        #[command(flatten)]
        workload: Workload,
        #[command(flatten)]
        endpoints: Endpoints,
        /// Number of simultaneous piece transfers per trial.
        #[arg(long, value_delimiter = ',', default_value = "1,8,32", value_parser = clap::value_parser!(u32).range(1..))]
        concurrency: Vec<u32>,
        #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u32).range(1..))]
        repeats: u32,
        #[arg(long, value_enum, default_value = "both")]
        protocol: Protocol,
    },
    /// Exercise a single RDMA client with concurrent tasks and mixed piece sizes.
    Soak {
        #[command(flatten)]
        workload: Workload,
        #[command(flatten)]
        endpoints: Endpoints,
        #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u32).range(1..))]
        concurrency: u32,
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..=3600))]
        seconds: u64,
    },
}

#[derive(Args)]
struct Workload {
    #[arg(long, value_delimiter = ',', default_value = "64KiB,1MiB,4MiB,16MiB")]
    sizes: Vec<ByteSize>,
    #[arg(long, default_value_t = 128, value_parser = clap::value_parser!(u32).range(1..))]
    pieces: u32,
    /// Existing directory on the filesystem being measured.
    #[arg(long, default_value = ".")]
    work_dir: PathBuf,
}

#[derive(Args)]
struct Endpoints {
    #[arg(long)]
    tcp_addr: SocketAddr,
    /// Omitting the RDMA address runs the TCP baseline alone.
    #[arg(long)]
    rdma_addr: Option<SocketAddr>,
    #[arg(long)]
    rdma_domain: Option<String>,
    /// RDMA transaction timeout in seconds, applied on both peers.
    #[arg(long, default_value_t = Rdma::default().timeout.as_secs(), value_parser = clap::value_parser!(u64).range(1..=600))]
    rdma_timeout_secs: u64,
    #[arg(long, default_value = "768MiB")]
    max_registered_bytes: ByteSize,
    #[arg(long, default_value_t = 0)]
    max_in_flight_pieces: u16,
    #[arg(long, default_value = "0B")]
    max_in_flight_bytes: ByteSize,
    #[arg(long, default_value = "0B")]
    max_read_bytes: ByteSize,
}

impl Endpoints {
    fn rdma_config(&self) -> Rdma {
        Rdma {
            domain: self.rdma_domain.clone(),
            max_registered_bytes: self.max_registered_bytes,
            max_in_flight_pieces: self.max_in_flight_pieces,
            max_in_flight_bytes: self.max_in_flight_bytes,
            max_read_bytes: self.max_read_bytes,
            timeout: Duration::from_secs(self.rdma_timeout_secs),
            ..Rdma::default()
        }
    }
}

enum Client {
    Tcp(TCPClient),
    Rdma(RdmaClient, SocketAddr),
}

impl Client {
    async fn download(
        &self,
        task: &str,
        number: u32,
        length: u64,
    ) -> Result<(PieceContentStream, u64, String)> {
        match self {
            Self::Tcp(client) => client.download_piece(number, task).await,
            Self::Rdma(client, addr) => {
                client
                    .download_piece(
                        *addr,
                        PieceKind::Regular,
                        task,
                        number,
                        u64::from(number) * length,
                        length,
                    )
                    .await
            }
        }
    }
}

fn fixture(size: u64) -> Bytes {
    (0..size)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>()
        .into()
}

fn task_id(size: u64) -> String {
    format!("{size:064x}")
}

fn validate(workload: &Workload) -> Result<()> {
    if workload
        .sizes
        .iter()
        .any(|size| !(1..=MAX_TRANSFER_SIZE as u64).contains(&size.as_u64()))
    {
        return Err(Error::InvalidParameter);
    }
    Ok(())
}

async fn serve(workload: Workload, endpoints: Endpoints) -> Result<()> {
    validate(&workload)?;
    let config = Arc::new(Config::default());
    let dir = tempdir_in(workload.work_dir)?;
    let storage = Arc::new(Storage::new(config.clone(), dir.path(), dir.path().into()).await?);
    for length in workload.sizes.into_iter().map(|size| size.as_u64()) {
        let task = task_id(length);
        let bytes = fixture(length);
        storage
            .download_task_started(&task, length, length * u64::from(workload.pieces), None)
            .await?;
        for number in 0..workload.pieces {
            let id = storage.piece_id(&task, number);
            let offset = u64::from(number) * length;
            storage
                .download_piece_started(&id, number, offset, length)
                .await?;
            let mut content = stream::iter([Ok(bytes.clone())]);
            storage
                .download_piece_from_source_finished(
                    &id,
                    &task,
                    offset,
                    length,
                    false,
                    &mut content,
                    config.storage.write_piece_timeout,
                )
                .await?;
        }
        storage.download_task_finished(&task)?;
    }

    let shutdown = Shutdown::new();
    let (complete, mut completed) = mpsc::unbounded_channel();
    let limiter = Arc::new(new_bandwidth_limiter(ByteSize::gb(1000)));
    if let Some(addr) = endpoints.rdma_addr {
        RdmaServer::start(
            &endpoints.rdma_config(),
            addr,
            storage.clone(),
            limiter.clone(),
            shutdown.clone(),
            complete.clone(),
        )
        .await?;
    }
    let id_generator = Arc::new(IDGenerator::new(
        endpoints.tcp_addr.ip().to_string(),
        "benchmark".into(),
        false,
    ));
    let mut server = TCPServer::new(
        config,
        endpoints.tcp_addr,
        id_generator,
        storage,
        limiter,
        shutdown.clone(),
        complete.clone(),
    );
    println!(
        "starting storage listeners, uploader PID {}",
        std::process::id()
    );
    let result = tokio::select! {
        result = server.run() => result,
        _ = shutdown_signal() => Ok(()),
    };
    shutdown.trigger();
    drop(server);
    drop(complete);
    completed.recv().await;
    result
}

fn cpu_seconds() -> std::io::Result<f64> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage initializes the caller-owned structure on success.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let usage = unsafe { usage.assume_init() };
    let seconds = |time: libc::timeval| time.tv_sec as f64 + time.tv_usec as f64 / 1_000_000.0;
    Ok(seconds(usage.ru_utime) + seconds(usage.ru_stime))
}

async fn run(
    workload: Workload,
    endpoints: Endpoints,
    concurrency: Vec<u32>,
    repeats: u32,
    selection: Protocol,
) -> Result<()> {
    validate(&workload)?;
    if selection == Protocol::Rdma && endpoints.rdma_addr.is_none() {
        return Err(Error::InvalidParameter);
    }
    let mut any_failed = false;
    println!("protocol,piece_bytes,concurrency,repeat,started_unix_ms,bytes,seconds,mib_per_second,p50_ms,p95_ms,client_cpu_seconds,p99_ms,max_ms,succeeded,failed,attempted_p99_ms,attempted_max_ms");
    let config = Arc::new(Config::default());
    for length in workload.sizes.iter().map(ByteSize::as_u64) {
        let digest = Digest::new(
            Algorithm::Crc32,
            crc32fast::hash(&fixture(length)).to_string(),
        )
        .to_string();
        let task = task_id(length);
        let total_bytes = u64::from(workload.pieces) * length;
        for concurrent in &concurrency {
            let mut transports = ["tcp", "rdma"];
            for rep in 1..=repeats {
                for protocol in transports {
                    if (protocol == "rdma"
                        && (endpoints.rdma_addr.is_none() || selection == Protocol::Tcp))
                        || (protocol == "tcp" && selection == Protocol::Rdma)
                    {
                        continue;
                    }
                    let client = match (protocol, endpoints.rdma_addr) {
                        ("rdma", Some(addr)) => {
                            Client::Rdma(RdmaClient::new(&endpoints.rdma_config()).await?, addr)
                        }
                        _ => Client::Tcp(TCPClient::new(
                            config.clone(),
                            endpoints.tcp_addr.to_string(),
                        )),
                    };
                    let dir = tempdir_in(&workload.work_dir)?;
                    let storage =
                        Storage::new(config.clone(), dir.path(), dir.path().into()).await?;
                    storage
                        .download_task_started(&task, length, total_bytes, None)
                        .await?;
                    let epoch = SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .map_err(std::io::Error::other)?
                        .as_millis();
                    let cpu = cpu_seconds()?;
                    let start = Instant::now();
                    let samples = stream::iter(0..workload.pieces)
                        .map(|number| {
                            let (client, storage, task, digest) = (&client, &storage, &task, &digest);
                            let write_timeout = config.storage.write_piece_timeout;
                            async move {
                                let started = Instant::now();
                                let result = download_and_write(
                                    client, storage, task, digest, number, length, write_timeout,
                                ).await;
                                (number, started.elapsed(), result)
                            }
                            .instrument(tracing::debug_span!(target: "dragonfly_rdma_perf", "benchmark_piece",
                                protocol, length, concurrent, rep, number))
                        })
                        .buffer_unordered(*concurrent as usize)
                        .collect::<Vec<_>>()
                        .await;
                    let elapsed = start.elapsed().as_secs_f64();
                    let cpu = cpu_seconds()? - cpu;
                    let mut latencies = Vec::new();
                    let mut attempted = Vec::new();
                    for (number, elapsed, result) in samples {
                        let status = if result.is_ok() { "ok" } else { "error" };
                        if result.is_ok() {
                            latencies.push(elapsed);
                        }
                        attempted.push(elapsed);
                        eprintln!("piece_sample protocol={protocol} bytes={length} concurrency={concurrent} repeat={rep} piece={number} elapsed_us={} status={status} error={:?}",
                            elapsed.as_micros(), result.err().map(|err| err.to_string()));
                    }
                    latencies.sort_unstable();
                    attempted.sort_unstable();
                    let percentile_ms = |samples: &[Duration], percentile: usize| {
                        let rank = (samples.len() * percentile).div_ceil(100);
                        rank.checked_sub(1)
                            .map(|index| format!("{:.3}", samples[index].as_secs_f64() * 1000.0))
                            .unwrap_or_default()
                    };
                    let succeeded = latencies.len();
                    let failed = workload.pieces as usize - succeeded;
                    if failed == 0 {
                        storage.download_task_finished(&task)?;
                    }
                    any_failed |= failed > 0;
                    let bytes = length * succeeded as u64;
                    let speed = bytes as f64 / (1024.0 * 1024.0 * elapsed);
                    println!("{protocol},{length},{concurrent},{rep},{epoch},{bytes},{elapsed:.6},{speed:.3},{},{},{cpu:.6},{},{},{succeeded},{failed},{},{}",
                        percentile_ms(&latencies, 50), percentile_ms(&latencies, 95),
                        percentile_ms(&latencies, 99), percentile_ms(&latencies, 100),
                        percentile_ms(&attempted, 99), percentile_ms(&attempted, 100));
                }
                transports.reverse();
            }
        }
    }
    if any_failed {
        return Err(Error::Unknown("one or more benchmark pieces failed".into()));
    }
    Ok(())
}

async fn download_and_write(
    client: &Client,
    storage: &Storage,
    task: &str,
    expected_digest: &str,
    number: u32,
    length: u64,
    timeout: Duration,
) -> Result<()> {
    let offset = u64::from(number) * length;
    let id = storage.piece_id(task, number);
    storage
        .download_piece_started(&id, number, offset, length)
        .await?;
    let (mut content, remote_offset, digest) = client.download(task, number, length).await?;
    if remote_offset != offset || digest != expected_digest {
        return Err(Error::Unknown(format!(
            "unexpected fixture metadata for piece {number}"
        )));
    }
    let validate_write = Stage::new("validate_write");
    validate_write.finish(
        storage
            .download_piece_from_parent_finished(
                &id,
                task,
                offset,
                length,
                &digest,
                "benchmark",
                false,
                &mut content,
                timeout,
            )
            .await,
    )?;
    Ok(())
}

async fn soak(
    workload: Workload,
    endpoints: Endpoints,
    concurrency: u32,
    duration: Duration,
) -> Result<()> {
    validate(&workload)?;
    if workload.sizes.is_empty() {
        return Err(Error::InvalidParameter);
    }
    let addr = endpoints.rdma_addr.ok_or(Error::InvalidParameter)?;
    let rdma = RdmaClient::new(&endpoints.rdma_config()).await?;
    let client = Client::Rdma(rdma, addr);
    let Client::Rdma(rdma, _) = &client else {
        unreachable!()
    };
    let budget = rdma.resource_budget();
    let config = Arc::new(Config::default());
    let tasks: Vec<_> = workload
        .sizes
        .iter()
        .map(|size| {
            let length = size.as_u64();
            let digest = Digest::new(
                Algorithm::Crc32,
                crc32fast::hash(&fixture(length)).to_string(),
            );
            (task_id(length), length, digest.to_string())
        })
        .collect();

    let started = Instant::now();
    let expires = started + duration;
    let mut batch = 0;
    let mut failures = 0;
    let mut sample = tokio::time::interval(Duration::from_secs(3));
    let timestamp_ms = || {
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    };
    println!(
        "soak_start pid={} ts_ms={} seconds={}",
        std::process::id(),
        timestamp_ms(),
        duration.as_secs()
    );
    while Instant::now() < expires {
        batch += 1;
        let dir = tempdir_in(&workload.work_dir)?;
        let storage = Storage::new(config.clone(), dir.path(), dir.path().into()).await?;
        for (task, length, _) in &tasks {
            storage
                .download_task_started(task, *length, u64::from(workload.pieces) * length, None)
                .await?;
        }

        let requests =
            (0..workload.pieces).flat_map(|number| tasks.iter().map(move |task| (number, task)));
        let mut pending = stream::iter(requests)
            .map(|(number, (task, length, digest))| {
                let client = &client;
                let storage = &storage;
                let timeout = config.storage.write_piece_timeout;
                async move {
                    let begin = Instant::now();
                    let result =
                        download_and_write(client, storage, task, digest, number, *length, timeout)
                            .await;
                    (number, *length, begin.elapsed(), result)
                }
            })
            .buffer_unordered(concurrency as usize);

        loop {
            tokio::select! {
                _ = sample.tick() => {
                    let usage = budget.usage();
                    let (pieces, bytes) = rdma.admission_usage().unwrap_or_default();
                    println!("usage ts_ms={} sessions={} regions={} bytes={} admitted_pieces={pieces} admitted_bytes={bytes:?} cleanup_failures={}",
                        timestamp_ms(), usage.sessions, usage.registered_regions, usage.registered_bytes, usage.cleanup_failures);
                }
                sample = pending.next() => {
                    let Some((number, length, elapsed, result)) = sample else { break; };
                    failures += u64::from(result.is_err());
                    println!("piece_sample ts_ms={} batch={batch} bytes={length} piece={number} elapsed_us={} status={} error={:?}",
                        timestamp_ms(), elapsed.as_micros(), if result.is_ok() { "ok" } else { "error" },
                        result.err().map(|error| error.to_string()));
                }
            }
        }
    }
    println!(
        "soak_end ts_ms={} elapsed_ms={} batches={batch} failures={failures}",
        timestamp_ms(),
        started.elapsed().as_millis()
    );
    // Keep the client alive across the existing idle reaper interval.
    tokio::time::sleep(Duration::from_secs(16)).await;
    let usage = budget.usage();
    println!(
        "soak_quiet sessions={} regions={} bytes={} admission={:?} cleanup_failures={}",
        usage.sessions,
        usage.registered_regions,
        usage.registered_bytes,
        rdma.admission_usage(),
        usage.cleanup_failures
    );
    if failures > 0 {
        return Err(Error::Unknown("one or more soak pieces failed".into()));
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    if std::env::var("D7Y_RDMA_PERF").as_deref() == Ok("1") {
        tracing_subscriber::fmt()
            .with_env_filter("dragonfly_rdma_perf=debug")
            .with_ansi(false)
            .with_writer(std::io::stderr)
            .init();
    }
    match Cli::parse().command {
        Command::Serve {
            workload,
            endpoints,
        } => serve(workload, endpoints).await,
        Command::Run {
            workload,
            endpoints,
            concurrency,
            repeats,
            protocol,
        } => run(workload, endpoints, concurrency, repeats, protocol).await,
        Command::Soak {
            workload,
            endpoints,
            concurrency,
            seconds,
        } => {
            soak(
                workload,
                endpoints,
                concurrency,
                Duration::from_secs(seconds),
            )
            .await
        }
    }
}
