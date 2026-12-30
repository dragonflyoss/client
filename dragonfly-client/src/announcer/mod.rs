/*
 *     Copyright 2023 The Dragonfly Authors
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

use crate::grpc::scheduler::SchedulerClient;
use dragonfly_api::common::v2::{
    Build, CgroupCpu, CgroupDisk, CgroupMemory, Cpu, Disk, Host, Memory, Network,
};
use dragonfly_api::scheduler::v2::{AnnounceHostRequest, DeleteHostRequest};
use dragonfly_client_config::{
    dfdaemon::{Config, HostType},
    CARGO_PKG_RUSTC_VERSION, CARGO_PKG_VERSION, GIT_COMMIT_SHORT_HASH, INSTANCE_NAME,
};
use dragonfly_client_core::error::{ErrorType, OrErr};
use dragonfly_client_core::{Error, Result};
use dragonfly_client_storage::Storage;
use dragonfly_client_util::{container::is_running_in_container, shutdown, sysinfo::SystemMonitor};
use std::env;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use sysinfo::System;
use tokio::sync::mpsc;
use tracing::{debug, error, info, instrument, warn};

/// Default file name (under `storage.dir`) whose presence disables P2P sharing.
const DEFAULT_DISABLE_SHARED_FILE_NAME: &str = ".disable_shared";

/// How often the announcer re-checks whether P2P sharing should be toggled so
/// a change is announced immediately instead of waiting for `announce_interval`.
const SHARING_STATE_CHECK_INTERVAL: Duration = Duration::from_secs(10);

/// Announcer for broadcasting dfdaemon information to the manager and scheduler.
pub struct SchedulerAnnouncer {
    /// Configuration of the dfdaemon.
    config: Arc<Config>,

    /// ID of the host.
    host_id: String,

    /// gRPC client for the scheduler.
    scheduler_client: Arc<SchedulerClient>,

    /// System interface for monitoring.
    system_monitor: Arc<SystemMonitor>,

    /// Local storage instance, used to observe local storage IO health.
    storage: Arc<Storage>,

    /// Whether the dfdaemon is running in a container environment.
    is_running_in_container: bool,

    /// Used to shut down the announcer.
    shutdown: shutdown::Shutdown,

    /// Used to notify that the announcer shutdown is complete.
    _shutdown_complete: mpsc::UnboundedSender<()>,
}

/// Implements the scheduler announcer of the dfdaemon.
impl SchedulerAnnouncer {
    /// Creates a new scheduler announcer.
    pub async fn new(
        config: Arc<Config>,
        host_id: String,
        scheduler_client: Arc<SchedulerClient>,
        system_monitor: Arc<SystemMonitor>,
        storage: Arc<Storage>,
        shutdown: shutdown::Shutdown,
        shutdown_complete_tx: mpsc::UnboundedSender<()>,
    ) -> Result<Self> {
        let announcer = Self {
            config,
            host_id,
            scheduler_client,
            system_monitor,
            storage,
            is_running_in_container: is_running_in_container(),
            shutdown,
            _shutdown_complete: shutdown_complete_tx,
        };

        // Initialize the scheduler announcer.
        announcer
            .scheduler_client
            .init_announce_host(announcer.make_announce_host_request().await?)
            .await?;
        Ok(announcer)
    }

    /// Announces the dfdaemon information to the scheduler.
    pub async fn run(&self) {
        // Clone the shutdown channel.
        let mut shutdown = self.shutdown.clone();

        // Start the scheduler announcer.
        let mut interval = tokio::time::interval(self.config.scheduler.announce_interval);
        let mut sharing_check_interval = tokio::time::interval(SHARING_STATE_CHECK_INTERVAL);
        let mut last_disable_shared = self.should_disable_shared();
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    self.announce_host().await;
                    last_disable_shared = self.should_disable_shared();
                }
                _ = sharing_check_interval.tick() => {
                    let disable_shared = self.should_disable_shared();
                    if disable_shared != last_disable_shared {
                        if disable_shared {
                            warn!(
                                "disabling P2P sharing (consecutive storage io errors: {}, sentinel file: {})",
                                self.storage.consecutive_io_errors(),
                                self.disable_shared_file_path().display()
                            );
                        } else {
                            info!("re-enabling P2P sharing");
                        }

                        last_disable_shared = disable_shared;
                        self.announce_host().await;
                        interval.reset();
                    }
                }
                _ = shutdown.recv() => {
                    // Announce to scheduler shutting down with signals.
                    if let Err(err) = self.scheduler_client.delete_host(DeleteHostRequest{
                        host_id: self.host_id.clone(),
                    }).await {
                        error!("delete host from scheduler failed: {}", err);
                    }

                    info!("announce to scheduler shutting down");
                    return
                }
            }
        }
    }

    /// Makes the announce host request.
    #[instrument(skip_all)]
    /// Sends a single AnnounceHost request to the scheduler.
    async fn announce_host(&self) {
        let request = match self.make_announce_host_request().await {
            Ok(request) => request,
            Err(err) => {
                error!("make announce host request failed: {}", err);
                return;
            }
        };

        if let Err(err) = self.scheduler_client.announce_host(request).await {
            error!("announce host to scheduler failed: {}", err);
        }
    }

    /// Returns the path of the sentinel file that disables P2P sharing while present.
    fn disable_shared_file_path(&self) -> PathBuf {
        self.config
            .upload
            .disable_shared_file
            .clone()
            .unwrap_or_else(|| {
                self.config
                    .storage
                    .dir
                    .join(DEFAULT_DISABLE_SHARED_FILE_NAME)
            })
    }

    /// Returns whether this host should announce `disable_shared = true`:
    /// either statically configured, after too many consecutive local storage
    /// IO errors, or while the ops sentinel file exists.
    fn should_disable_shared(&self) -> bool {
        if self.config.upload.disable_shared {
            return true;
        }

        let threshold = self.config.upload.storage_error_threshold;
        if threshold > 0 && self.storage.consecutive_io_errors() >= threshold {
            return true;
        }

        self.disable_shared_file_path().exists()
    }

    async fn make_announce_host_request(&self) -> Result<AnnounceHostRequest> {
        // If the seed peer is enabled, we should announce the seed peer to the scheduler.
        let host_type = if self.config.seed_peer.enable {
            self.config.seed_peer.kind
        } else {
            HostType::Normal
        };
        let pid = std::process::id();

        // Get the cpu information.
        let cpu_stats = self.system_monitor.cpu.get_stats().await;
        let process_cpu_stats = self.system_monitor.cpu.get_process_stats(pid).await;
        let mut cpu = Cpu {
            logical_count: cpu_stats.logical_core_count,
            physical_count: cpu_stats.physical_core_count,
            percent: cpu_stats.used_percent,
            process_percent: process_cpu_stats.used_percent,
            cgroup: None,

            // TODO: Get the cpu times.
            times: None,
        };

        // Get the cgroup cpu information if running in a container environment.
        if self.is_running_in_container {
            cpu.cgroup = self
                .system_monitor
                .cpu
                .get_cgroup_stats(pid)
                .await
                .map(|stats| CgroupCpu {
                    quota: stats.quota,
                    period: stats.period,
                    used_percent: stats.used_percent,
                });
        }

        // Get the memory information.
        let memory_stats = self.system_monitor.memory.get_stats();
        let process_memory_stats = self.system_monitor.memory.get_process_stats(pid);
        let mut memory = Memory {
            total: memory_stats.total,
            free: memory_stats.free,
            available: memory_stats.available,
            used: memory_stats.usage,
            used_percent: memory_stats.used_percent,
            process_used_percent: process_memory_stats.used_percent,
            cgroup: None,
        };

        // Get the cgroup memory information if running in a container environment.
        if self.is_running_in_container {
            memory.cgroup = self
                .system_monitor
                .memory
                .get_cgroup_stats(pid)
                .map(|stats| CgroupMemory {
                    limit: stats.limit,
                    usage: stats.usage,
                    used_percent: stats.used_percent,
                });
        }

        // Wait for getting the network data.
        let network_stats = self
            .system_monitor
            .network
            .clone()
            .get_stats()
            .await
            .ok_or_else(|| Error::Unknown("network stats collector stopped".to_string()))?;
        debug!(
            "network data: rx bandwidth {}/{} bps, tx bandwidth {}/{} bps",
            network_stats.rx_bandwidth.unwrap_or(0),
            network_stats.max_rx_bandwidth,
            network_stats.tx_bandwidth.unwrap_or(0),
            network_stats.max_tx_bandwidth
        );

        // Get the network information.
        let network = Network {
            idc: self.config.host.idc.clone(),
            location: self.config.host.location.clone(),
            max_rx_bandwidth: network_stats.max_rx_bandwidth,
            rx_bandwidth: network_stats.rx_bandwidth,
            max_tx_bandwidth: network_stats.max_tx_bandwidth,
            tx_bandwidth: network_stats.tx_bandwidth,
            ..Default::default()
        };

        // Get the disk information.
        let disk_stats = self
            .system_monitor
            .disk
            .get_stats(self.config.storage.dir.as_path())?;
        let process_disk_stats = self.system_monitor.disk.get_process_stats(pid).await;
        let mut disk = Disk {
            total: disk_stats.total,
            free: disk_stats.free,
            used: disk_stats.usage,
            used_percent: disk_stats.used_percent,
            write_bandwidth: process_disk_stats.write_bandwidth,
            read_bandwidth: process_disk_stats.read_bandwidth,
            cgroup: None,

            // TODO: Get the disk inodes information.
            inodes_total: 0,
            inodes_used: 0,
            inodes_free: 0,
            inodes_used_percent: 0.0,
        };

        // Get the cgroup disk information if running in a container environment.
        if self.is_running_in_container {
            disk.cgroup = self
                .system_monitor
                .disk
                .get_cgroup_stats(pid)
                .await
                .map(|stats| CgroupDisk {
                    read_bandwidth: stats.read_bandwidth,
                    write_bandwidth: stats.write_bandwidth,
                });
        }

        // Get the build information.
        let build = Build {
            git_version: CARGO_PKG_VERSION.to_string(),
            git_commit: Some(GIT_COMMIT_SHORT_HASH.to_string()),
            go_version: None,
            rust_version: Some(CARGO_PKG_RUSTC_VERSION.to_string()),
            platform: None,
        };

        // Struct the host information.
        let host = Host {
            id: self.host_id.to_string(),
            r#type: host_type as u32,
            hostname: self.config.host.hostname.clone(),
            ip: self.config.host.ip.unwrap().to_string(),
            port: self.config.upload.server.port as i32,
            download_port: self.config.upload.server.port as i32,
            os: env::consts::OS.to_string(),
            platform: env::consts::OS.to_string(),
            platform_family: env::consts::FAMILY.to_string(),
            platform_version: System::os_version().unwrap_or_default(),
            kernel_version: System::kernel_version().unwrap_or_default(),
            cpu: Some(cpu),
            memory: Some(memory),
            network: Some(network),
            disk: Some(disk),
            build: Some(build),
            scheduler_cluster_id: self.config.host.scheduler_cluster_id.unwrap_or_default(),
            disable_shared: self.should_disable_shared(),
            proxy_port: self.config.proxy.server.port as i32,
            name: INSTANCE_NAME.clone(),
        };

        Ok(AnnounceHostRequest {
            host: Some(host),
            interval: Some(
                prost_wkt_types::Duration::try_from(self.config.scheduler.announce_interval)
                    .or_err(ErrorType::ParseError)?,
            ),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dynconfig::Dynconfig;
    use bytesize::ByteSize;
    use std::net::{IpAddr, Ipv4Addr};
    use tempfile::tempdir;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;

    async fn build_announcer(
        config: Config,
        storage_dir: &std::path::Path,
    ) -> (SchedulerAnnouncer, Arc<Storage>) {
        let (health_reporter, health_service) = tonic_health::server::health_reporter();
        health_reporter
            .set_service_status("", tonic_health::ServingStatus::Serving)
            .await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(health_service)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });

        let dynconfig_path = storage_dir.join("dynconfig.yaml");
        std::fs::write(
            &dynconfig_path,
            format!("scheduler:\n  addrs:\n    - \"{addr}\"\n"),
        )
        .unwrap();

        let mut config = config;
        config.manager.addr = None;
        config.storage.dir = storage_dir.to_path_buf();
        let config = Arc::new(config);

        let shutdown = shutdown::Shutdown::new();
        let (shutdown_complete_tx, _shutdown_complete_rx) = mpsc::unbounded_channel();
        let dynconfig = Arc::new(
            Dynconfig::new(
                config.clone(),
                dynconfig_path,
                shutdown.clone(),
                shutdown_complete_tx.clone(),
            )
            .await
            .unwrap(),
        );
        let scheduler_client = Arc::new(
            SchedulerClient::new(config.clone(), dynconfig)
                .await
                .unwrap(),
        );
        let log_dir = storage_dir.join("log");
        std::fs::create_dir_all(&log_dir).unwrap();
        let storage = Arc::new(
            Storage::new(config.clone(), storage_dir, log_dir)
                .await
                .unwrap(),
        );
        let system_monitor = Arc::new(SystemMonitor::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            ByteSize::gb(1),
        ));

        let announcer = SchedulerAnnouncer {
            config,
            host_id: "host-0".to_string(),
            scheduler_client,
            system_monitor,
            storage: storage.clone(),
            is_running_in_container: false,
            shutdown,
            _shutdown_complete: shutdown_complete_tx,
        };
        (announcer, storage)
    }

    #[tokio::test]
    async fn should_disable_shared_honors_static_config() {
        let dir = tempdir().unwrap();
        let mut config = Config::default();
        config.upload.disable_shared = true;
        let (announcer, _storage) = build_announcer(config, dir.path()).await;
        assert!(announcer.should_disable_shared());
    }

    #[tokio::test]
    async fn should_disable_shared_follows_storage_io_errors() {
        let dir = tempdir().unwrap();
        let mut config = Config::default();
        config.upload.storage_error_threshold = 2;
        let (announcer, storage) = build_announcer(config, dir.path()).await;
        assert!(!announcer.should_disable_shared());

        storage.record_io_result::<()>(&Err(Error::IO(std::io::Error::other("eio"))));
        assert!(!announcer.should_disable_shared());

        storage.record_io_result::<()>(&Err(Error::IO(std::io::Error::other("eio"))));
        assert!(announcer.should_disable_shared());

        // Recovering storage re-enables sharing.
        storage.record_io_result(&Ok(()));
        assert!(!announcer.should_disable_shared());

        // Threshold 0 disables the IO-error trigger.
        let dir2 = tempdir().unwrap();
        let mut config = Config::default();
        config.upload.storage_error_threshold = 0;
        let (announcer, storage) = build_announcer(config, dir2.path()).await;
        for _ in 0..10 {
            storage.record_io_result::<()>(&Err(Error::IO(std::io::Error::other("eio"))));
        }
        assert!(!announcer.should_disable_shared());
    }

    #[tokio::test]
    async fn should_disable_shared_follows_sentinel_file() {
        let dir = tempdir().unwrap();
        let (announcer, _storage) = build_announcer(Config::default(), dir.path()).await;
        assert!(!announcer.should_disable_shared());

        // Default sentinel path is <storage.dir>/.disable_shared.
        let sentinel = dir.path().join(DEFAULT_DISABLE_SHARED_FILE_NAME);
        std::fs::write(&sentinel, b"").unwrap();
        assert!(announcer.should_disable_shared());

        std::fs::remove_file(&sentinel).unwrap();
        assert!(!announcer.should_disable_shared());
    }
}
