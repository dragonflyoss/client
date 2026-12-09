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

use crate::resource::{persistent_cache_task, persistent_task, task};
use chrono::DateTime;
use dragonfly_api::common::v2::{
    CacheTask, Host, Network, PersistentCacheTask, PersistentTask, Priority, Task, TaskType,
};
use dragonfly_api::dfdaemon::v2::{
    dfdaemon_upload_client::DfdaemonUploadClient as DfdaemonUploadGRPCClient,
    dfdaemon_upload_server::{DfdaemonUpload, DfdaemonUploadServer as DfdaemonUploadGRPCServer},
    DeleteCacheTaskRequest, DeleteImageRequest, DeleteImageResponse,
    DeletePersistentCacheTaskRequest, DeletePersistentTaskRequest, DeleteTaskRequest,
    DownloadCachePieceRequest, DownloadCachePieceResponse, DownloadCacheTaskRequest,
    DownloadCacheTaskResponse, DownloadPersistentCacheTaskRequest,
    DownloadPersistentCacheTaskResponse, DownloadPersistentTaskRequest,
    DownloadPersistentTaskResponse, DownloadTaskRequest, DownloadTaskResponse, Entry,
    ListTaskEntriesRequest, ListTaskEntriesResponse, StatCacheTaskRequest, StatLocalTaskRequest,
    StatLocalTaskResponse, StatPersistentCacheTaskRequest, StatPersistentTaskRequest,
    StatTaskRequest, StatTaskRequest as DfdaemonStatTaskRequest, SyncCachePiecesRequest,
    SyncCachePiecesResponse, SyncHostRequest, SyncPersistentCachePiecesRequest,
    SyncPersistentCachePiecesResponse, SyncPersistentPiecesRequest, SyncPersistentPiecesResponse,
    SyncPiecesRequest, SyncPiecesResponse, UpdatePersistentCacheTaskRequest,
    UpdatePersistentTaskRequest,
};
use dragonfly_api::errordetails::v2::Backend;
use dragonfly_client_backend::StatRequest;
use dragonfly_client_config::dfdaemon::Config;
use dragonfly_client_core::{
    error::{ErrorType, OrErr},
    Error as ClientError, Result as ClientResult,
};
use dragonfly_client_metric::{
    collect_delete_task_failure_metrics, collect_delete_task_started_metrics,
    collect_download_task_failure_metrics, collect_download_task_finished_metrics,
    collect_download_task_started_metrics, collect_list_task_entries_failure_metrics,
    collect_list_task_entries_started_metrics, collect_stat_local_task_failure_metrics,
    collect_stat_local_task_started_metrics, collect_stat_task_failure_metrics,
    collect_stat_task_started_metrics, collect_update_task_failure_metrics,
    collect_update_task_started_metrics,
};
use dragonfly_client_util::{
    digest::{is_blob_url, is_manifest_digest_url, verify_file_digest, Digest},
    http::{hashmap_to_headermap, headermap_to_hashmap, parse_range_header},
    id_generator::{
        repository_revision, ImageIDParameter, PersistentTaskIDParameter, TaskIDParameter,
    },
    ratelimiter::bbr::BBR,
    shutdown,
    sysinfo::SystemMonitor,
    types::redacted::{RedactedDownload, RedactedDownloadPersistentTaskRequest},
};
use futures::future::select_all;
use opentelemetry::Context;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::sync::mpsc::Sender;
use tokio::sync::{Barrier, Notify};
use tokio_stream::wrappers::ReceiverStream;
use tonic::service::interceptor::InterceptedService;
use tonic::{
    transport::{Channel, Server},
    Code, Request, Response, Status,
};
use tracing::{debug, error, info, instrument, Instrument, Span};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use url::Url;

use super::interceptor::{ExtractTracingInterceptor, InjectTracingInterceptor};
use super::middleware::rate_limit;

/// The interval for re-checking the interested pieces when none of them is in-flight,
/// since a piece whose download has not started has no notifier to subscribe to.
const DEFAULT_WAIT_FOR_PIECE_FINISHED_INTERVAL: Duration = Duration::from_millis(100);

/// The fallback interval for re-checking the interested pieces while waiting for the
/// in-flight piece completion notifications, guarding against the pieces that start
/// and finish between two subscription rounds without ever being subscribed.
const DEFAULT_WAIT_FOR_PIECE_FINISHED_FALLBACK_INTERVAL: Duration = Duration::from_secs(1);

/// gRPC server for upload operations.
pub struct DfdaemonUploadServer {
    /// Configuration of the dfdaemon.
    config: Arc<Config>,

    /// Address of the gRPC server.
    addr: SocketAddr,

    /// Task manager.
    task: Arc<task::Task>,

    /// Persistent task manager.
    persistent_task: Arc<persistent_task::PersistentTask>,

    /// The persistent cache task manager.
    persistent_cache_task: Arc<persistent_cache_task::PersistentCacheTask>,

    /// System interface for monitoring.
    system_monitor: Arc<SystemMonitor>,

    /// BBR rate limiter middleware for adaptive rate limiting based on system load.
    bbr: Option<Arc<BBR>>,

    /// Used to shutdown the grpc server.
    shutdown: shutdown::Shutdown,

    /// Used to notify the grpc server is shutdown.
    _shutdown_complete: mpsc::UnboundedSender<()>,
}

/// Dfdaemon upload server implements the grpc server of the upload.
impl DfdaemonUploadServer {
    /// Creates a new DfdaemonUploadServer.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: Arc<Config>,
        addr: SocketAddr,
        task: Arc<task::Task>,
        persistent_task: Arc<persistent_task::PersistentTask>,
        persistent_cache_task: Arc<persistent_cache_task::PersistentCacheTask>,
        system_monitor: Arc<SystemMonitor>,
        bbr: Option<Arc<BBR>>,
        shutdown: shutdown::Shutdown,
        shutdown_complete_tx: mpsc::UnboundedSender<()>,
    ) -> Self {
        Self {
            config,
            addr,
            task,
            persistent_task,
            persistent_cache_task,
            system_monitor,
            bbr,
            shutdown,
            _shutdown_complete: shutdown_complete_tx,
        }
    }

    /// Starts the upload server.
    pub async fn run(&mut self, grpc_server_started_barrier: Arc<Barrier>) -> ClientResult<()> {
        let service = DfdaemonUploadGRPCServer::with_interceptor(
            DfdaemonUploadServerHandler {
                config: self.config.clone(),
                socket_path: self.config.download.server.socket_path.clone(),
                task: self.task.clone(),
                persistent_task: self.persistent_task.clone(),
                persistent_cache_task: self.persistent_cache_task.clone(),
                system_monitor: self.system_monitor.clone(),
            },
            ExtractTracingInterceptor,
        );

        // Register the reflection service.
        let reflection = tonic_reflection::server::Builder::configure()
            .register_encoded_file_descriptor_set(dragonfly_api::FILE_DESCRIPTOR_SET)
            .build_v1()?;

        // Clone the shutdown channel.
        let mut shutdown = self.shutdown.clone();

        // Initialize health reporter.
        let (health_reporter, health_service) = tonic_health::server::health_reporter();

        // Start upload grpc server.
        let mut server_builder = Server::builder();
        if let Ok(Some(server_tls_config)) =
            self.config.upload.server.load_server_tls_config().await
        {
            server_builder = server_builder.tls_config(server_tls_config)?;
        }

        let server = server_builder
            .max_frame_size(super::MAX_FRAME_SIZE)
            .tcp_keepalive(Some(super::TCP_KEEPALIVE))
            .http2_keepalive_interval(Some(super::HTTP2_KEEP_ALIVE_INTERVAL))
            .http2_keepalive_timeout(Some(super::HTTP2_KEEP_ALIVE_TIMEOUT))
            .add_service(reflection)
            .add_service(health_service)
            .add_service(rate_limit(
                service,
                self.config.upload.server.request_rate_limit,
                self.config.upload.server.request_buffer_size,
                self.bbr.clone(),
            ))
            .serve_with_shutdown(self.addr, async move {
                // When the grpc server is started, notify the barrier. If the shutdown signal is received
                // before barrier is waited successfully, the server will shutdown immediately.
                tokio::select! {
                    // Notify the upload grpc server is started.
                    _ = grpc_server_started_barrier.wait() => {
                        info!("upload server is ready to start");

                        health_reporter
                            .set_serving::<DfdaemonUploadGRPCServer<DfdaemonUploadServerHandler>>()
                            .await;

                        info!("upload server's health status set to serving");
                    }
                    // Wait for shutdown signal.
                    _ = shutdown.recv() => {
                        info!("upload grpc server stop to wait");
                    }
                }

                // Wait for the shutdown signal to shutdown the upload grpc server,
                // when server is started.
                let _ = shutdown.recv().await;
                info!("upload grpc server shutting down");
            });

        // Wait for the upload grpc server to shutdown.
        info!("upload server listening on {}", self.addr);
        Ok(server.await?)
    }
}

/// The handler of the dfdaemon upload grpc service.
pub struct DfdaemonUploadServerHandler {
    /// The configuration of the dfdaemon.
    config: Arc<Config>,

    /// The path of the unix domain socket.
    socket_path: PathBuf,

    /// The task manager.
    task: Arc<task::Task>,

    /// The persistent task manager.
    persistent_task: Arc<persistent_task::PersistentTask>,

    /// The persistent cache task manager.
    persistent_cache_task: Arc<persistent_cache_task::PersistentCacheTask>,

    /// System interface for monitoring.
    system_monitor: Arc<SystemMonitor>,
}

/// Dfdaemon upload server handler implements the dfdaemon upload grpc service.
#[async_trait::async_trait]
impl DfdaemonUpload for DfdaemonUploadServerHandler {
    /// The stream of the download task response.
    type DownloadTaskStream = ReceiverStream<Result<DownloadTaskResponse, Status>>;

    /// Downloads the task.
    #[instrument(
        skip_all,
        fields(host_id, task_id, peer_id, url, remote_ip, content_length)
    )]
    async fn download_task(
        &self,
        request: Request<DownloadTaskRequest>,
    ) -> Result<Response<Self::DownloadTaskStream>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Record the start time.
        let start_time = Instant::now();

        // Clone the request.
        let request = request.into_inner();

        // Check whether the download is empty.
        let mut download = request.download.ok_or_else(|| {
            error!("missing download");
            Status::invalid_argument("missing download")
        })?;
        download.concurrent_piece_count = Some(self.config.download.concurrent_piece_count);

        // Generate the task id.
        let task_id = self
            .task
            .id_generator
            .task_id(
                if let Some(content) = download.content_for_calculating_task_id.clone() {
                    TaskIDParameter::Content(content)
                } else if download.enable_task_id_based_blob_digest && is_blob_url(&download.url) {
                    TaskIDParameter::BlobDigestBased(download.url.clone())
                } else if download.enable_task_id_based_blob_digest
                    && is_manifest_digest_url(&download.url)
                {
                    TaskIDParameter::ManifestDigestBased(download.url.clone())
                } else {
                    TaskIDParameter::URLBased {
                        url: download.url.clone(),
                        piece_length: download.piece_length,
                        tag: download.tag.clone(),
                        application: download.application.clone(),
                        filtered_query_params: download.filtered_query_params.clone(),
                        revision: repository_revision(&download),
                    }
                },
            )
            .map_err(|e| {
                error!("generate task id: {}", e);
                Status::invalid_argument(e.to_string())
            })?;

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Generate the peer id.
        let peer_id = self.task.id_generator.peer_id();

        // Span record the host id, task id and peer id.
        Span::current().record("host_id", host_id.as_str());
        Span::current().record("task_id", task_id.as_str());
        Span::current().record("peer_id", peer_id.as_str());
        Span::current().record("url", download.url.clone());
        Span::current().record(
            "remote_ip",
            download.remote_ip.clone().unwrap_or_default().as_str(),
        );

        // Download task started.
        info!("download task started: {:?}", RedactedDownload(&download));
        let task = match self
            .task
            .download_started(task_id.as_str(), download.clone())
            .await
        {
            Err(ClientError::BackendError(err)) => {
                error!("download started failed by error: {}", err);
                self.task
                    .download_failed(task_id.as_str())
                    .await
                    .unwrap_or_else(|err| error!("download task failed: {}", err));

                match serde_json::to_vec::<Backend>(&Backend {
                    message: err.message.clone(),
                    header: headermap_to_hashmap(&err.header.clone().unwrap_or_default()),
                    status_code: err.status_code.map(|code| code.as_u16() as i32),
                }) {
                    Ok(json) => {
                        return Err(Status::with_details(
                            Code::Internal,
                            err.to_string(),
                            json.into(),
                        ));
                    }
                    Err(err) => {
                        error!("serialize error: {}", err);
                        return Err(Status::internal(err.to_string()));
                    }
                }
            }
            Err(err @ ClientError::ValidationError(_)) => {
                error!("download started failed by validation: {}", err);
                return Err(Status::invalid_argument(err.to_string()));
            }
            Err(err) => {
                error!("download started failed: {}", err);
                return Err(Status::internal(err.to_string()));
            }
            Ok(task) => {
                // Collect download task started metrics.
                collect_download_task_started_metrics(
                    download.r#type,
                    download.tag.clone().unwrap_or_default().as_str(),
                    download.application.clone().unwrap_or_default().as_str(),
                    download.priority.to_string().as_str(),
                );

                task
            }
        };
        Span::current().record("content_length", task.content_length().unwrap_or_default());

        // Update the actual content length, actual piece length and actual
        // piece count of the download.
        download.actual_content_length = task.content_length();
        download.actual_piece_length = task.piece_length();
        download.actual_piece_count = task.piece_count();

        // Download's range priority is higher than the request header's range.
        // If download protocol is http, use the range of the request header.
        // If download protocol is not http, use the range of the download.
        if download.range.is_none() {
            // Look up the range header directly instead of converting the whole
            // request header hashmap into a HeaderMap.
            let range_header = download
                .request_header
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(reqwest::header::RANGE.as_str()))
                .map(|(_, value)| value.as_str());

            download.range = match range_header {
                Some(range_header) => {
                    match parse_range_header(
                        range_header,
                        task.content_length().unwrap_or_default(),
                    ) {
                        Ok(range) => Some(range),
                        Err(err) => {
                            // Download task failed.
                            self.task
                                .download_failed(task_id.as_str())
                                .await
                                .unwrap_or_else(|err| error!("download task failed: {}", err));

                            // Collect download task failure metrics.
                            collect_download_task_failure_metrics(
                                download.r#type,
                                download.tag.clone().unwrap_or_default().as_str(),
                                download.application.clone().unwrap_or_default().as_str(),
                                download.priority.to_string().as_str(),
                            );

                            error!("get range failed: {}", err);
                            return Err(Status::failed_precondition(err.to_string()));
                        }
                    }
                }
                None => None,
            };
        }

        // Initialize stream channel.
        let download_clone = download.clone();
        let task_manager_clone = self.task.clone();
        let task_clone = task.clone();
        let (out_stream_tx, out_stream_rx) = mpsc::channel(super::DOWNLOAD_STREAM_BUFFER_SIZE);

        // Define the error handler to send the error to the stream.
        async fn handle_error(
            out_stream_tx: &Sender<Result<DownloadTaskResponse, Status>>,
            err: impl std::error::Error,
        ) {
            out_stream_tx
                .send(Err(Status::internal(err.to_string())))
                .await
                .unwrap_or_else(|err| error!("send download progress error: {:?}", err));
        }

        // Define the backend error handler to send the error to the stream.
        async fn handle_backend_error(
            out_stream_tx: &Sender<Result<DownloadTaskResponse, Status>>,
            err: Status,
        ) {
            out_stream_tx
                .send(Err(err))
                .await
                .unwrap_or_else(|err| error!("send download progress error: {:?}", err));
        }

        tokio::spawn(
            async move {
                match task_manager_clone
                    .download_with_scheduler(
                        &task_clone,
                        host_id.as_str(),
                        peer_id.as_str(),
                        download_clone.clone(),
                        out_stream_tx.clone(),
                    )
                    .await
                {
                    Ok(_) => {
                        // Collect download task finished metrics.
                        collect_download_task_finished_metrics(
                            download_clone.r#type,
                            download_clone.tag.clone().unwrap_or_default().as_str(),
                            download_clone
                                .application
                                .clone()
                                .unwrap_or_default()
                                .as_str(),
                            download_clone.priority.to_string().as_str(),
                            task_clone.content_length().unwrap_or_default(),
                            download_clone.range,
                            start_time.elapsed(),
                        );

                        // Download task succeeded.
                        debug!("download task succeeded");
                        if let Err(err) =
                            task_manager_clone.download_finished(task_clone.id.as_str())
                        {
                            error!("download task finished: {}", err);
                            handle_error(&out_stream_tx, err).await;
                            return;
                        }

                        if download_clone.range.is_none() {
                            if let Some(output_path) = &download_clone.output_path {
                                if !download_clone.force_hard_link {
                                    let output_path = Path::new(output_path.as_str());
                                    if output_path.exists() {
                                        match task_manager_clone
                                            .is_same_dev_inode(task_clone.id.as_str(), output_path)
                                            .await
                                        {
                                            Ok(true) => {}
                                            Ok(false) => {
                                                if download_clone.overwrite {
                                                    if let Err(err) = task_manager_clone
                                                        .copy_task(
                                                            task_clone.id.as_str(),
                                                            output_path,
                                                        )
                                                        .await
                                                    {
                                                        error!("copy task: {}", err);
                                                        handle_error(&out_stream_tx, err).await;
                                                        return;
                                                    };

                                                    return;
                                                }

                                                error!(
                                                    "output path {} is already exists",
                                                    output_path.display()
                                                );

                                                handle_error(
                                                    &out_stream_tx,
                                                    Status::internal(format!(
                                                        "output path {} is already exists",
                                                        output_path.display()
                                                    )),
                                                )
                                                .await;
                                            }
                                            Err(err) => {
                                                error!("check output path: {}", err);
                                                handle_error(&out_stream_tx, err).await;
                                            }
                                        }

                                        return;
                                    }

                                    if let Err(err) = task_manager_clone
                                        .copy_task(task_clone.id.as_str(), output_path)
                                        .await
                                    {
                                        error!("copy task: {}", err);
                                        handle_error(&out_stream_tx, err).await;
                                    }
                                }
                            }
                        }
                    }
                    Err(ClientError::BackendError(err)) => {
                        error!("download failed by error: {}", err);

                        // Collect download task failure metrics.
                        collect_download_task_failure_metrics(
                            download_clone.r#type,
                            download_clone.tag.clone().unwrap_or_default().as_str(),
                            download_clone
                                .application
                                .clone()
                                .unwrap_or_default()
                                .as_str(),
                            download_clone.priority.to_string().as_str(),
                        );

                        task_manager_clone
                            .download_failed(task_clone.id.as_str())
                            .await
                            .unwrap_or_else(|err| error!("download task failed: {}", err));

                        match serde_json::to_vec::<Backend>(&Backend {
                            message: err.message.clone(),
                            header: headermap_to_hashmap(&err.header.clone().unwrap_or_default()),
                            status_code: err.status_code.map(|code| code.as_u16() as i32),
                        }) {
                            Ok(json) => {
                                handle_backend_error(
                                    &out_stream_tx,
                                    Status::with_details(
                                        Code::Internal,
                                        err.to_string(),
                                        json.into(),
                                    ),
                                )
                                .await;
                            }
                            Err(err) => {
                                error!("serialize error: {}", err);
                                handle_error(&out_stream_tx, err).await;
                            }
                        }
                    }
                    Err(err) => {
                        error!("download failed: {}", err);

                        // Collect download task failure metrics.
                        collect_download_task_failure_metrics(
                            download_clone.r#type,
                            download_clone.tag.clone().unwrap_or_default().as_str(),
                            download_clone
                                .application
                                .clone()
                                .unwrap_or_default()
                                .as_str(),
                            download_clone.priority.to_string().as_str(),
                        );

                        // Download task failed.
                        task_manager_clone
                            .download_failed(task_clone.id.as_str())
                            .await
                            .unwrap_or_else(|err| error!("download task failed: {}", err));

                        handle_error(&out_stream_tx, err).await;
                    }
                }

                drop(out_stream_tx);
            }
            .in_current_span(),
        );

        // If prefetch flag is true, prefetch the full task.
        if download.prefetch {
            match self.task.prefetch_task_started(task_id.as_str()).await {
                Ok(_) => {
                    let socket_path = self.socket_path.clone();
                    let task_manager_clone = self.task.clone();
                    tokio::spawn(
                        async move {
                            if let Err(err) = super::prefetch_task(
                                socket_path.clone(),
                                Request::new(DownloadTaskRequest {
                                    download: Some(download.clone()),
                                }),
                            )
                            .await
                            {
                                match task_manager_clone
                                    .prefetch_task_failed(task_id.clone().as_str())
                                    .await
                                {
                                    Ok(_) => {
                                        error!("prefetch task failed: {}", err);
                                    }
                                    Err(err) => {
                                        error!(
                                            "prefetch succeeded, but failed to update metadata: {}",
                                            err
                                        );
                                    }
                                }
                            }
                        }
                        .in_current_span(),
                    );
                }
                // If the task is already prefetched, ignore the error.
                Err(err @ ClientError::InvalidState(_)) => {
                    debug!("task is already prefetched: {}", err)
                }
                Err(err) => {
                    error!("prefetch task started: {}", err);
                }
            }
        }

        Ok(Response::new(ReceiverStream::new(out_stream_rx)))
    }

    /// Stats the task metadata.
    #[instrument(skip_all, fields(host_id, task_id, remote_ip))]
    async fn stat_task(&self, request: Request<StatTaskRequest>) -> Result<Response<Task>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Get the task id from the request.
        let task_id = request.task_id;

        // Span record the host id and task id.
        Span::current().record("host_id", host_id.as_str());
        Span::current().record("task_id", task_id.as_str());
        Span::current().record(
            "remote_ip",
            request.remote_ip.clone().unwrap_or_default().as_str(),
        );
        info!("stat task in upload server");

        // Collect the stat task metrics.
        collect_stat_task_started_metrics(TaskType::Standard as i32);
        match self.task.stat(task_id.as_str(), host_id.as_str()).await {
            Ok(task) => Ok(Response::new(task)),
            Err(err) => {
                // Collect the stat task failure metrics.
                collect_stat_task_failure_metrics(TaskType::Standard as i32);

                // Log the error with detailed context.
                error!("stat task failed: {}", err);

                // Map the error to an appropriate gRPC status.
                Err(match err {
                    ClientError::TaskNotFound(id) => {
                        Status::not_found(format!("task not found: {id}"))
                    }
                    _ => Status::internal(err.to_string()),
                })
            }
        }
    }

    /// Stats the local task metadata.
    #[instrument(skip_all, fields(task_id, remote_ip))]
    async fn stat_local_task(
        &self,
        request: Request<StatLocalTaskRequest>,
    ) -> Result<Response<StatLocalTaskResponse>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Get the task id from the request.
        let task_id = request.task_id;

        // Span record the task id.
        Span::current().record("task_id", task_id.as_str());
        Span::current().record(
            "remote_ip",
            request.remote_ip.clone().unwrap_or_default().as_str(),
        );
        info!("stat local task in upload server");

        // Collect the local stat task metrics.
        collect_stat_local_task_started_metrics(TaskType::Standard as i32);
        match self.task.stat_local(task_id.as_str()).await {
            Ok(response) => Ok(Response::new(response)),
            Err(err) => {
                // Collect the local stat task failure metrics.
                collect_stat_local_task_failure_metrics(TaskType::Standard as i32);

                // Log the error with detailed context.
                error!("stat local task failed: {}", err);

                // Map the error to an appropriate gRPC status.
                Err(match err {
                    ClientError::TaskNotFound(id) => {
                        Status::not_found(format!("local task not found: {id}"))
                    }
                    _ => Status::internal(err.to_string()),
                })
            }
        }
    }

    /// List task entries in the task.
    #[instrument(skip_all, fields(task_id, url, remote_ip))]
    async fn list_task_entries(
        &self,
        request: Request<ListTaskEntriesRequest>,
    ) -> Result<Response<ListTaskEntriesResponse>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Span record the task id and url.
        Span::current().record("task_id", request.task_id.as_str());
        Span::current().record("url", request.url.as_str());
        Span::current().record(
            "remote_ip",
            request.remote_ip.clone().unwrap_or_default().as_str(),
        );
        info!("list tasks in upload server");

        // Collect the list tasks started metrics.
        collect_list_task_entries_started_metrics(TaskType::Standard as i32);

        // Build the backend.
        let backend = self
            .task
            .backend_factory
            .build(request.url.as_str())
            .map_err(|err| {
                // Collect the list tasks failure metrics.
                collect_list_task_entries_failure_metrics(TaskType::Standard as i32);

                error!("build backend: {}", err);
                Status::internal(err.to_string())
            })?;

        // Head the task entries.
        let response = backend
            .stat(StatRequest {
                task_id: request.task_id.clone(),
                url: request.url.clone(),
                http_header: Some(hashmap_to_headermap(&request.request_header).map_err(
                    |err| {
                        error!("parse request header: {}", err);
                        Status::internal(err.to_string())
                    },
                )?),
                timeout: self.config.download.piece_timeout,
                client_cert: None,
                object_storage: request.object_storage.clone(),
                hdfs: request.hdfs.clone(),
                hugging_face: request.hugging_face.clone(),
                model_scope: request.model_scope.clone(),
                open_csg: request.open_csg.clone(),
            })
            .await
            .map_err(|err| {
                // Collect the list tasks failure metrics.
                collect_list_task_entries_failure_metrics(TaskType::Standard as i32);

                error!("list task entries: {}", err);
                Status::internal(err.to_string())
            })?;

        Ok(Response::new(ListTaskEntriesResponse {
            content_length: response.content_length.unwrap_or_default(),
            response_header: headermap_to_hashmap(&response.http_header.unwrap_or_default()),
            status_code: response.http_status_code.map(|code| code.as_u16().into()),
            entries: response
                .entries
                .into_iter()
                .map(|dir_entry| Entry {
                    url: dir_entry.url,
                    content_length: dir_entry.content_length as u64,
                    is_dir: dir_entry.is_dir,
                })
                .collect(),
        }))
    }

    /// Deletes the task's content and metadata from local storage, and removes
    /// the associated peer metadata from the scheduler.
    #[instrument(skip_all, fields(host_id, task_id, remote_ip))]
    async fn delete_task(
        &self,
        request: Request<DeleteTaskRequest>,
    ) -> Result<Response<()>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Get the task id from the request.
        let task_id = request.task_id;

        // Span record the host id and task id.
        Span::current().record("host_id", host_id.as_str());
        Span::current().record("task_id", task_id.as_str());
        Span::current().record(
            "remote_ip",
            request.remote_ip.clone().unwrap_or_default().as_str(),
        );
        info!("delete task in upload server");

        // Collect the delete task started metrics.
        collect_delete_task_started_metrics(TaskType::Standard as i32);

        // Delete the task from the scheduler.
        self.task
            .delete(task_id.as_str(), host_id.as_str())
            .await
            .map_err(|err| {
                // Collect the delete task failure metrics.
                collect_delete_task_failure_metrics(TaskType::Standard as i32);

                error!("delete task: {}", err);
                match err {
                    ClientError::TaskNotFound(id) => {
                        Status::not_found(format!("task not found: {id}"))
                    }
                    _ => Status::internal(err.to_string()),
                }
            })?;

        Ok(Response::new(()))
    }

    /// Deletes the tasks of the image which are not referenced by other images in
    /// the peer, and returns the deleted and retained task ids.
    #[instrument(skip_all, fields(host_id, image_id, remote_ip))]
    async fn delete_image(
        &self,
        request: Request<DeleteImageRequest>,
    ) -> Result<Response<DeleteImageResponse>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Generate the image id by the manifest url.
        let image_id = self
            .task
            .id_generator
            .image_id(ImageIDParameter::ManifestURLBased(request.url.clone()))
            .map_err(|e| {
                error!("generate image id: {}", e);
                Status::invalid_argument(e.to_string())
            })?;

        // Span record the host id, image id and remote ip.
        Span::current().record("host_id", host_id.as_str());
        Span::current().record("image_id", image_id.as_str());
        Span::current().record(
            "remote_ip",
            request.remote_ip.clone().unwrap_or_default().as_str(),
        );

        // Delete all the platforms of the image if the platform is not specified or empty.
        let platform = request
            .platform
            .as_deref()
            .filter(|platform| !platform.is_empty());
        info!(
            "delete image {} {:?} in upload server",
            request.url, platform
        );

        // Delete the image from the local storage.
        let response = self
            .task
            .delete_image(&image_id, platform, host_id.as_str())
            .await
            .map_err(|err| {
                error!("delete image: {}", err);
                Status::internal(err.to_string())
            })?;

        Ok(Response::new(response))
    }

    /// The stream of the sync pieces response.
    type SyncPiecesStream = ReceiverStream<Result<SyncPiecesResponse, Status>>;

    /// Sync pieces provides the piece metadata for parent. If the per-piece collection timeout is exceeded,
    /// the stream will be closed.
    #[instrument(skip_all, fields(host_id, remote_host_id, task_id))]
    async fn sync_pieces(
        &self,
        request: Request<SyncPiecesRequest>,
    ) -> Result<Response<Self::SyncPiecesStream>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Get the remote host id from the request.
        let remote_host_id = request.host_id;

        // Get the task id from tae request.
        let task_id = request.task_id;

        // Span record the host id and task id.
        Span::current().record("host_id", host_id.clone());
        Span::current().record("remote_host_id", remote_host_id.as_str());
        Span::current().record("task_id", task_id.clone());
        debug!("sync pieces in upload server");

        // Get the interested piece numbers from the request.
        let mut interested_piece_numbers = request.interested_piece_numbers.clone();

        // Clone the task.
        let task_manager = self.task.clone();

        // Get the download server info from the config.
        let download_ip = self.config.host.ip.unwrap().to_string();
        let download_tcp_port = self.config.storage.server.tcp_port;
        let download_quic_port = self.config.storage.server.quic_port;

        // Initialize stream channel.
        let (out_stream_tx, out_stream_rx) = mpsc::channel(128);
        tokio::spawn(
            async move {
                loop {
                    // Stop syncing as soon as the client has dropped the stream,
                    // otherwise this task would keep polling the storage forever.
                    if out_stream_tx.is_closed() {
                        debug!("sync pieces stream closed by client");
                        return;
                    }

                    // Subscribe to the completion of the in-flight interested pieces
                    // before checking the local storage.
                    let notifiers: Vec<(u32, Arc<Notify>)> = interested_piece_numbers
                        .iter()
                        .filter_map(|number| {
                            task_manager
                                .piece
                                .in_flight_notifier(
                                    task_manager.piece.id(task_id.as_str(), *number).as_str(),
                                )
                                .map(|notifier| (*number, notifier))
                        })
                        .collect();

                    let mut notifieds: Vec<(u32, _)> = notifiers
                        .iter()
                        .map(|(number, notifier)| {
                            let mut notified = Box::pin(notifier.notified());
                            notified.as_mut().enable();
                            (*number, notified)
                        })
                        .collect();

                    // Re-read the task on every iteration, so that a task which failed,
                    // finished or was deleted after the stream started is observed.
                    let task = match task_manager.get(task_id.as_str()) {
                        Ok(Some(task)) => {
                            if task.is_failed() {
                                error!("get task {} failed", task_id);
                                out_stream_tx
                                    .send_timeout(
                                        Err(Status::internal(format!("task {task_id} failed"))),
                                        super::REQUEST_TIMEOUT,
                                    )
                                    .await
                                    .unwrap_or_else(|err| {
                                        error!("send task {} failed to stream: {}", task_id, err);
                                    });

                                return;
                            }

                            task
                        }
                        Ok(None) => {
                            error!("get task {} not found", task_id);
                            out_stream_tx
                                .send_timeout(
                                    Err(Status::internal(format!("task {task_id} not found"))),
                                    super::REQUEST_TIMEOUT,
                                )
                                .await
                                .unwrap_or_else(|err| {
                                    error!("send task {} not found to stream: {}", task_id, err);
                                });

                            return;
                        }
                        Err(err) => {
                            error!("get task {}: {}", task_id, err);
                            out_stream_tx
                                .send_timeout(
                                    Err(Status::internal(err.to_string())),
                                    super::REQUEST_TIMEOUT,
                                )
                                .await
                                .unwrap_or_else(|err| {
                                    error!("send task {} to stream: {}", task_id, err);
                                });

                            return;
                        }
                    };

                    let mut finished_piece_numbers = Vec::new();
                    for interested_piece_number in interested_piece_numbers.iter() {
                        let piece = match task_manager.piece.get(
                            task_manager
                                .piece
                                .id(task_id.as_str(), *interested_piece_number)
                                .as_str(),
                        ) {
                            Ok(Some(piece)) => piece,
                            Ok(None) => continue,
                            Err(err) => {
                                error!(
                                    "send piece metadata {}-{}: {}",
                                    task_id, interested_piece_number, err
                                );
                                out_stream_tx
                                    .send_timeout(
                                        Err(Status::internal(err.to_string())),
                                        super::REQUEST_TIMEOUT,
                                    )
                                    .await
                                    .unwrap_or_else(|err| {
                                        error!(
                                            "send piece metadata {}-{} to stream: {}",
                                            task_id, interested_piece_number, err
                                        );
                                    });

                                drop(out_stream_tx);
                                return;
                            }
                        };

                        // Send the piece metadata to the stream.
                        if piece.is_finished() {
                            if let Err(err) = out_stream_tx
                                .send_timeout(
                                    Ok(SyncPiecesResponse {
                                        number: piece.number,
                                        offset: piece.offset,
                                        length: piece.length,
                                        ip: download_ip.clone(),
                                        tcp_port: Some(download_tcp_port as i32),
                                        quic_port: Some(download_quic_port as i32),
                                    }),
                                    super::REQUEST_TIMEOUT,
                                )
                                .await
                            {
                                error!(
                                    "send piece metadata {}-{} to stream: {}",
                                    task_id, interested_piece_number, err
                                );

                                drop(out_stream_tx);
                                return;
                            };

                            // Add the finished piece number to the finished piece numbers.
                            finished_piece_numbers.push(piece.number);
                            continue;
                        }
                    }

                    // If task is finished, no need to wait for downloads piece.
                    if task.is_finished() {
                        info!("all existing pieces have been sent");
                        drop(out_stream_tx);
                        return;
                    }

                    // Remove the finished piece numbers from the interested piece numbers.
                    interested_piece_numbers
                        .retain(|number| !finished_piece_numbers.contains(number));

                    // If all the interested pieces are finished, return.
                    if interested_piece_numbers.is_empty() {
                        info!("all interested pieces have been finished");
                        drop(out_stream_tx);
                        return;
                    }

                    // Keep only the subscriptions of the remaining interested pieces.
                    notifieds.retain(|(number, _)| interested_piece_numbers.contains(number));

                    // Wait for any of the in-flight pieces to complete, or fall back
                    // to the interval for the pieces whose download has not started.
                    // Stop waiting as soon as the client drops the stream.
                    if notifieds.is_empty() {
                        tokio::select! {
                            biased;
                            _ = out_stream_tx.closed() => {
                                debug!("sync pieces stream closed by client");
                                return;
                            }
                            _ = tokio::time::sleep(DEFAULT_WAIT_FOR_PIECE_FINISHED_INTERVAL) => {}
                        }
                    } else {
                        tokio::select! {
                            biased;
                            _ = out_stream_tx.closed() => {
                                debug!("sync pieces stream closed by client");
                                return;
                            }
                            _ = select_all(notifieds.iter_mut().map(|(_, notified)| notified)) => {}
                            _ = tokio::time::sleep(DEFAULT_WAIT_FOR_PIECE_FINISHED_FALLBACK_INTERVAL) => {}
                        }
                    }
                }
            }
            .in_current_span(),
        );

        Ok(Response::new(ReceiverStream::new(out_stream_rx)))
    }

    /// The stream of the sync host response.
    type SyncHostStream = ReceiverStream<Result<Host, Status>>;

    /// Sync the host information.
    #[instrument(skip_all)]
    async fn sync_host(
        &self,
        request: Request<SyncHostRequest>,
    ) -> Result<Response<Self::SyncHostStream>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Get the remote host id from the request.
        let remote_host_id = request.host_id;

        // Get the remote peer id from the request;
        let remote_peer_id = request.peer_id;

        // Span record the host id and task id.
        Span::current().record("host_id", host_id.clone());
        Span::current().record("remote_host_id", remote_host_id.as_str());
        Span::current().record("remote_peer_id", remote_peer_id.as_str());
        info!("sync host in upload server");

        // Clone the network monitor.
        let mut network = self.system_monitor.network.clone();

        // Initialize stream channel.
        let (out_stream_tx, out_stream_rx) = mpsc::channel(128);
        tokio::spawn(
            async move {
                // Start the host info update loop.
                loop {
                    // Wait for the next network stats.
                    let Some(network_stats) = network.get_stats().await else {
                        return;
                    };

                    debug!(
                        "network data: rx bandwidth {}/{} bps, tx bandwidth {}/{} bps",
                        network_stats.rx_bandwidth.unwrap_or(0),
                        network_stats.max_rx_bandwidth,
                        network_stats.tx_bandwidth.unwrap_or(0),
                        network_stats.max_tx_bandwidth
                    );

                    // Send host info.
                    if let Err(err) = out_stream_tx
                        .send(Ok(Host {
                            network: Some(Network {
                                max_rx_bandwidth: network_stats.max_rx_bandwidth,
                                rx_bandwidth: network_stats.rx_bandwidth,
                                max_tx_bandwidth: network_stats.max_tx_bandwidth,
                                tx_bandwidth: network_stats.tx_bandwidth,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }))
                        .await
                    {
                        debug!(
                            "connection broken from remote host {}, because {}",
                            remote_host_id, err
                        );

                        return;
                    };
                }
            }
            .in_current_span(),
        );

        Ok(Response::new(ReceiverStream::new(out_stream_rx)))
    }

    /// The stream of the download persistent task response.
    type DownloadPersistentTaskStream =
        ReceiverStream<Result<DownloadPersistentTaskResponse, Status>>;

    /// Downloads the persistent task for downloading by user.
    /// Note: This request include object storage credentials and should be used
    /// for downloading from object storage and peers.
    #[instrument(skip_all, fields(host_id, task_id, peer_id, remote_ip, content_length))]
    async fn download_persistent_task(
        &self,
        request: Request<DownloadPersistentTaskRequest>,
    ) -> Result<Response<Self::DownloadPersistentTaskStream>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Record the start time.
        let start_time = Instant::now();

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Generate the peer id.
        let peer_id = self.task.id_generator.peer_id();

        // Generate the task type and task priority.
        let task_type = TaskType::Persistent as i32;
        let task_priority = Priority::Level0 as i32;

        // Get the object storage from the request.
        let object_storage = request.object_storage.clone().ok_or_else(|| {
            error!("missing object storage");
            Status::invalid_argument("missing object storage")
        })?;

        // Generate the task id.
        let task_id = self
            .task
            .id_generator
            .persistent_task_id(PersistentTaskIDParameter::FileContentBased {
                url: request.url.clone(),
                region: object_storage.region.ok_or_else(|| {
                    error!("missing object storage region");
                    Status::invalid_argument("missing object storage region")
                })?,
                endpoint: object_storage.endpoint.ok_or_else(|| {
                    error!("missing object storage endpoint");
                    Status::invalid_argument("missing object storage endpoint")
                })?,
            })
            .map_err(|err| {
                error!("generate persistent task id: {}", err);
                Status::invalid_argument(err.to_string())
            })?;

        // Span record the host id, task id and peer id.
        Span::current().record("host_id", host_id.as_str());
        Span::current().record("task_id", task_id.as_str());
        Span::current().record("peer_id", peer_id.as_str());
        Span::current().record(
            "remote_ip",
            request.remote_ip.clone().unwrap_or_default().as_str(),
        );

        // Check whether the persistent task already exists in the storage.
        let response = match self.persistent_task.stat(&task_id, &host_id).await {
            Ok(response) => response,
            Err(ClientError::TonicStatus(status)) if status.code() == tonic::Code::NotFound => {
                error!("persistent task not found: {}", status);
                return Err(Status::not_found(status.to_string()));
            }
            Err(err) => {
                error!("check persistent task exists: {}", err);
                return Err(Status::internal(err.to_string()));
            }
        };

        // Convert prost_wkt_types::Duration to std::time::Duration.
        let ttl = response
            .ttl
            .ok_or(ClientError::InvalidParameter)
            .map_err(|_err| {
                error!("persistent task ttl is missing");
                Status::internal("persistent task ttl is missing")
            })?;

        let ttl = Duration::try_from(ttl)
            .or_err(ErrorType::ParseError)
            .map_err(|_err| {
                error!("invalid ttl: {}", ttl);
                Status::internal(format!("invalid ttl: {ttl}"))
            })?;

        // Convert prost_wkt_types::Timestamp to chrono::DateTime.
        let created_at = response
            .created_at
            .ok_or(ClientError::InvalidParameter)
            .map_err(|_err| {
                error!("persistent task created_at is missing");
                Status::internal("persistent task created_at is missing")
            })?;

        let created_at = DateTime::from_timestamp(created_at.seconds, created_at.nanos as u32)
            .ok_or(ClientError::InvalidParameter)
            .map_err(|_err| {
                error!("invalid created_at: {}", created_at);
                Status::internal(format!("invalid created_at: {created_at}"))
            })?;

        // Download task started.
        info!(
            "download persistent task started: {:?}",
            RedactedDownloadPersistentTaskRequest(&request)
        );
        let task = match self
            .persistent_task
            .download_started_for_replication(
                task_id.as_str(),
                response.content_length,
                ttl,
                created_at,
                request.clone(),
            )
            .await
        {
            Err(ClientError::BackendError(err)) => {
                error!("download persistent task started failed by error: {}", err);
                self.persistent_task
                    .download_failed(task_id.as_str())
                    .await
                    .unwrap_or_else(|err| error!("download persistent task failed: {}", err));

                match serde_json::to_vec::<Backend>(&Backend {
                    message: err.message.clone(),
                    header: headermap_to_hashmap(&err.header.clone().unwrap_or_default()),
                    status_code: err.status_code.map(|code| code.as_u16() as i32),
                }) {
                    Ok(json) => {
                        return Err(Status::with_details(
                            Code::Internal,
                            err.to_string(),
                            json.into(),
                        ));
                    }
                    Err(err) => {
                        error!("serialize error: {}", err);
                        return Err(Status::internal(err.to_string()));
                    }
                }
            }
            Err(err) => {
                error!("download persistent task started failed: {}", err);
                return Err(Status::internal(err.to_string()));
            }
            Ok(task) => {
                // Collect download persistent task started metrics.
                collect_download_task_started_metrics(
                    task_type,
                    "",
                    "",
                    task_priority.to_string().as_str(),
                );

                task
            }
        };
        Span::current().record("content_length", task.content_length());

        // Initialize stream channel.
        let request_clone = request.clone();
        let task_manager_clone = self.persistent_task.clone();
        let task_clone = task.clone();
        let (out_stream_tx, out_stream_rx) = mpsc::channel(super::DOWNLOAD_STREAM_BUFFER_SIZE);

        // Define the error handler to send the error to the stream.
        async fn handle_error(
            out_stream_tx: &Sender<Result<DownloadPersistentTaskResponse, Status>>,
            err: impl std::error::Error,
        ) {
            out_stream_tx
                .send(Err(Status::internal(err.to_string())))
                .await
                .unwrap_or_else(|err| error!("send download progress error: {:?}", err));
        }

        tokio::spawn(
            async move {
                match task_manager_clone
                    .download_for_replication(
                        &task_clone,
                        host_id.as_str(),
                        peer_id.as_str(),
                        request_clone.clone(),
                        out_stream_tx.clone(),
                    )
                    .await
                {
                    Ok(_) => {
                        // Collect download task finished metrics.
                        collect_download_task_finished_metrics(
                            task_type,
                            "",
                            "",
                            task_priority.to_string().as_str(),
                            task_clone.content_length(),
                            None,
                            start_time.elapsed(),
                        );

                        // Download persistent task succeeded.
                        debug!("download persistent task succeeded");
                        if let Err(err) =
                            task_manager_clone.download_finished(task_clone.id.as_str())
                        {
                            error!("download persistent task finished: {}", err);
                            handle_error(&out_stream_tx, err).await;
                            return;
                        }

                        if let Some(output_path) = &request_clone.output_path {
                            if !request_clone.force_hard_link {
                                let output_path = Path::new(output_path.as_str());
                                if output_path.exists() {
                                    match task_manager_clone
                                        .is_same_dev_inode(task_clone.id.as_str(), output_path)
                                        .await
                                    {
                                        Ok(true) => {}
                                        Ok(false) => {
                                            if request_clone.overwrite {
                                                if let Err(err) = task_manager_clone
                                                    .copy_task(task_clone.id.as_str(), output_path)
                                                    .await
                                                {
                                                    error!("copy task: {}", err);
                                                    handle_error(&out_stream_tx, err).await;
                                                    return;
                                                };

                                                return;
                                            }

                                            error!(
                                                "output path {} is already exists",
                                                output_path.display()
                                            );

                                            handle_error(
                                                &out_stream_tx,
                                                Status::internal(format!(
                                                    "output path {} is already exists",
                                                    output_path.display()
                                                )),
                                            )
                                            .await;
                                            return;
                                        }
                                        Err(err) => {
                                            error!("check output path: {}", err);
                                            handle_error(&out_stream_tx, err).await;
                                            return;
                                        }
                                    }
                                } else if let Err(err) = task_manager_clone
                                    .copy_task(task_clone.id.as_str(), output_path)
                                    .await
                                {
                                    error!("copy task: {}", err);
                                    handle_error(&out_stream_tx, err).await;
                                    return;
                                }
                            }

                            // Verify the file digest if it is provided.
                            if let Some(raw_digest) = &request_clone.digest {
                                let digest = match raw_digest.parse::<Digest>() {
                                    Ok(digest) => digest,
                                    Err(err) => {
                                        error!("parse digest: {}", err);
                                        handle_error(
                                            &out_stream_tx,
                                            Status::invalid_argument(format!(
                                                "invalid digest({raw_digest}): {err}"
                                            )),
                                        )
                                        .await;
                                        return;
                                    }
                                };

                                if let Err(err) =
                                    verify_file_digest(digest, Path::new(output_path.as_str()))
                                        .await
                                {
                                    error!("verify file digest: {}", err);
                                    handle_error(&out_stream_tx, err).await;
                                    return;
                                }
                            }
                        }
                    }
                    Err(err) => {
                        error!("download persistent task failed: {}", err);

                        // Collect download task failure metrics.
                        collect_download_task_failure_metrics(
                            task_type,
                            "",
                            "",
                            task_priority.to_string().as_str(),
                        );

                        // Download task failed.
                        task_manager_clone
                            .download_failed(task_clone.id.as_str())
                            .await
                            .unwrap_or_else(|err| {
                                error!("download persistent task failed: {}", err)
                            });

                        handle_error(&out_stream_tx, err).await;
                    }
                }

                drop(out_stream_tx);
            }
            .in_current_span(),
        );

        Ok(Response::new(ReceiverStream::new(out_stream_rx)))
    }

    /// Updates metadata of the persistent task.
    #[instrument(skip_all, fields(host_id, task_id, remote_ip))]
    async fn update_persistent_task(
        &self,
        request: Request<UpdatePersistentTaskRequest>,
    ) -> Result<Response<()>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Get the task id from the request.
        let task_id = request.task_id;

        // Span record the host id and task id.
        Span::current().record("host_id", host_id.as_str());
        Span::current().record("task_id", task_id.as_str());
        Span::current().record(
            "remote_ip",
            request.remote_ip.clone().unwrap_or_default().as_str(),
        );
        info!("update persistent task in upload server");

        // Collect the update task started metrics.
        collect_update_task_started_metrics(TaskType::Persistent as i32);

        if request.persistent {
            self.persistent_task
                .persist(task_id.as_str())
                .map_err(|err| {
                    // Collect the update task failure metrics.
                    collect_update_task_failure_metrics(TaskType::Persistent as i32);

                    error!("update persistent task: {}", err);
                    Status::internal(err.to_string())
                })?;
        }

        Ok(Response::new(()))
    }

    /// Stats the persistent task metadata.
    #[instrument(skip_all, fields(host_id, task_id, remote_ip))]
    async fn stat_persistent_task(
        &self,
        request: Request<StatPersistentTaskRequest>,
    ) -> Result<Response<PersistentTask>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Get the task id from the request.
        let task_id = request.task_id;

        // Span record the host id and task id.
        Span::current().record("host_id", host_id.as_str());
        Span::current().record("task_id", task_id.as_str());
        Span::current().record(
            "remote_ip",
            request.remote_ip.clone().unwrap_or_default().as_str(),
        );
        info!("stat persistent task in upload server");

        // Collect the stat task started metrics.
        collect_stat_task_started_metrics(TaskType::Persistent as i32);

        let task = self
            .persistent_task
            .stat(task_id.as_str(), host_id.as_str())
            .await
            .map_err(|err| {
                // Collect the stat task failure metrics.
                collect_stat_task_failure_metrics(TaskType::Persistent as i32);

                error!("stat persistent task: {}", err);
                Status::internal(err.to_string())
            })?;

        Ok(Response::new(task))
    }

    /// Deletes the persistent task.
    #[instrument(skip_all, fields(host_id, task_id, remote_ip))]
    async fn delete_persistent_task(
        &self,
        request: Request<DeletePersistentTaskRequest>,
    ) -> Result<Response<()>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Get the task id from the request.
        let task_id = request.task_id;

        // Span record the host id and task id.
        Span::current().record("host_id", host_id.as_str());
        Span::current().record("task_id", task_id.as_str());
        Span::current().record(
            "remote_ip",
            request.remote_ip.clone().unwrap_or_default().as_str(),
        );
        info!("delete persistent task in upload server");

        // Collect the delete task started metrics.
        collect_delete_task_started_metrics(TaskType::Persistent as i32);
        self.persistent_task.delete(task_id.as_str()).await;
        Ok(Response::new(()))
    }

    /// The stream of the sync pieces response.
    type SyncPersistentPiecesStream = ReceiverStream<Result<SyncPersistentPiecesResponse, Status>>;

    /// Sync perisstent pieces provides the persistent piece metadata for parent.
    #[instrument(skip_all, fields(host_id, remote_host_id, task_id))]
    async fn sync_persistent_pieces(
        &self,
        request: Request<SyncPersistentPiecesRequest>,
    ) -> Result<Response<Self::SyncPersistentPiecesStream>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Get the remote host id from the request.
        let remote_host_id = request.host_id;

        // Get the task id from tae request.
        let task_id = request.task_id;

        // Span record the host id and task id.
        Span::current().record("host_id", host_id.clone());
        Span::current().record("remote_host_id", remote_host_id.as_str());
        Span::current().record("task_id", task_id.clone());
        debug!("sync persistent pieces in upload server");

        // Get the interested piece numbers from the request.
        let mut interested_piece_numbers = request.interested_piece_numbers.clone();

        // Clone the persistent task.
        let persistent_task_manager = self.persistent_task.clone();

        // Get the download server info from the config.
        let download_ip = self.config.host.ip.unwrap().to_string();
        let download_tcp_port = self.config.storage.server.tcp_port;
        let download_quic_port = self.config.storage.server.quic_port;

        // Initialize stream channel.
        let (out_stream_tx, out_stream_rx) = mpsc::channel(128);
        tokio::spawn(
            async move {
                loop {
                    // Stop syncing as soon as the client has dropped the stream,
                    // otherwise this task would keep polling the storage forever.
                    if out_stream_tx.is_closed() {
                        debug!("sync persistent pieces stream closed by client");
                        return;
                    }

                    // Subscribe to the completion of the in-flight interested pieces
                    // before checking the local storage.
                    let notifiers: Vec<(u32, Arc<Notify>)> = interested_piece_numbers
                        .iter()
                        .filter_map(|number| {
                            persistent_task_manager
                                .piece
                                .in_flight_notifier(
                                    persistent_task_manager
                                        .piece
                                        .persistent_id(task_id.as_str(), *number)
                                        .as_str(),
                                )
                                .map(|notifier| (*number, notifier))
                        })
                        .collect();

                    let mut notifieds: Vec<(u32, _)> = notifiers
                        .iter()
                        .map(|(number, notifier)| {
                            let mut notified = Box::pin(notifier.notified());
                            notified.as_mut().enable();
                            (*number, notified)
                        })
                        .collect();

                    // Re-read the task on every iteration, so that a task which failed,
                    // finished or was deleted after the stream started is observed.
                    let task = match persistent_task_manager.get(task_id.as_str()) {
                        Ok(Some(task)) => {
                            if task.is_failed() {
                                error!("get persistent task {} failed", task_id);
                                out_stream_tx
                                    .send_timeout(
                                        Err(Status::internal(format!(
                                            "persistent task {task_id} failed"
                                        ))),
                                        super::REQUEST_TIMEOUT,
                                    )
                                    .await
                                    .unwrap_or_else(|err| {
                                        error!(
                                            "send persistent task {} failed to stream: {}",
                                            task_id, err
                                        );
                                    });

                                return;
                            }

                            task
                        }
                        Ok(None) => {
                            error!("get persistent task {} not found", task_id);
                            out_stream_tx
                                .send_timeout(
                                    Err(Status::internal(format!(
                                        "persistent task {task_id} not found"
                                    ))),
                                    super::REQUEST_TIMEOUT,
                                )
                                .await
                                .unwrap_or_else(|err| {
                                    error!(
                                        "send persistent task {} not found to stream: {}",
                                        task_id, err
                                    );
                                });

                            return;
                        }
                        Err(err) => {
                            error!("get persistent task {}: {}", task_id, err);
                            out_stream_tx
                                .send_timeout(
                                    Err(Status::internal(err.to_string())),
                                    super::REQUEST_TIMEOUT,
                                )
                                .await
                                .unwrap_or_else(|err| {
                                    error!("send persistent task {} to stream: {}", task_id, err);
                                });

                            return;
                        }
                    };

                    let mut finished_piece_numbers = Vec::new();
                    for interested_piece_number in interested_piece_numbers.iter() {
                        let piece = match persistent_task_manager.piece.get(
                            persistent_task_manager
                                .piece
                                .persistent_id(task_id.as_str(), *interested_piece_number)
                                .as_str(),
                        ) {
                            Ok(Some(piece)) => piece,
                            Ok(None) => continue,
                            Err(err) => {
                                error!(
                                    "send persistent piece metadata {}-{}: {}",
                                    task_id, interested_piece_number, err
                                );
                                out_stream_tx
                                    .send_timeout(
                                        Err(Status::internal(err.to_string())),
                                        super::REQUEST_TIMEOUT,
                                    )
                                    .await
                                    .unwrap_or_else(|err| {
                                        error!(
                                            "send persistent piece metadata {}-{} to stream: {}",
                                            task_id, interested_piece_number, err
                                        );
                                    });

                                drop(out_stream_tx);
                                return;
                            }
                        };

                        // Send the piece metadata to the stream.
                        if piece.is_finished() {
                            match out_stream_tx
                                .send_timeout(
                                    Ok(SyncPersistentPiecesResponse {
                                        number: piece.number,
                                        offset: piece.offset,
                                        length: piece.length,
                                        ip: download_ip.clone(),
                                        tcp_port: Some(download_tcp_port as i32),
                                        quic_port: Some(download_quic_port as i32),
                                    }),
                                    super::REQUEST_TIMEOUT,
                                )
                                .await
                            {
                                Ok(_) => {
                                    info!(
                                        "send persistent piece metadata {}-{}",
                                        task_id, piece.number
                                    );
                                }
                                Err(err) => {
                                    error!(
                                        "send persistent piece metadata {}-{} to stream: {}",
                                        task_id, interested_piece_number, err
                                    );

                                    drop(out_stream_tx);
                                    return;
                                }
                            }

                            // Add the finished piece number to the finished piece numbers.
                            finished_piece_numbers.push(piece.number);
                            continue;
                        }
                    }

                    // If task is finished, no need to wait for downloads piece.
                    if task.is_finished() {
                        info!("all existing pieces have been sent");
                        drop(out_stream_tx);
                        return;
                    }

                    // Remove the finished piece numbers from the interested piece numbers.
                    interested_piece_numbers
                        .retain(|number| !finished_piece_numbers.contains(number));

                    // If all the interested pieces are finished, return.
                    if interested_piece_numbers.is_empty() {
                        info!("all interested pieces have been finished");
                        drop(out_stream_tx);
                        return;
                    }

                    // Keep only the subscriptions of the remaining interested pieces.
                    notifieds.retain(|(number, _)| interested_piece_numbers.contains(number));

                    // Wait for any of the in-flight pieces to complete, or fall back
                    // to the interval for the pieces whose download has not started.
                    // Stop waiting as soon as the client drops the stream.
                    if notifieds.is_empty() {
                        tokio::select! {
                            biased;
                            _ = out_stream_tx.closed() => {
                                debug!("sync persistent pieces stream closed by client");
                                return;
                            }
                            _ = tokio::time::sleep(DEFAULT_WAIT_FOR_PIECE_FINISHED_INTERVAL) => {}
                        }
                    } else {
                        tokio::select! {
                            biased;
                            _ = out_stream_tx.closed() => {
                                debug!("sync persistent pieces stream closed by client");
                                return;
                            }
                            _ = select_all(notifieds.iter_mut().map(|(_, notified)| notified)) => {}
                            _ = tokio::time::sleep(DEFAULT_WAIT_FOR_PIECE_FINISHED_FALLBACK_INTERVAL) => {}
                        }
                    }
                }
            }
            .in_current_span(),
        );

        Ok(Response::new(ReceiverStream::new(out_stream_rx)))
    }

    /// Download persistent cache taskx stream is the stream of the download persistent cache task response.
    type DownloadPersistentCacheTaskStream =
        ReceiverStream<Result<DownloadPersistentCacheTaskResponse, Status>>;

    /// Downloads the persistent cache task.
    #[instrument(skip_all, fields(host_id, task_id, peer_id, remote_ip, content_length))]
    async fn download_persistent_cache_task(
        &self,
        request: Request<DownloadPersistentCacheTaskRequest>,
    ) -> Result<Response<Self::DownloadPersistentCacheTaskStream>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Record the start time.
        let start_time = Instant::now();

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Clone the task id.
        let task_id = request.task_id.clone();

        // Generate the peer id.
        let peer_id = self.task.id_generator.peer_id();

        // Generate the task type and task priority.
        let task_type = TaskType::PersistentCache as i32;
        let task_priority = Priority::Level0 as i32;

        // Span record the host id, task id and peer id.
        Span::current().record("host_id", host_id.as_str());
        Span::current().record("task_id", task_id.as_str());
        Span::current().record("peer_id", peer_id.as_str());
        Span::current().record(
            "remote_ip",
            request.remote_ip.clone().unwrap_or_default().as_str(),
        );

        // Download task started.
        info!("download persistent cache task started: {:?}", request);
        let task = match self
            .persistent_cache_task
            .download_started(task_id.as_str(), host_id.as_str(), request.clone())
            .await
        {
            Err(ClientError::BackendError(err)) => {
                error!(
                    "download persistent cache task started failed by error: {}",
                    err
                );
                self.persistent_cache_task
                    .download_failed(task_id.as_str())
                    .await
                    .unwrap_or_else(|err| error!("download persistent cache task failed: {}", err));

                match serde_json::to_vec::<Backend>(&Backend {
                    message: err.message.clone(),
                    header: headermap_to_hashmap(&err.header.clone().unwrap_or_default()),
                    status_code: err.status_code.map(|code| code.as_u16() as i32),
                }) {
                    Ok(json) => {
                        return Err(Status::with_details(
                            Code::Internal,
                            err.to_string(),
                            json.into(),
                        ));
                    }
                    Err(err) => {
                        error!("serialize error: {}", err);
                        return Err(Status::internal(err.to_string()));
                    }
                }
            }
            Err(err) => {
                error!("download persistent cache task started failed: {}", err);
                return Err(Status::internal(err.to_string()));
            }
            Ok(task) => {
                // Collect download persistent cache task started metrics.
                collect_download_task_started_metrics(
                    task_type,
                    request.tag.clone().unwrap_or_default().as_str(),
                    request.application.clone().unwrap_or_default().as_str(),
                    task_priority.to_string().as_str(),
                );

                task
            }
        };
        Span::current().record("content_length", task.content_length());

        // Initialize stream channel.
        let request_clone = request.clone();
        let task_manager_clone = self.persistent_cache_task.clone();
        let task_clone = task.clone();
        let (out_stream_tx, out_stream_rx) = mpsc::channel(super::DOWNLOAD_STREAM_BUFFER_SIZE);

        // Define the error handler to send the error to the stream.
        async fn handle_error(
            out_stream_tx: &Sender<Result<DownloadPersistentCacheTaskResponse, Status>>,
            err: impl std::error::Error,
        ) {
            out_stream_tx
                .send(Err(Status::internal(err.to_string())))
                .await
                .unwrap_or_else(|err| error!("send download progress error: {:?}", err));
        }

        tokio::spawn(
            async move {
                match task_manager_clone
                    .download(
                        &task_clone,
                        host_id.as_str(),
                        peer_id.as_str(),
                        request_clone.clone(),
                        out_stream_tx.clone(),
                    )
                    .await
                {
                    Ok(_) => {
                        // Collect download task finished metrics.
                        collect_download_task_finished_metrics(
                            task_type,
                            request_clone.tag.clone().unwrap_or_default().as_str(),
                            request_clone
                                .application
                                .clone()
                                .unwrap_or_default()
                                .as_str(),
                            task_priority.to_string().as_str(),
                            task_clone.content_length(),
                            None,
                            start_time.elapsed(),
                        );

                        // Download persistent cache task succeeded.
                        debug!("download persistent cache task succeeded");
                        if let Err(err) =
                            task_manager_clone.download_finished(task_clone.id.as_str())
                        {
                            error!("download persistent cache task finished: {}", err);
                            handle_error(&out_stream_tx, err).await;
                            return;
                        }

                        if let Some(output_path) = &request_clone.output_path {
                            if !request_clone.force_hard_link {
                                let output_path = Path::new(output_path.as_str());
                                if output_path.exists() {
                                    match task_manager_clone
                                        .is_same_dev_inode(task_clone.id.as_str(), output_path)
                                        .await
                                    {
                                        Ok(true) => {}
                                        Ok(false) => {
                                            if request_clone.overwrite {
                                                if let Err(err) = task_manager_clone
                                                    .copy_task(task_clone.id.as_str(), output_path)
                                                    .await
                                                {
                                                    error!("copy task: {}", err);
                                                    handle_error(&out_stream_tx, err).await;
                                                    return;
                                                };

                                                return;
                                            }

                                            error!(
                                                "output path {} is already exists",
                                                output_path.display()
                                            );

                                            handle_error(
                                                &out_stream_tx,
                                                Status::internal(format!(
                                                    "output path {} is already exists",
                                                    output_path.display()
                                                )),
                                            )
                                            .await;
                                        }
                                        Err(err) => {
                                            error!("check output path: {}", err);
                                            handle_error(&out_stream_tx, err).await;
                                        }
                                    }

                                    return;
                                }

                                if let Err(err) = task_manager_clone
                                    .copy_task(task_clone.id.as_str(), output_path)
                                    .await
                                {
                                    error!("copy task: {}", err);
                                    handle_error(&out_stream_tx, err).await;
                                }
                            }
                        }
                    }
                    Err(err) => {
                        error!("download persistent cache task failed: {}", err);

                        // Download task failed.
                        task_manager_clone
                            .download_failed(task_clone.id.as_str())
                            .await
                            .unwrap_or_else(|err| {
                                error!("download persistent cache task failed: {}", err)
                            });

                        // Collect download task failure metrics.
                        collect_download_task_failure_metrics(
                            task_type,
                            request.tag.clone().unwrap_or_default().as_str(),
                            request.application.clone().unwrap_or_default().as_str(),
                            task_priority.to_string().as_str(),
                        );

                        handle_error(&out_stream_tx, err).await;
                    }
                }

                drop(out_stream_tx);
            }
            .in_current_span(),
        );

        Ok(Response::new(ReceiverStream::new(out_stream_rx)))
    }

    /// Updates metadata of the persistent cache task.
    #[instrument(skip_all, fields(host_id, task_id, remote_ip))]
    async fn update_persistent_cache_task(
        &self,
        request: Request<UpdatePersistentCacheTaskRequest>,
    ) -> Result<Response<()>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Get the task id from the request.
        let task_id = request.task_id;

        // Span record the host id and task id.
        Span::current().record("host_id", host_id.as_str());
        Span::current().record("task_id", task_id.as_str());
        Span::current().record(
            "remote_ip",
            request.remote_ip.clone().unwrap_or_default().as_str(),
        );
        info!("update persistent cache task in upload server");

        // Collect the update task started metrics.
        collect_update_task_started_metrics(TaskType::PersistentCache as i32);

        if request.persistent {
            self.persistent_cache_task
                .persist(task_id.as_str())
                .map_err(|err| {
                    // Collect the update task failure metrics.
                    collect_update_task_failure_metrics(TaskType::PersistentCache as i32);

                    error!("update persistent cache task: {}", err);
                    Status::internal(err.to_string())
                })?;
        }

        Ok(Response::new(()))
    }

    /// Stats the persistent cache task.
    #[instrument(skip_all, fields(host_id, task_id, remote_ip))]
    async fn stat_persistent_cache_task(
        &self,
        request: Request<StatPersistentCacheTaskRequest>,
    ) -> Result<Response<PersistentCacheTask>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Get the task id from the request.
        let task_id = request.task_id;

        // Span record the host id and task id.
        Span::current().record("host_id", host_id.as_str());
        Span::current().record("task_id", task_id.as_str());
        Span::current().record(
            "remote_ip",
            request.remote_ip.clone().unwrap_or_default().as_str(),
        );
        info!("stat persistent cache task in upload server");

        // Collect the stat task started metrics.
        collect_stat_task_started_metrics(TaskType::PersistentCache as i32);

        let task = self
            .persistent_cache_task
            .stat(task_id.as_str(), host_id.as_str())
            .await
            .map_err(|err| {
                // Collect the stat task failure metrics.
                collect_stat_task_failure_metrics(TaskType::PersistentCache as i32);

                error!("stat persistent cache task: {}", err);
                Status::internal(err.to_string())
            })?;

        Ok(Response::new(task))
    }

    /// Deletes the persistent cache task.
    #[instrument(skip_all, fields(host_id, task_id, remote_ip))]
    async fn delete_persistent_cache_task(
        &self,
        request: Request<DeletePersistentCacheTaskRequest>,
    ) -> Result<Response<()>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Get the task id from the request.
        let task_id = request.task_id;

        // Span record the host id and task id.
        Span::current().record("host_id", host_id.as_str());
        Span::current().record("task_id", task_id.as_str());
        Span::current().record(
            "remote_ip",
            request.remote_ip.clone().unwrap_or_default().as_str(),
        );
        info!("delete persistent cache task in upload server");

        // Collect the delete task started metrics.
        collect_delete_task_started_metrics(TaskType::PersistentCache as i32);
        self.persistent_cache_task.delete(task_id.as_str()).await;
        Ok(Response::new(()))
    }

    /// The stream of the sync persistent cache pieces response.
    type SyncPersistentCachePiecesStream =
        ReceiverStream<Result<SyncPersistentCachePiecesResponse, Status>>;

    /// Sync persistent cache pieces provides the persistent cache piece metadata for parent.
    /// If the per-piece collection timeout is exceeded, the stream will be closed.
    #[instrument(skip_all, fields(host_id, remote_host_id, task_id))]
    async fn sync_persistent_cache_pieces(
        &self,
        request: Request<SyncPersistentCachePiecesRequest>,
    ) -> Result<Response<Self::SyncPersistentCachePiecesStream>, Status> {
        // If the parent context is set, use it as the parent context for the span.
        if let Some(parent_ctx) = request.extensions().get::<Context>() {
            let _ = Span::current().set_parent(parent_ctx.clone());
        };

        // Clone the request.
        let request = request.into_inner();

        // Generate the host id.
        let host_id = self.task.id_generator.host_id();

        // Get the remote host id from the request.
        let remote_host_id = request.host_id;

        // Get the task id from tae request.
        let task_id = request.task_id;

        // Span record the host id and task id.
        Span::current().record("host_id", host_id.clone());
        Span::current().record("remote_host_id", remote_host_id.as_str());
        Span::current().record("task_id", task_id.clone());
        debug!("sync persistent cache pieces in upload server");

        // Get the interested piece numbers from the request.
        let mut interested_piece_numbers = request.interested_piece_numbers.clone();

        // Clone the persistent cache task.
        let persistent_cache_task_manager = self.persistent_cache_task.clone();

        // Get the download server info from the config.
        let download_ip = self.config.host.ip.unwrap().to_string();
        let download_tcp_port = self.config.storage.server.tcp_port;
        let download_quic_port = self.config.storage.server.quic_port;

        // Initialize stream channel.
        let (out_stream_tx, out_stream_rx) = mpsc::channel(128);
        tokio::spawn(
            async move {
                loop {
                    // Stop syncing as soon as the client has dropped the stream,
                    // otherwise this task would keep polling the storage forever.
                    if out_stream_tx.is_closed() {
                        debug!("sync persistent cache pieces stream closed by client");
                        return;
                    }

                    // Subscribe to the completion of the in-flight interested pieces
                    // before checking the local storage.
                    let notifiers: Vec<(u32, Arc<Notify>)> = interested_piece_numbers
                        .iter()
                        .filter_map(|number| {
                            persistent_cache_task_manager
                                .piece
                                .in_flight_notifier(
                                    persistent_cache_task_manager
                                        .piece
                                        .persistent_cache_id(task_id.as_str(), *number)
                                        .as_str(),
                                )
                                .map(|notifier| (*number, notifier))
                        })
                        .collect();

                    let mut notifieds: Vec<(u32, _)> = notifiers
                        .iter()
                        .map(|(number, notifier)| {
                            let mut notified = Box::pin(notifier.notified());
                            notified.as_mut().enable();
                            (*number, notified)
                        })
                        .collect();

                    // Re-read the task on every iteration, so that a task which failed,
                    // finished or was deleted after the stream started is observed.
                    let task = match persistent_cache_task_manager.get(task_id.as_str()) {
                        Ok(Some(task)) => {
                            if task.is_failed() {
                                error!("get persistent cache task {} failed", task_id);
                                out_stream_tx
                                    .send_timeout(
                                        Err(Status::internal(format!(
                                            "persistent cache task {task_id} failed"
                                        ))),
                                        super::REQUEST_TIMEOUT,
                                    )
                                    .await
                                    .unwrap_or_else(|err| {
                                        error!(
                                            "send persistent cache task {} failed to stream: {}",
                                            task_id, err
                                        );
                                    });

                                return;
                            }

                            task
                        }
                        Ok(None) => {
                            error!("get persistent cache task {} not found", task_id);
                            out_stream_tx
                                .send_timeout(
                                    Err(Status::internal(format!(
                                        "persistent cache task {task_id} not found"
                                    ))),
                                    super::REQUEST_TIMEOUT,
                                )
                                .await
                                .unwrap_or_else(|err| {
                                    error!(
                                        "send persistent cache task {} not found to stream: {}",
                                        task_id, err
                                    );
                                });

                            return;
                        }
                        Err(err) => {
                            error!("get persistent cache task {}: {}", task_id, err);
                            out_stream_tx
                                .send_timeout(
                                    Err(Status::internal(err.to_string())),
                                    super::REQUEST_TIMEOUT,
                                )
                                .await
                                .unwrap_or_else(|err| {
                                    error!(
                                        "send persistent cache task {} to stream: {}",
                                        task_id, err
                                    );
                                });

                            return;
                        }
                    };

                    let mut finished_piece_numbers = Vec::new();
                    for interested_piece_number in interested_piece_numbers.iter() {
                        let piece = match persistent_cache_task_manager.piece.get(
                            persistent_cache_task_manager
                                .piece
                                .persistent_cache_id(task_id.as_str(), *interested_piece_number)
                                .as_str(),
                        ) {
                            Ok(Some(piece)) => piece,
                            Ok(None) => continue,
                            Err(err) => {
                                error!(
                                    "send persistent cache piece metadata {}-{}: {}",
                                    task_id, interested_piece_number, err
                                );
                                out_stream_tx
                                    .send_timeout(Err(Status::internal(err.to_string())), super::REQUEST_TIMEOUT)
                                    .await
                                    .unwrap_or_else(|err| {
                                        error!(
                                            "send persistent cache piece metadata {}-{} to stream: {}",
                                            task_id, interested_piece_number, err
                                        );
                                    });

                                drop(out_stream_tx);
                                return;
                            }
                        };

                        // Send the piece metadata to the stream.
                        if piece.is_finished() {
                            match out_stream_tx
                                .send_timeout(Ok(SyncPersistentCachePiecesResponse {
                                    number: piece.number,
                                    offset: piece.offset,
                                    length: piece.length,
                                    ip: download_ip.clone(),
                                    tcp_port: Some(download_tcp_port as i32),
                                    quic_port: Some(download_quic_port as i32),
                                }), super::REQUEST_TIMEOUT)
                                .await
                            {
                                Ok(_) => {
                                    info!("send persistent cache piece metadata {}-{}", task_id, piece.number);
                                }
                                Err(err) => {
                                    error!(
                                        "send persistent cache piece metadata {}-{} to stream: {}",
                                        task_id, interested_piece_number, err
                                    );

                                    drop(out_stream_tx);
                                    return;
                                }
                            }

                            // Add the finished piece number to the finished piece numbers.
                            finished_piece_numbers.push(piece.number);
                            continue;
                        }
                    }

                    // If task is finished, no need to wait for downloads piece.
                    if task.is_finished() {
                        info!("all existing pieces have been sent");
                        drop(out_stream_tx);
                        return;
                    }

                    // Remove the finished piece numbers from the interested piece numbers.
                    interested_piece_numbers
                        .retain(|number| !finished_piece_numbers.contains(number));

                    // If all the interested pieces are finished, return.
                    if interested_piece_numbers.is_empty() {
                        info!("all interested pieces have been finished");
                        drop(out_stream_tx);
                        return;
                    }

                    // Keep only the subscriptions of the remaining interested pieces.
                    notifieds.retain(|(number, _)| interested_piece_numbers.contains(number));

                    // Wait for any of the in-flight pieces to complete, or fall back
                    // to the interval for the pieces whose download has not started.
                    // Stop waiting as soon as the client drops the stream.
                    if notifieds.is_empty() {
                        tokio::select! {
                            biased;
                            _ = out_stream_tx.closed() => {
                                debug!("sync persistent cache pieces stream closed by client");
                                return;
                            }
                            _ = tokio::time::sleep(DEFAULT_WAIT_FOR_PIECE_FINISHED_INTERVAL) => {}
                        }
                    } else {
                        tokio::select! {
                            biased;
                            _ = out_stream_tx.closed() => {
                                debug!("sync persistent cache pieces stream closed by client");
                                return;
                            }
                            _ = select_all(notifieds.iter_mut().map(|(_, notified)| notified)) => {}
                            _ = tokio::time::sleep(DEFAULT_WAIT_FOR_PIECE_FINISHED_FALLBACK_INTERVAL) => {}
                        }
                    }
                }
            }
            .in_current_span(),
        );

        Ok(Response::new(ReceiverStream::new(out_stream_rx)))
    }

    /// The stream of the download cache task response.
    type DownloadCacheTaskStream = ReceiverStream<Result<DownloadCacheTaskResponse, Status>>;

    /// Downloads the cache task.
    #[instrument(
        skip_all,
        fields(host_id, task_id, peer_id, url, remote_ip, content_length)
    )]
    async fn download_cache_task(
        &self,
        _request: Request<DownloadCacheTaskRequest>,
    ) -> Result<Response<Self::DownloadCacheTaskStream>, Status> {
        Err(Status::unimplemented("download_cache_task"))
    }

    /// Stats the cache task metadata.
    #[instrument(skip_all, fields(host_id, task_id, remote_ip))]
    async fn stat_cache_task(
        &self,
        _request: Request<StatCacheTaskRequest>,
    ) -> Result<Response<CacheTask>, Status> {
        Err(Status::unimplemented("stat_cache_task"))
    }

    /// Deletes the cache task.
    #[instrument(skip_all, fields(host_id, task_id, remote_ip))]
    async fn delete_cache_task(
        &self,
        _request: Request<DeleteCacheTaskRequest>,
    ) -> Result<Response<()>, Status> {
        Err(Status::unimplemented("delete_cache_task"))
    }

    /// The stream of the sync cache pieces response.
    type SyncCachePiecesStream = ReceiverStream<Result<SyncCachePiecesResponse, Status>>;

    /// Sync cache pieces provides the cache piece metadata for parent.
    #[instrument(skip_all, fields(host_id, remote_host_id, task_id))]
    async fn sync_cache_pieces(
        &self,
        _request: Request<SyncCachePiecesRequest>,
    ) -> Result<Response<Self::SyncCachePiecesStream>, Status> {
        Err(Status::unimplemented("sync_cache_pieces"))
    }

    /// Downloads the cache piece content for parent.
    #[instrument(
        skip_all,
        fields(host_id, remote_host_id, task_id, piece_id, piece_length)
    )]
    async fn download_cache_piece(
        &self,
        _request: Request<DownloadCachePieceRequest>,
    ) -> Result<Response<DownloadCachePieceResponse>, Status> {
        Err(Status::unimplemented("download_cache_piece"))
    }
}

/// A wrapper of DfdaemonUploadGRPCClient.
#[derive(Clone)]
pub struct DfdaemonUploadClient {
    /// The grpc client of the dfdaemon upload.
    pub client: DfdaemonUploadGRPCClient<InterceptedService<Channel, InjectTracingInterceptor>>,
}

/// Dfdaemon upload client implements the dfdaemon upload grpc client.
impl DfdaemonUploadClient {
    /// Creates a new DfdaemonUploadClient.
    pub async fn new(
        config: Arc<Config>,
        addr: String,
        is_download_piece: bool,
    ) -> ClientResult<Self> {
        let domain_name = Url::parse(addr.as_str())?
            .host_str()
            .ok_or(ClientError::InvalidParameter)
            .inspect_err(|_err| {
                error!("invalid address: {}", addr);
            })?
            .to_string();

        // If it is download piece, use the download piece timeout, otherwise use the
        // default request timeout.
        let timeout = if is_download_piece {
            config.download.piece_timeout
        } else {
            super::REQUEST_TIMEOUT
        };

        let channel = match config
            .upload
            .client
            .load_client_tls_config(domain_name.as_str())
            .await?
        {
            Some(client_tls_config) => Channel::from_shared(addr.clone())
                .inspect_err(|err| {
                    error!("invalid address {}: {}", addr, err);
                })
                .or_err(ErrorType::ParseError)?
                .tls_config(client_tls_config)?
                .buffer_size(super::BUFFER_SIZE)
                .connect_timeout(super::CONNECT_TIMEOUT)
                .timeout(timeout)
                .tcp_keepalive(Some(super::TCP_KEEPALIVE))
                .http2_keep_alive_interval(super::HTTP2_KEEP_ALIVE_INTERVAL)
                .keep_alive_timeout(super::HTTP2_KEEP_ALIVE_TIMEOUT)
                .connect()
                .await
                .inspect_err(|err| {
                    error!("connect to {} failed: {}", addr, err);
                })
                .or_err(ErrorType::ConnectError)?,
            None => Channel::from_shared(addr.clone())
                .inspect_err(|err| {
                    error!("invalid address {}: {}", addr, err);
                })
                .or_err(ErrorType::ParseError)?
                .buffer_size(super::BUFFER_SIZE)
                .connect_timeout(super::CONNECT_TIMEOUT)
                .timeout(timeout)
                .tcp_keepalive(Some(super::TCP_KEEPALIVE))
                .http2_keep_alive_interval(super::HTTP2_KEEP_ALIVE_INTERVAL)
                .keep_alive_timeout(super::HTTP2_KEEP_ALIVE_TIMEOUT)
                .connect()
                .await
                .inspect_err(|err| {
                    error!("connect to {} failed: {}", addr, err);
                })
                .or_err(ErrorType::ConnectError)?,
        };

        let client = DfdaemonUploadGRPCClient::with_interceptor(channel, InjectTracingInterceptor)
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX);
        Ok(Self { client })
    }

    /// Downloads the task.
    #[instrument(skip_all)]
    pub async fn download_task(
        &self,
        request: DownloadTaskRequest,
    ) -> ClientResult<tonic::Response<tonic::codec::Streaming<DownloadTaskResponse>>> {
        // Get the download from the request.
        let download = request.clone().download.ok_or_else(|| {
            tonic::Status::invalid_argument("missing download in download task request")
        })?;

        // Initialize the request.
        let mut request = tonic::Request::new(request);

        // Set the timeout to the request.
        if let Some(timeout) = download.timeout {
            request.set_timeout(
                Duration::try_from(timeout)
                    .map_err(|_| tonic::Status::invalid_argument("invalid timeout"))?,
            );
        }

        let response = self.client.clone().download_task(request).await?;
        Ok(response)
    }

    /// Stats the task metadata.
    #[instrument(skip_all)]
    pub async fn stat_task(&self, request: DfdaemonStatTaskRequest) -> ClientResult<Task> {
        let request = Self::make_request(request);
        let response = self.client.clone().stat_task(request).await?;
        Ok(response.into_inner())
    }

    /// List task entries in the task.
    #[instrument(skip_all)]
    pub async fn list_task_entries(
        &self,
        request: ListTaskEntriesRequest,
    ) -> ClientResult<ListTaskEntriesResponse> {
        let request = Self::make_request(request);
        let response = self.client.clone().list_task_entries(request).await?;
        Ok(response.into_inner())
    }

    /// Deletes the task's content and metadata from local storage, and removes
    /// the associated peer metadata from the scheduler.
    #[instrument(skip_all)]
    pub async fn delete_task(&self, request: DeleteTaskRequest) -> ClientResult<()> {
        let request = Self::make_request(request);
        self.client.clone().delete_task(request).await?;
        Ok(())
    }

    /// Sync pieces provides the piece metadata for parent. If the per-piece collection timeout is exceeded,
    /// the stream will be closed.
    #[instrument(skip_all)]
    pub async fn sync_pieces(
        &self,
        request: SyncPiecesRequest,
    ) -> ClientResult<tonic::Response<tonic::codec::Streaming<SyncPiecesResponse>>> {
        let request = Self::make_request(request);
        let response = self.client.clone().sync_pieces(request).await?;
        Ok(response)
    }

    /// Sync the host information.
    #[instrument(skip_all)]
    pub async fn sync_host(
        &self,
        request: SyncHostRequest,
    ) -> ClientResult<tonic::Response<tonic::codec::Streaming<Host>>> {
        let request = Self::make_request(request);
        let response = self.client.clone().sync_host(request).await?;
        Ok(response)
    }

    /// Downloads the persistent task for downloading by user.
    /// Note: This request include object storage credentials and should be used
    /// for downloading from object storage and peers.
    #[instrument(skip_all)]
    pub async fn download_persistent_task(
        &self,
        request: DownloadPersistentTaskRequest,
    ) -> ClientResult<tonic::Response<tonic::codec::Streaming<DownloadPersistentTaskResponse>>>
    {
        // Clone the request.
        let request_clone = request.clone();

        // Initialize the request.
        let mut request = tonic::Request::new(request);

        // Set the timeout to the request.
        if let Some(timeout) = request_clone.timeout {
            request.set_timeout(
                Duration::try_from(timeout)
                    .map_err(|_| tonic::Status::invalid_argument("invalid timeout"))?,
            );
        }

        let response = self
            .client
            .clone()
            .download_persistent_task(request)
            .await?;
        Ok(response)
    }

    /// Stats the persistent task metadata.
    #[instrument(skip_all)]
    pub async fn stat_persistent_task(
        &self,
        request: StatPersistentTaskRequest,
    ) -> ClientResult<PersistentTask> {
        let request = Self::make_request(request);
        let response = self.client.clone().stat_persistent_task(request).await?;
        Ok(response.into_inner())
    }

    /// Deletes the persistent task.
    #[instrument(skip_all)]
    pub async fn delete_persistent_task(
        &self,
        request: DeletePersistentTaskRequest,
    ) -> ClientResult<()> {
        let request = Self::make_request(request);
        let _response = self.client.clone().delete_persistent_task(request).await?;
        Ok(())
    }

    /// Sync perisstent pieces provides the persistent piece metadata for parent.
    #[instrument(skip_all)]
    pub async fn sync_persistent_pieces(
        &self,
        request: SyncPersistentPiecesRequest,
    ) -> ClientResult<tonic::Response<tonic::codec::Streaming<SyncPersistentPiecesResponse>>> {
        let request = Self::make_request(request);
        let response = self.client.clone().sync_persistent_pieces(request).await?;
        Ok(response)
    }

    /// Downloads the persistent cache task.
    #[instrument(skip_all)]
    pub async fn download_persistent_cache_task(
        &self,
        request: DownloadPersistentCacheTaskRequest,
    ) -> ClientResult<tonic::Response<tonic::codec::Streaming<DownloadPersistentCacheTaskResponse>>>
    {
        // Clone the request.
        let request_clone = request.clone();

        // Initialize the request.
        let mut request = tonic::Request::new(request);

        // Set the timeout to the request.
        if let Some(timeout) = request_clone.timeout {
            request.set_timeout(
                Duration::try_from(timeout)
                    .map_err(|_| tonic::Status::invalid_argument("invalid timeout"))?,
            );
        }

        let response = self
            .client
            .clone()
            .download_persistent_cache_task(request)
            .await?;
        Ok(response)
    }

    /// Stats the persistent cache task.
    #[instrument(skip_all)]
    pub async fn stat_persistent_cache_task(
        &self,
        request: StatPersistentCacheTaskRequest,
    ) -> ClientResult<PersistentCacheTask> {
        let request = Self::make_request(request);
        let response = self
            .client
            .clone()
            .stat_persistent_cache_task(request)
            .await?;
        Ok(response.into_inner())
    }

    /// Deletes the persistent cache task.
    #[instrument(skip_all)]
    pub async fn delete_persistent_cache_task(
        &self,
        request: DeletePersistentCacheTaskRequest,
    ) -> ClientResult<()> {
        let request = Self::make_request(request);
        let _response = self
            .client
            .clone()
            .delete_persistent_cache_task(request)
            .await?;
        Ok(())
    }

    /// Sync persistent cache pieces provides the persistent cache piece metadata for parent.
    /// If the per-piece collection timeout is exceeded, the stream will be closed.
    #[instrument(skip_all)]
    pub async fn sync_persistent_cache_pieces(
        &self,
        request: SyncPersistentCachePiecesRequest,
    ) -> ClientResult<tonic::Response<tonic::codec::Streaming<SyncPersistentCachePiecesResponse>>>
    {
        let request = Self::make_request(request);
        let response = self
            .client
            .clone()
            .sync_persistent_cache_pieces(request)
            .await?;
        Ok(response)
    }

    /// Creates a new request with timeout.
    fn make_request<T>(request: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(request);
        request.set_timeout(super::REQUEST_TIMEOUT);
        request
    }
}
