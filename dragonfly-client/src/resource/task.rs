/*
 *     Copyright 2024 The Dragonfly Authors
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

use crate::grpc::{
    dfdaemon_upload::DfdaemonUploadClient, scheduler::SchedulerClient, PAGE_SIZE, REQUEST_TIMEOUT,
};
use crate::resource::parent_selector::ParentSelector;
use dragonfly_api::common::v2::{
    Download, Hdfs, HuggingFace, ModelScope, ObjectStorage, OpenCsg, Peer, Piece, SchedulingPolicy,
    Task as CommonTask, TrafficType,
};
use dragonfly_api::dfdaemon::{
    self,
    v2::{
        download_task_response, DeleteImageResponse, DownloadTaskResponse, ListLocalTasksResponse,
        StatLocalTaskRequest, StatLocalTaskResponse,
    },
};
use dragonfly_api::errordetails::v2::{Backend, Unknown};
use dragonfly_api::scheduler::v2::{
    announce_peer_request, announce_peer_response, download_piece_back_to_source_failed_request,
    AnnouncePeerRequest, DeleteTaskRequest, DownloadPeerBackToSourceFailedRequest,
    DownloadPeerBackToSourceFinishedRequest, DownloadPeerBackToSourceStartedRequest,
    DownloadPeerFailedRequest, DownloadPeerFinishedRequest, DownloadPeerStartedRequest,
    DownloadPieceBackToSourceFailedRequest, DownloadPieceBackToSourceFinishedRequest,
    DownloadPieceFailedRequest, DownloadPieceFinishedRequest, ListPeersRequest,
    RegisterPeerRequest, ReschedulePeerRequest, StatTaskRequest,
};
use dragonfly_client_backend::{BackendFactory, StatRequest};
use dragonfly_client_config::dfdaemon::Config;
use dragonfly_client_core::{
    error::{BackendError, DownloadFromParentFailed, ErrorType, OrErr},
    Error, Result as ClientResult,
};
use dragonfly_client_metric::{
    collect_backend_request_failure_metrics, collect_backend_request_finished_metrics,
    collect_backend_request_started_metrics,
};
use dragonfly_client_storage::{metadata, Storage};
use dragonfly_client_util::{
    http::{hashmap_to_headermap, headermap_to_hashmap},
    id_generator::{IDGenerator, ImageIDParameter},
    net::format_url,
    shutdown,
};
use futures::future::select_all;
use leaky_bucket::RateLimiter;
use reqwest::header::HeaderMap;
use std::net::IpAddr;
use std::path::Path;
use std::str::FromStr;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;
use tokio::sync::{
    mpsc::{self, Sender},
    Mutex, Notify, OwnedSemaphorePermit, Semaphore,
};
use tokio::task::JoinSet;
use tokio_stream::{wrappers::ReceiverStream, StreamExt};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Status};
use tracing::{debug, error, info, instrument, warn, Instrument};

use super::*;

/// DEFAULT_WAIT_FOR_IN_FLIGHT_PIECE_TIMEOUT is the maximum duration to wait for the
/// interested pieces being downloaded by other concurrent downloads of the same task
/// (e.g. the prefetch) to be written to the local storage, before falling back to
/// downloading with the scheduler.
const DEFAULT_WAIT_FOR_IN_FLIGHT_PIECE_TIMEOUT: Duration = Duration::from_millis(1000);

/// Represents a task manager.
pub struct Task {
    /// The configuration of the dfdaemon.
    config: Arc<Config>,

    /// The id generator.
    pub id_generator: Arc<IDGenerator>,

    /// The local storage.
    storage: Arc<Storage>,

    /// The grpc client of the scheduler.
    pub scheduler_client: Arc<SchedulerClient>,

    /// The backend factory.
    pub backend_factory: Arc<BackendFactory>,

    /// The piece manager.
    pub piece: Arc<piece::Piece>,

    /// The parent selector.
    pub parent_selector: Arc<ParentSelector>,
}

/// Implements the task manager.
impl Task {
    /// Returns a new Task.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: Arc<Config>,
        id_generator: Arc<IDGenerator>,
        storage: Arc<Storage>,
        scheduler_client: Arc<SchedulerClient>,
        backend_factory: Arc<BackendFactory>,
        download_bandwidth_limiter: Arc<RateLimiter>,
        prefetch_bandwidth_limiter: Arc<RateLimiter>,
        back_to_source_bandwidth_limiter: Arc<RateLimiter>,
        shutdown: shutdown::Shutdown,
        shutdown_complete_tx: mpsc::UnboundedSender<()>,
    ) -> ClientResult<Self> {
        Ok(Self {
            config: config.clone(),
            id_generator: id_generator.clone(),
            storage: storage.clone(),
            scheduler_client: scheduler_client.clone(),
            backend_factory: backend_factory.clone(),
            piece: Arc::new(piece::Piece::new(
                config.clone(),
                storage.clone(),
                backend_factory.clone(),
                download_bandwidth_limiter,
                prefetch_bandwidth_limiter,
                back_to_source_bandwidth_limiter,
            )?),
            parent_selector: Arc::new(ParentSelector::new(
                config.clone(),
                id_generator.clone(),
                shutdown.clone(),
                shutdown_complete_tx.clone(),
            )),
        })
    }

    /// Gets the metadata of the task.
    #[instrument(level = "debug", skip_all)]
    pub fn get(&self, id: &str) -> ClientResult<Option<metadata::Task>> {
        self.storage.get_task(id)
    }

    /// Updates the metadata of the task when the task downloads started.
    #[instrument(skip_all)]
    pub async fn download_started(
        &self,
        id: &str,
        request: Download,
    ) -> ClientResult<metadata::Task> {
        // Create the task by image before preparing the task, so deleting other images
        // retains the task.
        if let Some(image) = &request.image {
            let image_id = self
                .id_generator
                .image_id(ImageIDParameter::ReferenceBased(image.reference.clone()))?;
            self.storage
                .create_task_by_image(&image_id, id, image)
                .await?;
        }

        let (task, reused) = self.storage.prepare_download_task(id)?;
        if reused {
            // Attempt to create a hard link from the task file to the output path.
            //
            // Behavior based on force_hard_link setting:
            // 1. force_hard_link is true:
            //    - Success: Continue processing
            //    - Failure: Return error immediately
            // 2. force_hard_link is false:
            //    - Success: Continue processing
            //    - Failure: Fall back to copying the file instead
            if let Some(output_path) = &request.output_path {
                if let Err(err) = self
                    .storage
                    .hard_link_task(id, Path::new(output_path.as_str()))
                    .await
                {
                    if request.force_hard_link {
                        return Err(err);
                    }
                }
            }

            return Ok(task);
        }

        // Handle the request header.
        let mut request_header =
            hashmap_to_headermap(&request.request_header).inspect_err(|err| {
                error!("convert header: {}", err);
            })?;

        // Remove the range header to prevent the server from
        // returning a 206 partial content and returning
        // a 200 full content.
        request_header.remove(reqwest::header::RANGE);

        // Head the url to get the content length.
        let backend = self.backend_factory.build(request.url.as_str())?;

        // Record the start time.
        let start_time = Instant::now();

        // Collect the backend request started metrics.
        collect_backend_request_started_metrics(
            backend.scheme().as_str(),
            http::Method::HEAD.as_str(),
        );
        let response = backend
            .stat(StatRequest {
                task_id: id.to_string(),
                url: request.url,
                http_header: Some(request_header),
                timeout: self.config.download.piece_timeout,
                client_cert: None,
                object_storage: request.object_storage,
                hdfs: request.hdfs,
                hugging_face: request.hugging_face,
                model_scope: request.model_scope,
                open_csg: request.open_csg,
            })
            .await
            .inspect_err(|_err| {
                // Collect the backend request failure metrics.
                collect_backend_request_failure_metrics(
                    backend.scheme().as_str(),
                    http::Method::HEAD.as_str(),
                );
            })?;

        let (content_length, piece_length, response_header) = if response.success {
            // Collect the backend request finished metrics.
            collect_backend_request_finished_metrics(
                backend.scheme().as_str(),
                http::Method::HEAD.as_str(),
                start_time.elapsed(),
            );

            let content_length = match response.content_length {
                Some(content_length) => content_length,
                None => return Err(Error::InvalidContentLength),
            };

            let piece_length =
                match request.piece_length {
                    Some(piece_length) => self.piece.calculate_piece_length(
                        piece::PieceLengthStrategy::FixedPieceLength(piece_length),
                    ),
                    None => self.piece.calculate_piece_length(
                        piece::PieceLengthStrategy::OptimizeByFileLength(content_length),
                    ),
                };

            (content_length, piece_length, response.http_header)
        } else {
            // Collect the backend request failure metrics.
            collect_backend_request_failure_metrics(
                backend.scheme().as_str(),
                http::Method::HEAD.as_str(),
            );

            let err = Error::BackendError(Box::new(BackendError {
                message: response.error_message.unwrap_or_default(),
                status_code: response.http_status_code,
                header: response.http_header,
            }));

            // If the source responds with a non-server error, return the error directly.
            if response
                .http_status_code
                .is_some_and(|code| !code.is_server_error())
            {
                return Err(err);
            }

            // If the source can not be connected or responds with a server error, stat
            // the task from the parents.
            info!("source is unavailable, stat task from parents");
            let Ok(metadata::Task {
                content_length: Some(content_length),
                piece_length: Some(piece_length),
                response_header,
                ..
            }) = self
                .stat_from_parents(id)
                .await
                .inspect_err(|err| warn!("stat task from parents failed: {}", err))
            else {
                return Err(err);
            };

            (
                content_length,
                piece_length,
                Some(hashmap_to_headermap(&response_header)?),
            )
        };

        // If the task is not finished, check if the storage has enough space to
        // store the task.
        if !task.is_finished() && !self.storage.has_enough_space(content_length)? {
            return Err(Error::NoSpace(format!(
                "not enough space to store the task: content_length={content_length}"
            )));
        }

        let task = self
            .storage
            .download_task_started(id, piece_length, content_length, response_header)
            .await;

        // Attempt to create a hard link from the task file to the output path.
        //
        // Behavior based on force_hard_link setting:
        // 1. force_hard_link is true:
        //    - Success: Continue processing
        //    - Failure: Return error immediately
        // 2. force_hard_link is false:
        //    - Success: Continue processing
        //    - Failure: Fall back to copying the file instead
        if let Some(output_path) = &request.output_path {
            if let Err(err) = self
                .storage
                .hard_link_task(id, Path::new(output_path.as_str()))
                .await
            {
                if request.force_hard_link {
                    return Err(err);
                }
            }
        }

        task
    }

    /// Updates the metadata of the task when the task downloads finished.
    #[instrument(level = "debug", skip_all)]
    pub fn download_finished(&self, id: &str) -> ClientResult<metadata::Task> {
        self.storage.download_task_finished(id)
    }

    /// Updates the metadata of the task when the task downloads failed.
    #[instrument(level = "debug", skip_all)]
    pub async fn download_failed(&self, id: &str) -> ClientResult<()> {
        self.storage.download_task_failed(id).await.map(|_| ())
    }

    /// Updates the metadata of the task when the task prefetch started.
    #[instrument(level = "debug", skip_all)]
    pub async fn prefetch_task_started(&self, id: &str) -> ClientResult<metadata::Task> {
        self.storage.prefetch_task_started(id).await
    }

    /// Updates the metadata of the task when the task prefetch failed.
    #[instrument(level = "debug", skip_all)]
    pub async fn prefetch_task_failed(&self, id: &str) -> ClientResult<metadata::Task> {
        self.storage.prefetch_task_failed(id).await
    }

    /// Checks if the task is on the same device inode as the given path.
    pub async fn is_same_dev_inode(&self, id: &str, to: &Path) -> ClientResult<bool> {
        self.storage.is_same_dev_inode_as_task(id, to).await
    }

    //// copy_task copies the task content to the destination.
    #[instrument(skip_all)]
    pub async fn copy_task(&self, id: &str, to: &Path) -> ClientResult<()> {
        self.storage.copy_task(id, to).await
    }

    /// Returns whether the download should bypass the scheduler and download the
    /// pieces from the source directly. It returns true only if all of the
    /// following conditions are met:
    ///
    /// 1. The scheduling policy is AUTO, which decides by the size heuristic below.
    ///    If the policy is ALWAYS, the download always goes through the scheduler,
    ///    so that the peer announces the task to the scheduler and other peers can
    ///    discover it as a parent.
    /// 2. The back-to-source download is allowed, since bypassing the scheduler
    ///    downloads from the source directly.
    /// 3. The task is small enough that the scheduling overhead outweighs the
    ///    transfer: the requested range length or the content length is less than
    ///    or equal to 16MiB.
    fn should_bypass_scheduler(&self, request: &Download, content_length: u64) -> bool {
        // The maximum content length or range length of the download that bypasses
        // the scheduler and downloads from the source directly.
        const MAX_BYPASS_LENGTH: u64 = 16 * 1024 * 1024;

        request.scheduling_policy() == SchedulingPolicy::Auto
            && !request.disable_back_to_source
            && (request
                .range
                .is_some_and(|range| range.length <= MAX_BYPASS_LENGTH)
                || content_length <= MAX_BYPASS_LENGTH)
    }

    /// Downloads a task.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip_all)]
    pub async fn download(
        &self,
        task: &metadata::Task,
        host_id: &str,
        peer_id: &str,
        request: Download,
        download_progress_tx: Sender<Result<DownloadTaskResponse, Status>>,
    ) -> ClientResult<()> {
        // Get the id of the task.
        let task_id = task.id.as_str();

        // Get the content length from the task.
        let Some(content_length) = task.content_length() else {
            error!("content length not found");
            return Err(Error::InvalidContentLength);
        };

        // Get the piece length from the task.
        let Some(piece_length) = task.piece_length() else {
            error!("piece length not found");
            return Err(Error::InvalidPieceLength);
        };

        // Calculate the interested pieces to download.
        let interested_pieces =
            match self
                .piece
                .calculate_interested(piece_length, content_length, request.range)
            {
                Ok(interested_pieces) => interested_pieces,
                Err(err) => {
                    error!("calculate interested pieces error: {:?}", err);
                    return Err(err);
                }
            };
        debug!(
            "interested pieces: {:?}",
            interested_pieces
                .iter()
                .map(|p| p.number)
                .collect::<Vec<u32>>()
        );

        // Construct the pieces for the download task started response.
        let mut pieces = Vec::new();
        for interested_piece in interested_pieces.clone() {
            pieces.push(Piece {
                number: interested_piece.number,
                parent_id: interested_piece.parent_id.clone(),
                offset: interested_piece.offset,
                length: interested_piece.length,
                digest: interested_piece.digest.clone(),
                content: None,
                traffic_type: None,
                cost: interested_piece.prost_cost(),
                created_at: Some(prost_wkt_types::Timestamp::from(
                    interested_piece.created_at,
                )),
            });
        }

        // Send the download task started request.
        download_progress_tx
            .send_timeout(
                Ok(DownloadTaskResponse {
                    host_id: host_id.to_string(),
                    task_id: task_id.to_string(),
                    peer_id: peer_id.to_string(),
                    response: Some(
                        download_task_response::Response::DownloadTaskStartedResponse(
                            dfdaemon::v2::DownloadTaskStartedResponse {
                                content_length,
                                range: request.range,
                                response_header: task.response_header.clone(),
                                pieces,
                                is_finished: task.is_finished(),
                            },
                        ),
                    ),
                }),
                REQUEST_TIMEOUT,
            )
            .await
            .inspect_err(|err| {
                error!("send DownloadTaskStartedResponse failed: {:?}", err);
            })?;

        // Download the pieces from the local.
        debug!("download the pieces from local");
        let finished_pieces = match self
            .download_partial_from_local(
                task,
                host_id,
                peer_id,
                request.need_piece_content,
                interested_pieces.clone(),
                download_progress_tx.clone(),
            )
            .await
        {
            Ok(finished_pieces) => finished_pieces,
            Err(err) => {
                error!("download from local error: {:?}", err);
                return Err(err);
            }
        };

        // Remove the finished pieces from the pieces.
        let interested_pieces = self
            .piece
            .remove_finished_from_interested(finished_pieces, interested_pieces);
        info!(
            "interested pieces after downloading from local: {:?}",
            interested_pieces
                .iter()
                .map(|p| p.number)
                .collect::<Vec<u32>>()
        );

        // Check if all pieces are downloaded.
        if interested_pieces.is_empty() {
            info!("all pieces are downloaded from local");
            return Ok(());
        };

        // If the task is prefetched, the interested pieces are probably being downloaded
        // by other concurrent downloads of the same task. Wait for the in-flight pieces
        // to be written to the local storage before downloading with the scheduler, to
        // avoid the scheduling stall when no candidate parent is available.
        let interested_pieces = if !request.is_prefetch
            && self
                .storage
                .get_task(task_id)
                .ok()
                .flatten()
                .is_some_and(|task| task.is_prefetched())
        {
            let finished_pieces = self
                .wait_for_in_flight_pieces(
                    task,
                    host_id,
                    peer_id,
                    request.need_piece_content,
                    interested_pieces.clone(),
                    download_progress_tx.clone(),
                )
                .await?;

            // Remove the finished pieces from the pieces.
            let interested_pieces = self
                .piece
                .remove_finished_from_interested(finished_pieces, interested_pieces);
            info!(
                "interested pieces after waiting for in-flight pieces: {:?}",
                interested_pieces
                    .iter()
                    .map(|p| p.number)
                    .collect::<Vec<u32>>()
            );

            // Check if all pieces are downloaded.
            if interested_pieces.is_empty() {
                info!("all pieces are downloaded from local");
                return Ok(());
            };

            interested_pieces
        } else {
            interested_pieces
        };

        // Download the pieces from the source directly, skipping the scheduler,
        // if the task is small enough and the scheduling policy allows it.
        if self.should_bypass_scheduler(&request, content_length) {
            debug!("peer downloads the range task from source directly, skipping the scheduler");

            if let Err(err) = self
                .download_partial_from_source(
                    task,
                    host_id,
                    peer_id,
                    interested_pieces.clone(),
                    request.clone(),
                    download_progress_tx.clone(),
                )
                .await
            {
                error!("download from source error: {:?}", err);
                return Err(err);
            }

            info!("all pieces are downloaded from source");
            return Ok(());
        }

        // Download the pieces with scheduler.
        debug!("download the pieces with scheduler");
        let finished_pieces = match self
            .download_partial_with_scheduler(
                task,
                host_id,
                peer_id,
                interested_pieces.clone(),
                request.clone(),
                download_progress_tx.clone(),
            )
            .await
        {
            Ok(finished_pieces) => finished_pieces,
            Err(_) if download_progress_tx.is_closed() => {
                info!("download is canceled by the client, skip downloading from source");
                return Err(Error::DownloadCanceled);
            }
            Err(err) => {
                error!("download with scheduler error: {:?}", err);

                // If disable back-to-source is true, return an error directly.
                if request.disable_back_to_source {
                    error!(
                        "download back-to-source is disabled, download with scheduler error: {:?}",
                        err
                    );
                    return Err(Error::Unknown("download failed".to_string()));
                };

                // Download the pieces from the source.
                if let Err(err) = self
                    .download_partial_from_source(
                        task,
                        host_id,
                        peer_id,
                        interested_pieces.clone(),
                        request.clone(),
                        download_progress_tx.clone(),
                    )
                    .await
                {
                    error!("download from source error: {:?}", err);
                    return Err(err);
                }

                info!("all pieces are downloaded from source");
                return Ok(());
            }
        };

        // Remove the finished pieces from the pieces.
        let interested_pieces = self
            .piece
            .remove_finished_from_interested(finished_pieces, interested_pieces);
        info!(
            "interested pieces after downloading from scheduler: {:?}",
            interested_pieces
                .iter()
                .map(|p| p.number)
                .collect::<Vec<u32>>()
        );

        // Check if all pieces are downloaded.
        if interested_pieces.is_empty() {
            info!("all pieces are downloaded with scheduler");
            return Ok(());
        };

        // Nobody is waiting for the remaining pieces, do not download them from the source.
        if download_progress_tx.is_closed() {
            info!("download is canceled by the client, skip downloading from source");
            return Err(Error::DownloadCanceled);
        }

        // If disable back-to-source is true, return an error directly.
        if request.disable_back_to_source {
            error!("download back-to-source is disabled");
            return Err(Error::Unknown("download failed".to_string()));
        };

        // Download the pieces from the source.
        if let Err(err) = self
            .download_partial_from_source(
                task,
                host_id,
                peer_id,
                interested_pieces.clone(),
                request.clone(),
                download_progress_tx.clone(),
            )
            .await
        {
            error!("download from source error: {:?}", err);
            return Err(err);
        }

        info!("all pieces are downloaded from source");
        Ok(())
    }

    /// Downloads a task and announces the peer to the scheduler, even if all pieces are
    /// hit in the local cache.
    #[instrument(skip_all)]
    pub async fn download_with_scheduler(
        &self,
        task: &metadata::Task,
        host_id: &str,
        peer_id: &str,
        request: Download,
        download_progress_tx: Sender<Result<DownloadTaskResponse, Status>>,
    ) -> ClientResult<()> {
        if task.is_finished() {
            return self
                .download_partial_with_scheduler_from_local(task, host_id, peer_id, request)
                .await
                .inspect_err(|err| {
                    error!("announce peer with scheduler failed: {:?}", err);
                });
        }

        self.download(
            task,
            host_id,
            peer_id,
            request.clone(),
            download_progress_tx.clone(),
        )
        .await
    }

    /// Downloads a partial task with scheduler.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip_all)]
    async fn download_partial_with_scheduler(
        &self,
        task: &metadata::Task,
        host_id: &str,
        peer_id: &str,
        interested_pieces: Vec<metadata::Piece>,
        request: Download,
        download_progress_tx: Sender<Result<DownloadTaskResponse, Status>>,
    ) -> ClientResult<Vec<metadata::Piece>> {
        // Get the id of the task.
        let task_id = task.id.as_str();

        // Initialize the schedule count.
        let mut schedule_count = 0;

        // Initialize the finished pieces.
        let mut finished_pieces: Vec<metadata::Piece> = Vec::new();

        // Initialize stream channel.
        let (in_stream_tx, in_stream_rx) = mpsc::channel(4);

        // Send the register peer request.
        in_stream_tx
            .send_timeout(
                AnnouncePeerRequest {
                    host_id: host_id.to_string(),
                    task_id: task_id.to_string(),
                    peer_id: peer_id.to_string(),
                    request: Some(announce_peer_request::Request::RegisterPeerRequest(
                        RegisterPeerRequest {
                            download: Some(request.clone()),
                        },
                    )),
                },
                REQUEST_TIMEOUT,
            )
            .await
            .inspect_err(|err| {
                error!("send RegisterPeerRequest failed: {:?}", err);
            })?;
        debug!("sent RegisterPeerRequest");

        // Initialize the stream.
        let in_stream = ReceiverStream::new(in_stream_rx);
        let request_stream = Request::new(in_stream);
        let response = self
            .scheduler_client
            .announce_peer(task_id, peer_id, request_stream)
            .await
            .inspect_err(|err| {
                error!("announce peer failed: {:?}", err);
            })?;
        debug!("announced peer has been connected");

        let out_stream = response
            .into_inner()
            .timeout(self.config.scheduler.schedule_timeout);
        tokio::pin!(out_stream);

        while let Some(message) = out_stream.try_next().await.inspect_err(|err| {
            error!("receive message from scheduler failed: {:?}", err);
        })? {
            // Check if the schedule count is exceeded.
            schedule_count += 1;
            if schedule_count > self.config.scheduler.max_schedule_count {
                in_stream_tx
                    .send_timeout(
                        AnnouncePeerRequest {
                            host_id: host_id.to_string(),
                            task_id: task_id.to_string(),
                            peer_id: peer_id.to_string(),
                            request: Some(
                                announce_peer_request::Request::DownloadPeerFailedRequest(
                                    DownloadPeerFailedRequest {
                                        description: Some(
                                            "max schedule count exceeded".to_string(),
                                        ),
                                    },
                                ),
                            ),
                        },
                        REQUEST_TIMEOUT,
                    )
                    .await
                    .unwrap_or_else(|err| {
                        error!("send DownloadPeerFailedRequest failed: {:?}", err)
                    });
                debug!("sent DownloadPeerFailedRequest");

                // Wait for the latest message to be sent.
                in_stream_tx.closed().await;
                return Ok(finished_pieces);
            }

            let response = message?.response.ok_or(Error::UnexpectedResponse)?;
            match response {
                announce_peer_response::Response::EmptyTaskResponse(response) => {
                    // If the task is empty, return an empty vector.
                    info!("empty task response: {:?}", response);

                    // Send the download peer started request.
                    in_stream_tx
                        .send_timeout(
                            AnnouncePeerRequest {
                                host_id: host_id.to_string(),
                                task_id: task_id.to_string(),
                                peer_id: peer_id.to_string(),
                                request: Some(
                                    announce_peer_request::Request::DownloadPeerStartedRequest(
                                        DownloadPeerStartedRequest {},
                                    ),
                                ),
                            },
                            REQUEST_TIMEOUT,
                        )
                        .await
                        .inspect_err(|err| {
                            error!("send DownloadPeerStartedRequest failed: {:?}", err);
                        })?;
                    debug!("sent DownloadPeerStartedRequest");

                    // Send the download peer finished request.
                    in_stream_tx
                        .send_timeout(
                            AnnouncePeerRequest {
                                host_id: host_id.to_string(),
                                task_id: task_id.to_string(),
                                peer_id: peer_id.to_string(),
                                request: Some(
                                    announce_peer_request::Request::DownloadPeerFinishedRequest(
                                        DownloadPeerFinishedRequest {},
                                    ),
                                ),
                            },
                            REQUEST_TIMEOUT,
                        )
                        .await
                        .inspect_err(|err| {
                            error!("send DownloadPeerFinishedRequest failed: {:?}", err);
                        })?;
                    debug!("sent DownloadPeerFinishedRequest");

                    // Wait for the latest message to be sent.
                    in_stream_tx.closed().await;
                    return Ok(Vec::new());
                }
                announce_peer_response::Response::NormalTaskResponse(response) => {
                    // If the task is normal, download the pieces from the parent.
                    info!(
                        "normal task response: {:?}",
                        response
                            .candidate_parents
                            .iter()
                            .map(|p| p.id.clone())
                            .collect::<Vec<String>>()
                    );

                    // Send the download peer started request.
                    match in_stream_tx
                        .send_timeout(
                            AnnouncePeerRequest {
                                host_id: host_id.to_string(),
                                task_id: task_id.to_string(),
                                peer_id: peer_id.to_string(),
                                request: Some(
                                    announce_peer_request::Request::DownloadPeerStartedRequest(
                                        DownloadPeerStartedRequest {},
                                    ),
                                ),
                            },
                            REQUEST_TIMEOUT,
                        )
                        .await
                    {
                        Ok(_) => debug!("sent DownloadPeerStartedRequest"),
                        Err(err) => {
                            error!("send DownloadPeerStartedRequest failed: {:?}", err);
                            return Ok(finished_pieces);
                        }
                    };

                    // Remove the finished pieces from the pieces.
                    let remaining_interested_pieces = self.piece.remove_finished_from_interested(
                        finished_pieces.clone(),
                        interested_pieces.clone(),
                    );

                    // Download the pieces from the parent.
                    let partial_finished_pieces = match self
                        .download_partial_with_scheduler_from_parent(
                            task,
                            host_id,
                            peer_id,
                            response.candidate_parents.clone(),
                            remaining_interested_pieces.clone(),
                            request.is_prefetch,
                            request.need_piece_content,
                            download_progress_tx.clone(),
                            in_stream_tx.clone(),
                        )
                        .await
                    {
                        Ok(partial_finished_pieces) => {
                            debug!(
                                "schedule {} finished {} pieces from parent",
                                schedule_count,
                                partial_finished_pieces.len()
                            );

                            partial_finished_pieces
                        }
                        Err(err) => {
                            error!("download from parent error: {:?}", err);
                            Vec::new()
                        }
                    };

                    // Merge the finished pieces.
                    finished_pieces = self.piece.merge_finished_pieces(
                        finished_pieces.clone(),
                        partial_finished_pieces.clone(),
                    );

                    // Check if all pieces are downloaded.
                    if finished_pieces.len() == interested_pieces.len() {
                        // Send the download peer finished request.
                        match in_stream_tx
                            .send_timeout(
                                AnnouncePeerRequest {
                                    host_id: host_id.to_string(),
                                    task_id: task_id.to_string(),
                                    peer_id: peer_id.to_string(),
                                    request: Some(
                                        announce_peer_request::Request::DownloadPeerFinishedRequest(
                                            DownloadPeerFinishedRequest {},
                                        ),
                                    ),
                                },
                                REQUEST_TIMEOUT,
                            )
                            .await
                        {
                            Ok(_) => debug!("sent DownloadPeerFinishedRequest"),
                            Err(err) => {
                                error!("send DownloadPeerFinishedRequest failed: {:?}", err);
                            }
                        }

                        // Wait for the latest message to be sent.
                        in_stream_tx.closed().await;
                        return Ok(finished_pieces);
                    }

                    // The remaining pieces are missing because the client is gone, not because the
                    // parents failed. Rescheduling would block the healthy parents.
                    if download_progress_tx.is_closed() {
                        self.cancel_download_with_scheduler(
                            task_id,
                            host_id,
                            peer_id,
                            &in_stream_tx,
                        )
                        .await;
                        return Err(Error::DownloadCanceled);
                    }

                    // If not all pieces are downloaded, send the reschedule request.
                    match in_stream_tx
                        .send_timeout(
                            AnnouncePeerRequest {
                                host_id: host_id.to_string(),
                                task_id: task_id.to_string(),
                                peer_id: peer_id.to_string(),
                                request: Some(
                                    announce_peer_request::Request::ReschedulePeerRequest(
                                        ReschedulePeerRequest {
                                            candidate_parents: response.candidate_parents,
                                            description: Some(
                                                "not all pieces are downloaded from parent"
                                                    .to_string(),
                                            ),
                                        },
                                    ),
                                ),
                            },
                            REQUEST_TIMEOUT,
                        )
                        .await
                    {
                        Ok(_) => debug!("sent ReschedulePeerRequest"),
                        Err(err) => {
                            error!("send ReschedulePeerRequest failed: {:?}", err);
                            return Ok(finished_pieces);
                        }
                    };
                }
                announce_peer_response::Response::NeedBackToSourceResponse(_) => {
                    // If the task need back to source, download the pieces from the source.
                    info!("need back to source response");

                    // Do not start downloading from the source if the client is gone.
                    if download_progress_tx.is_closed() {
                        self.cancel_download_with_scheduler(
                            task_id,
                            host_id,
                            peer_id,
                            &in_stream_tx,
                        )
                        .await;
                        return Err(Error::DownloadCanceled);
                    }

                    // Send the download peer back-to-source request.
                    match in_stream_tx
                        .send_timeout(AnnouncePeerRequest {
                            host_id: host_id.to_string(),
                            task_id: task_id.to_string(),
                            peer_id: peer_id.to_string(),
                            request: Some(
                                announce_peer_request::Request::DownloadPeerBackToSourceStartedRequest(
                                    DownloadPeerBackToSourceStartedRequest {
                                        description: None,
                                    },
                                ),
                            ),
                        }, REQUEST_TIMEOUT)
                    .await {
                        Ok(_) => debug!("sent DownloadPeerBackToSourceStartedRequest"),
                        Err(err) => {
                            error!("send DownloadPeerBackToSourceStartedRequest failed: {:?}", err);
                            return Ok(finished_pieces);
                        }
                    };

                    // Remove the finished pieces from the pieces.
                    let remaining_interested_pieces = self.piece.remove_finished_from_interested(
                        finished_pieces.clone(),
                        interested_pieces.clone(),
                    );

                    // Download the pieces from the source.
                    let partial_finished_pieces = match self
                        .download_partial_with_scheduler_from_source(
                            task,
                            host_id,
                            peer_id,
                            remaining_interested_pieces.clone(),
                            request.clone(),
                            download_progress_tx.clone(),
                            in_stream_tx.clone(),
                        )
                        .await
                    {
                        Ok(finished_pieces) => finished_pieces,
                        Err(err) => {
                            in_stream_tx
                                .send_timeout(AnnouncePeerRequest {
                                    host_id: host_id.to_string(),
                                    task_id: task_id.to_string(),
                                    peer_id: peer_id.to_string(),
                                    request: Some(
                                        announce_peer_request::Request::DownloadPeerBackToSourceFailedRequest(
                                            DownloadPeerBackToSourceFailedRequest {
                                                description: Some(err.to_string()),
                                            },
                                        ),
                                    ),
                                }, REQUEST_TIMEOUT)
                                .await
                                .unwrap_or_else(|err| {
                                    error!("send DownloadPeerBackToSourceFailedRequest failed: {:?}", err)
                                });
                            debug!("sent DownloadPeerBackToSourceFailedRequest");

                            // Wait for the latest message to be sent.
                            in_stream_tx.closed().await;
                            return Ok(finished_pieces);
                        }
                    };

                    // Merge the finished pieces.
                    finished_pieces = self.piece.merge_finished_pieces(
                        finished_pieces.clone(),
                        partial_finished_pieces.clone(),
                    );

                    if partial_finished_pieces.len() == remaining_interested_pieces.len() {
                        // Send the download peer finished request.
                        match in_stream_tx
                            .send_timeout(
                                AnnouncePeerRequest {
                                    host_id: host_id.to_string(),
                                    task_id: task_id.to_string(),
                                    peer_id: peer_id.to_string(),
                                    request: Some(
                                        announce_peer_request::Request::DownloadPeerBackToSourceFinishedRequest(
                                            DownloadPeerBackToSourceFinishedRequest {},
                                        ),
                                    ),
                                },
                                REQUEST_TIMEOUT,
                            )
                            .await
                        {
                            Ok(_) => debug!("sent DownloadPeerBackToSourceFinishedRequest"),
                            Err(err) => {
                                error!("send DownloadPeerBackToSourceFinishedRequest failed: {:?}", err);
                            }
                        }

                        // Wait for the latest message to be sent.
                        in_stream_tx.closed().await;
                        return Ok(finished_pieces);
                    }

                    match in_stream_tx
                        .send_timeout(AnnouncePeerRequest {
                            host_id: host_id.to_string(),
                            task_id: task_id.to_string(),
                            peer_id: peer_id.to_string(),
                            request: Some(
                                announce_peer_request::Request::DownloadPeerBackToSourceFailedRequest(
                                    DownloadPeerBackToSourceFailedRequest {
                                        description: Some("not all pieces are downloaded from source".to_string()),
                                    },
                                ),
                            ),
                        }, REQUEST_TIMEOUT)
                    .await {
                        Ok(_) => debug!("sent DownloadPeerBackToSourceFailedRequest"),
                        Err(err) => {
                            error!("send DownloadPeerBackToSourceFailedRequest failed: {:?}", err);
                        }
                    }

                    // Wait for the latest message to be sent.
                    in_stream_tx.closed().await;
                    return Ok(finished_pieces);
                }
                announce_peer_response::Response::MetadataOnlyResponse(_) => {
                    // MetadataOnlyResponse is only sent when the register request has the
                    // metadata_only flag, which is not set in this flow.
                    error!("receive unexpected MetadataOnlyResponse");
                    return Err(Error::UnexpectedResponse);
                }
            }
        }

        // If the stream is finished abnormally, return an error.
        error!("stream is finished abnormally");
        Ok(finished_pieces)
    }

    /// Tells the scheduler that the peer stops because the client is gone. The peer is
    /// marked as failed, without blocking its parents or failing the task.
    async fn cancel_download_with_scheduler(
        &self,
        task_id: &str,
        host_id: &str,
        peer_id: &str,
        in_stream_tx: &Sender<AnnouncePeerRequest>,
    ) {
        info!("download is canceled by the client");
        in_stream_tx
            .send_timeout(
                AnnouncePeerRequest {
                    host_id: host_id.to_string(),
                    task_id: task_id.to_string(),
                    peer_id: peer_id.to_string(),
                    request: Some(announce_peer_request::Request::DownloadPeerFailedRequest(
                        DownloadPeerFailedRequest {
                            description: Some(Error::DownloadCanceled.to_string()),
                        },
                    )),
                },
                REQUEST_TIMEOUT,
            )
            .await
            .unwrap_or_else(|err| error!("send DownloadPeerFailedRequest failed: {:?}", err));
        debug!("sent DownloadPeerFailedRequest");

        // Wait for the latest message to be sent.
        in_stream_tx.closed().await;
    }

    /// Announces a task that hits the local cache completely with the scheduler. It only
    /// reports the metadata of the peer to the scheduler by the register request with the
    /// metadata_only flag and the download peer started/finished requests, no pieces need
    /// to be downloaded.
    #[instrument(skip_all)]
    async fn download_partial_with_scheduler_from_local(
        &self,
        task: &metadata::Task,
        host_id: &str,
        peer_id: &str,
        request: Download,
    ) -> ClientResult<()> {
        // Get the id of the task.
        let task_id = task.id.as_str();

        // Set the metadata_only flag, so the scheduler only needs the metadata report
        // and does not schedule the peer for downloading pieces.
        let request = Download {
            metadata_only: true,
            need_back_to_source: false,
            ..request
        };

        // Initialize stream channel.
        let (in_stream_tx, in_stream_rx) = mpsc::channel(4);

        // Send the register peer request.
        in_stream_tx
            .send_timeout(
                AnnouncePeerRequest {
                    host_id: host_id.to_string(),
                    task_id: task_id.to_string(),
                    peer_id: peer_id.to_string(),
                    request: Some(announce_peer_request::Request::RegisterPeerRequest(
                        RegisterPeerRequest {
                            download: Some(request),
                        },
                    )),
                },
                REQUEST_TIMEOUT,
            )
            .await
            .inspect_err(|err| {
                error!("send RegisterPeerRequest failed: {:?}", err);
            })?;
        debug!("sent RegisterPeerRequest");

        // Initialize the stream.
        let in_stream = ReceiverStream::new(in_stream_rx);
        let request_stream = Request::new(in_stream);
        let response = self
            .scheduler_client
            .announce_peer(task_id, peer_id, request_stream)
            .await
            .inspect_err(|err| {
                error!("announce peer failed: {:?}", err);
            })?;
        debug!("announced peer has been connected");

        let out_stream = response
            .into_inner()
            .timeout(self.config.scheduler.schedule_timeout);
        tokio::pin!(out_stream);

        // Receive the response of the register peer request, which should be the
        // hit local cache response.
        let message = out_stream
            .try_next()
            .await
            .inspect_err(|err| {
                error!("receive message from scheduler failed: {:?}", err);
            })?
            .ok_or_else(|| {
                error!("stream is finished abnormally");
                Error::Unknown("stream is finished abnormally".to_string())
            })?;

        let response = message?.response.ok_or(Error::UnexpectedResponse)?;
        let announce_peer_response::Response::MetadataOnlyResponse(_) = response else {
            error!("receive unexpected response: {:?}", response);
            return Err(Error::UnexpectedResponse);
        };
        info!("hit local cache response");

        // Send the download peer started request.
        in_stream_tx
            .send_timeout(
                AnnouncePeerRequest {
                    host_id: host_id.to_string(),
                    task_id: task_id.to_string(),
                    peer_id: peer_id.to_string(),
                    request: Some(announce_peer_request::Request::DownloadPeerStartedRequest(
                        DownloadPeerStartedRequest {},
                    )),
                },
                REQUEST_TIMEOUT,
            )
            .await
            .inspect_err(|err| {
                error!("send DownloadPeerStartedRequest failed: {:?}", err);
            })?;
        debug!("sent DownloadPeerStartedRequest");

        // Send the download peer finished request.
        in_stream_tx
            .send_timeout(
                AnnouncePeerRequest {
                    host_id: host_id.to_string(),
                    task_id: task_id.to_string(),
                    peer_id: peer_id.to_string(),
                    request: Some(announce_peer_request::Request::DownloadPeerFinishedRequest(
                        DownloadPeerFinishedRequest {},
                    )),
                },
                REQUEST_TIMEOUT,
            )
            .await
            .inspect_err(|err| {
                error!("send DownloadPeerFinishedRequest failed: {:?}", err);
            })?;
        debug!("sent DownloadPeerFinishedRequest");

        // Wait for the latest message to be sent.
        in_stream_tx.closed().await;
        Ok(())
    }

    /// Downloads a partial task with scheduler from a parent.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip_all)]
    async fn download_partial_with_scheduler_from_parent(
        &self,
        task: &metadata::Task,
        host_id: &str,
        peer_id: &str,
        parents: Vec<Peer>,
        interested_pieces: Vec<metadata::Piece>,
        is_prefetch: bool,
        need_piece_content: bool,
        download_progress_tx: Sender<Result<DownloadTaskResponse, Status>>,
        in_stream_tx: Sender<AnnouncePeerRequest>,
    ) -> ClientResult<Vec<metadata::Piece>> {
        // Get the id of the task.
        let task_id = task.id.as_str();

        // Register the parents for syncing host info.
        self.parent_selector
            .register(&parents)
            .await
            .inspect_err(|err| {
                error!("register parents for syncing host info failed: {:?}", err);
            })?;

        // Clean up the parents in parent selector when the function returns.
        let parents_clone = parents.clone();
        let _guard = scopeguard::guard((), |_| {
            self.parent_selector.unregister(&parents_clone);
        });

        // Initialize the piece collector.
        let piece_collector = piece_collector::PieceCollector::new(
            self.config.clone(),
            host_id,
            task_id,
            interested_pieces.clone(),
            parents
                .into_iter()
                .map(|peer| piece_collector::CollectedParent {
                    id: peer.id,
                    host: peer.host,
                    download_ip: None,
                    download_tcp_port: None,
                    download_quic_port: None,
                })
                .collect(),
        )
        .await;

        let mut piece_collector_rx = piece_collector.run().await;

        // Initialize the interrupt. If download from parent failed with scheduler or download
        // progress, interrupt the collector and return the finished pieces.
        let interrupt = CancellationToken::new();

        // Initialize the finished pieces.
        let finished_pieces = Arc::new(Mutex::new(Vec::new()));

        // Initialize the join set.
        let mut join_set = JoinSet::new();
        let semaphore = Arc::new(Semaphore::new(
            self.config.download.concurrent_piece_count as usize,
        ));

        loop {
            // Break the collector loop once the download is interrupted.
            let collect_piece = tokio::select! {
                biased;
                _ = interrupt.cancelled() => {
                    debug!("interrupt the piece collector");
                    drop(piece_collector_rx);
                    break;
                }
                _ = download_progress_tx.closed() => {
                    debug!("client is gone, interrupt the piece collector");
                    drop(piece_collector_rx);
                    break;
                }
                collect_piece = piece_collector_rx.recv() => collect_piece,
            };

            let Some(collect_piece) = collect_piece else {
                break;
            };

            async fn download_from_parent(
                task_id: String,
                host_id: String,
                peer_id: String,
                number: u32,
                offset: u64,
                length: u64,
                parents: Vec<piece_collector::CollectedParent>,
                piece_manager: Arc<piece::Piece>,
                download_progress_tx: Sender<Result<DownloadTaskResponse, Status>>,
                in_stream_tx: Sender<AnnouncePeerRequest>,
                interrupt: CancellationToken,
                finished_pieces: Arc<Mutex<Vec<metadata::Piece>>>,
                is_prefetch: bool,
                need_piece_content: bool,
                protocol: String,
                parent_selector: Arc<ParentSelector>,
                permit: OwnedSemaphorePermit,
            ) -> ClientResult<metadata::Piece> {
                let piece_id = piece_manager.id(task_id.as_str(), number);
                let mut collected_parents = parents;
                let metadata = loop {
                    let parent = parent_selector.select(&collected_parents);

                    debug!(
                        "start to download piece {} from parent {:?}",
                        piece_id,
                        parent.id.clone()
                    );

                    match piece_manager
                        .download_from_parent(
                            piece_id.as_str(),
                            host_id.as_str(),
                            task_id.as_str(),
                            number,
                            offset,
                            length,
                            parent.clone(),
                            is_prefetch,
                        )
                        .await
                    {
                        Ok(metadata) => break metadata,
                        Err(err) => {
                            error!(
                                "download piece {} from parent {:?} error: {:?}",
                                piece_id,
                                parent.id.clone(),
                                err
                            );

                            collected_parents
                                .retain(|collected_parent| collected_parent.id != parent.id);
                            if collected_parents.is_empty() {
                                // Report the failed piece right away, so the scheduler learns it while
                                // the other pieces are still downloading.
                                in_stream_tx
                                    .send_timeout(
                                        AnnouncePeerRequest {
                                            host_id: host_id.to_string(),
                                            task_id: task_id.to_string(),
                                            peer_id: peer_id.to_string(),
                                            request: Some(
                                                announce_peer_request::Request::DownloadPieceFailedRequest(
                                                    DownloadPieceFailedRequest {
                                                        piece_number: Some(number),
                                                        parent_id: parent.id.clone(),
                                                        temporary: true,
                                                    },
                                                ),
                                            ),
                                        },
                                        REQUEST_TIMEOUT,
                                    )
                                    .await
                                    .unwrap_or_else(|err| {
                                        error!(
                                            "send DownloadPieceFailedRequest for piece {} failed: {:?}",
                                            piece_id, err
                                        )
                                    });

                                return Err(Error::DownloadFromParentFailed(
                                    DownloadFromParentFailed {
                                        piece_number: number,
                                        parent_id: parent.id.clone(),
                                    },
                                ));
                            }
                        }
                    }
                };

                // Release the permit once the piece is written, so a slow scheduler does not stall
                // the other pieces. Keep it while the piece content is held in memory.
                if !need_piece_content {
                    drop(permit);
                }

                // Construct the piece.
                let piece = Piece {
                    number: metadata.number,
                    parent_id: metadata.parent_id.clone(),
                    offset: metadata.offset,
                    length: metadata.length,
                    digest: metadata.digest.clone(),
                    content: None,
                    traffic_type: Some(TrafficType::RemotePeer as i32),
                    cost: metadata.prost_cost(),
                    created_at: Some(prost_wkt_types::Timestamp::from(metadata.created_at)),
                };

                // If need_piece_content is true, read the piece content from the local.
                if need_piece_content {
                    let mut reader = piece_manager
                        .download_from_local_into_range_reader(
                            piece_id.as_str(),
                            task_id.as_str(),
                            metadata.length,
                            None,
                        )
                        .await
                        .inspect_err(|err| {
                            error!("read piece {} failed: {:?}", piece_id, err);
                            interrupt.cancel();
                        })?;

                    let mut content = vec![0; metadata.length as usize];
                    reader.read_exact(&mut content).await.inspect_err(|err| {
                        error!("read piece {} failed: {:?}", piece_id, err);
                        interrupt.cancel();
                    })?;

                    let piece = Piece {
                        content: Some(content),
                        ..piece.clone()
                    };

                    // Piece content must be delivered to dfget: the piece is already marked as
                    // finished and will not be re-sent, so propagate any send failure to abort
                    // the download instead of silently losing the content.
                    download_progress_tx
                        .send(Ok(DownloadTaskResponse {
                            host_id: host_id.to_string(),
                            task_id: task_id.to_string(),
                            peer_id: peer_id.to_string(),
                            response: Some(
                                download_task_response::Response::DownloadPieceFinishedResponse(
                                    dfdaemon::v2::DownloadPieceFinishedResponse {
                                        piece: Some(piece),
                                    },
                                ),
                            ),
                        }))
                        .await
                        .map_err(|err| {
                            error!(
                                "send DownloadPieceFinishedResponse for piece {} failed: {:?}",
                                piece_id, err
                            );

                            interrupt.cancel();
                            err
                        })?;
                } else {
                    download_progress_tx
                        .send(Ok(DownloadTaskResponse {
                            host_id: host_id.to_string(),
                            task_id: task_id.to_string(),
                            peer_id: peer_id.to_string(),
                            response: Some(
                                download_task_response::Response::DownloadPieceFinishedResponse(
                                    dfdaemon::v2::DownloadPieceFinishedResponse {
                                        piece: Some(piece.clone()),
                                    },
                                ),
                            ),
                        }))
                        .await
                        .unwrap_or_else(|err| {
                            error!(
                                "send DownloadPieceFinishedResponse for piece {} failed: {:?}",
                                piece_id, err
                            );

                            interrupt.cancel();
                        });
                }

                // Send the download piece finished request.
                in_stream_tx
                    .send_timeout(
                        AnnouncePeerRequest {
                            host_id: host_id.to_string(),
                            task_id: task_id.to_string(),
                            peer_id: peer_id.to_string(),
                            request: Some(
                                announce_peer_request::Request::DownloadPieceFinishedRequest(
                                    DownloadPieceFinishedRequest { piece: Some(piece) },
                                ),
                            ),
                        },
                        REQUEST_TIMEOUT,
                    )
                    .await
                    .unwrap_or_else(|err| {
                        error!(
                            "send DownloadPieceFinishedRequest for piece {} failed: {:?}",
                            piece_id, err
                        );

                        interrupt.cancel();
                    });

                debug!(
                    "finished piece {} from parent {:?} using protocol {}",
                    piece_id, metadata.parent_id, protocol,
                );

                let mut finished_pieces = finished_pieces.lock().await;
                finished_pieces.push(metadata.clone());

                Ok(metadata)
            }

            let task_id = task_id.to_string();
            let host_id = host_id.to_string();
            let peer_id = peer_id.to_string();
            let piece_manager = self.piece.clone();
            let download_progress_tx = download_progress_tx.clone();
            let in_stream_tx = in_stream_tx.clone();
            let interrupt = interrupt.clone();
            let finished_pieces = finished_pieces.clone();
            let protocol = self.config.download.protocol.clone();
            let parent_selector = self.parent_selector.clone();
            let permit = semaphore.clone().acquire_owned().await.unwrap();
            join_set.spawn(
                async move {
                    download_from_parent(
                        task_id,
                        host_id,
                        peer_id,
                        collect_piece.number,
                        collect_piece.offset,
                        collect_piece.length,
                        collect_piece.parents,
                        piece_manager,
                        download_progress_tx,
                        in_stream_tx,
                        interrupt,
                        finished_pieces,
                        is_prefetch,
                        need_piece_content,
                        protocol,
                        parent_selector,
                        permit,
                    )
                    .await
                }
                .in_current_span(),
            );
        }

        // Wait for the pieces to be downloaded.
        while let Some(message) = join_set
            .join_next()
            .await
            .transpose()
            .or_err(ErrorType::AsyncRuntimeError)?
        {
            match message {
                Ok(_) => {}
                Err(Error::DownloadFromParentFailed(_)) => {
                    // The failed piece is reported to the scheduler when it fails, continue to
                    // download the next piece.
                    continue;
                }
                Err(Error::SendTimeout) => {
                    join_set.shutdown().await;

                    // If the send timeout with scheduler or download progress, return the finished pieces.
                    // It will stop the download from the parent with scheduler
                    // and download from the source directly from middle.
                    let finished_pieces = finished_pieces.lock().await.clone();
                    return Ok(finished_pieces);
                }
                Err(err) => {
                    error!("download from parent error: {:?}", err);

                    // If the unknown error occurred, continue to download the next piece and
                    // ignore the error.
                    continue;
                }
            }
        }

        let finished_pieces = finished_pieces.lock().await.clone();
        Ok(finished_pieces)
    }

    /// Downloads a partial task with scheduler from the source.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip_all)]
    async fn download_partial_with_scheduler_from_source(
        &self,
        task: &metadata::Task,
        host_id: &str,
        peer_id: &str,
        interested_pieces: Vec<metadata::Piece>,
        request: Download,
        download_progress_tx: Sender<Result<DownloadTaskResponse, Status>>,
        in_stream_tx: Sender<AnnouncePeerRequest>,
    ) -> ClientResult<Vec<metadata::Piece>> {
        // Get the id of the task.
        let task_id = task.id.as_str();

        // Convert the header.
        let request_header: HeaderMap = (&request.request_header)
            .try_into()
            .or_err(ErrorType::ParseError)?;

        // Initialize the finished pieces.
        let mut finished_pieces: Vec<metadata::Piece> = Vec::new();

        // Download the piece from the local.
        let mut join_set = JoinSet::new();
        let semaphore = Arc::new(Semaphore::new(
            self.config.download.back_to_source_concurrent_piece_count as usize,
        ));

        // Initialize the interrupt. If a piece fails, stop dispatching the remaining pieces.
        let interrupt = Arc::new(AtomicBool::new(false));
        for interested_piece in interested_pieces {
            async fn download_from_source(
                task_id: String,
                host_id: String,
                peer_id: String,
                number: u32,
                url: String,
                offset: u64,
                length: u64,
                request_header: HeaderMap,
                is_prefetch: bool,
                need_piece_content: bool,
                piece_manager: Arc<piece::Piece>,
                download_progress_tx: Sender<Result<DownloadTaskResponse, Status>>,
                in_stream_tx: Sender<AnnouncePeerRequest>,
                object_storage: Option<ObjectStorage>,
                hdfs: Option<Hdfs>,
                hugging_face: Option<HuggingFace>,
                model_scope: Option<ModelScope>,
                open_csg: Option<OpenCsg>,
                permit: OwnedSemaphorePermit,
            ) -> ClientResult<metadata::Piece> {
                let piece_id = piece_manager.id(task_id.as_str(), number);
                debug!("start to download piece {} from source", piece_id);

                let metadata = piece_manager
                    .download_from_source(
                        piece_id.as_str(),
                        task_id.as_str(),
                        number,
                        url.as_str(),
                        offset,
                        length,
                        request_header,
                        is_prefetch,
                        object_storage,
                        hdfs,
                        hugging_face,
                        model_scope,
                        open_csg,
                    )
                    .await?;

                // Release the permit once the piece is written, so a slow scheduler does not stall
                // the other pieces. Keep it while the piece content is held in memory.
                if !need_piece_content {
                    drop(permit);
                }

                // Construct the piece.
                let piece = Piece {
                    number: metadata.number,
                    parent_id: metadata.parent_id.clone(),
                    offset: metadata.offset,
                    length: metadata.length,
                    digest: metadata.digest.clone(),
                    content: None,
                    traffic_type: Some(TrafficType::BackToSource as i32),
                    cost: metadata.prost_cost(),
                    created_at: Some(prost_wkt_types::Timestamp::from(metadata.created_at)),
                };

                // If need_piece_content is true, read the piece content from the local.
                if need_piece_content {
                    let mut reader = piece_manager
                        .download_from_local_into_range_reader(
                            piece_id.as_str(),
                            task_id.as_str(),
                            metadata.length,
                            None,
                        )
                        .await
                        .inspect_err(|err| {
                            error!("read piece {} failed: {:?}", piece_id, err);
                        })?;

                    let mut content = vec![0; metadata.length as usize];
                    reader.read_exact(&mut content).await.inspect_err(|err| {
                        error!("read piece {} failed: {:?}", piece_id, err);
                    })?;

                    let piece = Piece {
                        content: Some(content),
                        ..piece.clone()
                    };

                    // Piece content must be delivered to dfget: the piece is already marked as
                    // finished and will not be re-sent, so propagate any send failure to abort
                    // the download instead of silently losing the content.
                    download_progress_tx
                        .send(Ok(DownloadTaskResponse {
                            host_id: host_id.to_string(),
                            task_id: task_id.to_string(),
                            peer_id: peer_id.to_string(),
                            response: Some(
                                download_task_response::Response::DownloadPieceFinishedResponse(
                                    dfdaemon::v2::DownloadPieceFinishedResponse {
                                        piece: Some(piece),
                                    },
                                ),
                            ),
                        }))
                        .await
                        .map_err(|err| {
                            error!(
                                "send DownloadPieceFinishedResponse for piece {} failed: {:?}",
                                piece_id, err
                            );

                            err
                        })?;
                } else {
                    download_progress_tx
                        .send(Ok(DownloadTaskResponse {
                            host_id: host_id.to_string(),
                            task_id: task_id.to_string(),
                            peer_id: peer_id.to_string(),
                            response: Some(
                                download_task_response::Response::DownloadPieceFinishedResponse(
                                    dfdaemon::v2::DownloadPieceFinishedResponse {
                                        piece: Some(piece.clone()),
                                    },
                                ),
                            ),
                        }))
                        .await
                        .unwrap_or_else(|err| {
                            error!(
                                "send DownloadPieceFinishedResponse for piece {} failed: {:?}",
                                piece_id, err
                            );
                        });
                }

                // Send the download piece finished request.
                in_stream_tx
                        .send_timeout(
                            AnnouncePeerRequest {
                                host_id: host_id.to_string(),
                                task_id: task_id.to_string(),
                                peer_id: peer_id.to_string(),
                                request: Some(
                                    announce_peer_request::Request::DownloadPieceBackToSourceFinishedRequest(
                                        DownloadPieceBackToSourceFinishedRequest {
                                            piece: Some(piece),
                                        },
                                    ),
                                ),
                            },
                            REQUEST_TIMEOUT,
                        )
                        .await.unwrap_or_else(|err| {
                            error!("send DownloadPieceBackToSourceFinishedRequest for piece {} failed: {:?}", piece_id, err);
                        });

                debug!("finished piece {} from source", piece_id);
                Ok(metadata)
            }

            let task_id = task_id.to_string();
            let host_id = host_id.to_string();
            let peer_id = peer_id.to_string();
            let url = request.url.clone();
            let request_header = request_header.clone();
            let piece_manager = self.piece.clone();
            let download_progress_tx = download_progress_tx.clone();
            let in_stream_tx = in_stream_tx.clone();
            let object_storage = request.object_storage.clone();
            let hdfs = request.hdfs.clone();
            let hugging_face = request.hugging_face.clone();
            let model_scope = request.model_scope.clone();
            let open_csg = request.open_csg.clone();
            let permit = semaphore.clone().acquire_owned().await.unwrap();
            if interrupt.load(Ordering::SeqCst) {
                debug!("interrupt dispatching the pieces");
                break;
            }

            let interrupt = interrupt.clone();
            join_set.spawn(
                async move {
                    download_from_source(
                        task_id,
                        host_id,
                        peer_id,
                        interested_piece.number,
                        url,
                        interested_piece.offset,
                        interested_piece.length,
                        request_header,
                        request.is_prefetch,
                        request.need_piece_content,
                        piece_manager,
                        download_progress_tx,
                        in_stream_tx,
                        object_storage,
                        hdfs,
                        hugging_face,
                        model_scope,
                        open_csg,
                        permit,
                    )
                    .await
                    .inspect_err(|_| interrupt.store(true, Ordering::SeqCst))
                }
                .in_current_span(),
            );
        }

        // Wait for the pieces to be downloaded.
        while let Some(message) = join_set
            .join_next()
            .await
            .transpose()
            .or_err(ErrorType::AsyncRuntimeError)?
        {
            match message {
                Ok(metadata) => {
                    // Store the finished piece.
                    finished_pieces.push(metadata.clone());
                }
                Err(Error::BackendError(err)) => {
                    join_set.shutdown().await;

                    // Send the download piece http failed request.
                    in_stream_tx.send_timeout(AnnouncePeerRequest {
                                    host_id: host_id.to_string(),
                                    task_id: task_id.to_string(),
                                    peer_id: peer_id.to_string(),
                                    request: Some(announce_peer_request::Request::DownloadPieceBackToSourceFailedRequest(
                                            DownloadPieceBackToSourceFailedRequest{
                                                piece_number: None,
                                                response: Some(download_piece_back_to_source_failed_request::Response::Backend(
                                                        Backend{
                                                            message: err.message.clone(),
                                                            header: headermap_to_hashmap(&err.header.clone().unwrap_or_default()),
                                                            status_code: err.status_code.map(|code| code.as_u16() as i32),
                                                        }
                                                )),
                                            }
                                    )),
                                }, REQUEST_TIMEOUT)
                                .await
                                .unwrap_or_else(|err| error!("send DownloadPieceBackToSourceFailedRequest error: {:?}", err));

                    // If the backend error with source, return the error.
                    // It will stop the download from the source with scheduler
                    // and download from the source directly from beginning.
                    return Err(Error::BackendError(err));
                }
                Err(Error::SendTimeout) => {
                    join_set.shutdown().await;

                    // Send the download piece failed request.
                    in_stream_tx.send_timeout(AnnouncePeerRequest {
                                    host_id: host_id.to_string(),
                                    task_id: task_id.to_string(),
                                    peer_id: peer_id.to_string(),
                                    request: Some(announce_peer_request::Request::DownloadPieceBackToSourceFailedRequest(
                                            DownloadPieceBackToSourceFailedRequest{
                                                piece_number: None,
                                                response: Some(download_piece_back_to_source_failed_request::Response::Unknown(
                                                        Unknown{
                                                            message: Some("send timeout".to_string()),
                                                        }
                                                )),
                                            }
                                    )),
                                }, REQUEST_TIMEOUT)
                                .await
                                .unwrap_or_else(|err| error!("send DownloadPieceBackToSourceFailedRequest error: {:?}", err));

                    // If the send timeout with scheduler or download progress, return
                    // the finished pieces. It will stop the download from the source with
                    // scheduler and download from the source directly from middle.
                    return Ok(finished_pieces);
                }
                Err(err) => {
                    join_set.shutdown().await;

                    // Send the download piece failed request.
                    in_stream_tx.send_timeout(AnnouncePeerRequest {
                                    host_id: host_id.to_string(),
                                    task_id: task_id.to_string(),
                                    peer_id: peer_id.to_string(),
                                    request: Some(announce_peer_request::Request::DownloadPieceBackToSourceFailedRequest(
                                            DownloadPieceBackToSourceFailedRequest{
                                                piece_number: None,
                                                response: Some(download_piece_back_to_source_failed_request::Response::Unknown(
                                                        Unknown{
                                                            message: Some(err.to_string()),
                                                        }
                                                )),
                                            }
                                    )),
                                }, REQUEST_TIMEOUT)
                                .await
                                .unwrap_or_else(|err| error!("send DownloadPieceBackToSourceFailedRequest error: {:?}", err));

                    // If the unknown error, return the error.
                    // It will stop the download from the source with scheduler
                    // and download from the source directly from beginning.
                    return Err(err);
                }
            }
        }

        Ok(finished_pieces)
    }

    /// Downloads a partial task from a local.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip_all)]
    async fn download_partial_from_local(
        &self,
        task: &metadata::Task,
        host_id: &str,
        peer_id: &str,
        need_piece_content: bool,
        interested_pieces: Vec<metadata::Piece>,
        download_progress_tx: Sender<Result<DownloadTaskResponse, Status>>,
    ) -> ClientResult<Vec<metadata::Piece>> {
        // Get the id of the task.
        let task_id = task.id.as_str();

        // Initialize the finished pieces.
        let mut finished_pieces: Vec<metadata::Piece> = Vec::new();

        // Get the metadata of the interested pieces from the local storage in a batch.
        let piece_ids: Vec<String> = interested_pieces
            .iter()
            .map(|interested_piece| self.piece.id(task_id, interested_piece.number))
            .collect();

        let pieces = self
            .piece
            .get_by_ids(&piece_ids.iter().map(String::as_str).collect::<Vec<_>>())
            .unwrap_or_else(|err| {
                error!("get pieces from local storage error: {:?}", err);
                vec![None; piece_ids.len()]
            });

        // Download the piece from the local.
        for ((piece_id, piece), interested_piece) in
            piece_ids.iter().zip(pieces).zip(interested_pieces.iter())
        {
            // Get the piece metadata from the local storage.
            let piece = match piece {
                Some(piece) => piece,
                None => {
                    debug!("piece {} not found in local storage", piece_id);
                    continue;
                }
            };

            if !piece.is_finished() {
                debug!("piece {} is not finished, skip it", piece_id);
                continue;
            }

            // Fake the download from the local.
            self.piece.download_from_local(piece.length);
            debug!("finished piece {} from local", piece_id,);

            // Construct the piece.
            let piece = Piece {
                number: piece.number,
                parent_id: None,
                offset: piece.offset,
                length: piece.length,
                digest: piece.digest.clone(),
                content: None,
                traffic_type: Some(TrafficType::LocalPeer as i32),
                cost: piece.prost_cost(),
                created_at: Some(prost_wkt_types::Timestamp::from(piece.created_at)),
            };

            // If need_piece_content is true, read the piece content from the local.
            if need_piece_content {
                let mut reader = self
                    .piece
                    .download_from_local_into_range_reader(
                        piece_id.as_str(),
                        task_id,
                        piece.length,
                        None,
                    )
                    .await
                    .inspect_err(|err| {
                        error!("read piece {} failed: {:?}", piece_id, err);
                    })?;

                let mut content = vec![0; piece.length as usize];
                reader.read_exact(&mut content).await.inspect_err(|err| {
                    error!("read piece {} failed: {:?}", piece_id, err);
                })?;

                let piece = Piece {
                    content: Some(content),
                    ..piece.clone()
                };

                // Piece content must be delivered to dfget: the piece is already marked as
                // finished and will not be re-sent, so propagate any send failure to abort
                // the download instead of silently losing the content.
                download_progress_tx
                    .send(Ok(DownloadTaskResponse {
                        host_id: host_id.to_string(),
                        task_id: task_id.to_string(),
                        peer_id: peer_id.to_string(),
                        response: Some(
                            download_task_response::Response::DownloadPieceFinishedResponse(
                                dfdaemon::v2::DownloadPieceFinishedResponse { piece: Some(piece) },
                            ),
                        ),
                    }))
                    .await
                    .map_err(|err| {
                        error!(
                            "send DownloadPieceFinishedResponse for piece {} failed: {:?}",
                            piece_id, err
                        );

                        err
                    })?;
            } else {
                download_progress_tx
                    .send(Ok(DownloadTaskResponse {
                        host_id: host_id.to_string(),
                        task_id: task_id.to_string(),
                        peer_id: peer_id.to_string(),
                        response: Some(
                            download_task_response::Response::DownloadPieceFinishedResponse(
                                dfdaemon::v2::DownloadPieceFinishedResponse { piece: Some(piece) },
                            ),
                        ),
                    }))
                    .await
                    .unwrap_or_else(|err| {
                        error!(
                            "send DownloadPieceFinishedResponse for piece {} failed: {:?}",
                            piece_id, err
                        );
                    });
            }

            // Store the finished piece.
            finished_pieces.push(interested_piece.clone());
        }

        Ok(finished_pieces)
    }

    /// Waits for the interested pieces being downloaded by other concurrent downloads
    /// of the same task (e.g. the prefetch) to be written to the local storage, and
    /// downloads the finished ones from the local storage. Stops when all interested
    /// pieces are finished, none of the remaining pieces is in-flight, or the wait
    /// timeout is exceeded.
    #[instrument(skip_all)]
    async fn wait_for_in_flight_pieces(
        &self,
        task: &metadata::Task,
        host_id: &str,
        peer_id: &str,
        need_piece_content: bool,
        interested_pieces: Vec<metadata::Piece>,
        download_progress_tx: Sender<Result<DownloadTaskResponse, Status>>,
    ) -> ClientResult<Vec<metadata::Piece>> {
        // Get the id of the task.
        let task_id = task.id.as_str();

        // Initialize the finished pieces.
        let mut finished_pieces: Vec<metadata::Piece> = Vec::new();
        let mut interested_pieces = interested_pieces;

        // Total timeout for waiting for the in-flight pieces to be written to the
        // local storage.
        let wait_timeout = tokio::time::sleep(DEFAULT_WAIT_FOR_IN_FLIGHT_PIECE_TIMEOUT);
        tokio::pin!(wait_timeout);

        loop {
            // Subscribe to the completion of the interested pieces before checking
            // the local storage, so completions signaled during the check are not
            // missed. The completion notifier is registered when the piece download
            // starts and removed when it completes, so the pieces without a
            // notifier are not in-flight and will not be written to the local
            // storage soon.
            let notifiers: Vec<(u32, Arc<Notify>)> = interested_pieces
                .iter()
                .filter_map(|interested_piece| {
                    self.storage
                        .in_flight_piece_notifier(
                            self.piece.id(task_id, interested_piece.number).as_str(),
                        )
                        .map(|notifier| (interested_piece.number, notifier))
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

            // Download the pieces from the local.
            let partial_finished_pieces = self
                .download_partial_from_local(
                    task,
                    host_id,
                    peer_id,
                    need_piece_content,
                    interested_pieces.clone(),
                    download_progress_tx.clone(),
                )
                .await?;

            // Remove the finished pieces from the pieces.
            interested_pieces = self.piece.remove_finished_from_interested(
                partial_finished_pieces.clone(),
                interested_pieces,
            );

            // Merge the finished pieces.
            finished_pieces = self
                .piece
                .merge_finished_pieces(finished_pieces, partial_finished_pieces);

            // If all pieces are finished, return.
            if interested_pieces.is_empty() {
                debug!("wait in-flight pieces finished success");
                return Ok(finished_pieces);
            }

            // Keep only the subscriptions of the remaining interested pieces.
            notifieds.retain(|(number, _)| {
                interested_pieces
                    .iter()
                    .any(|interested_piece| interested_piece.number == *number)
            });

            // Stop waiting if none of the remaining interested pieces is in-flight.
            if notifieds.is_empty() {
                return Ok(finished_pieces);
            }

            // Wait for any of the in-flight pieces to complete, then collect it
            // from the local storage in the next iteration.
            tokio::select! {
                _ = select_all(notifieds.iter_mut().map(|(_, notified)| notified)) => {}
                _ = &mut wait_timeout => {
                    return Ok(finished_pieces);
                }
            }
        }
    }

    /// Downloads a partial task from the source.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip_all)]
    async fn download_partial_from_source(
        &self,
        task: &metadata::Task,
        host_id: &str,
        peer_id: &str,
        interested_pieces: Vec<metadata::Piece>,
        request: Download,
        download_progress_tx: Sender<Result<DownloadTaskResponse, Status>>,
    ) -> ClientResult<Vec<metadata::Piece>> {
        // Get the id of the task.
        let task_id = task.id.as_str();

        // Convert the header.
        let request_header: HeaderMap = (&request.request_header)
            .try_into()
            .or_err(ErrorType::ParseError)?;

        // Initialize the finished pieces.
        let mut finished_pieces: Vec<metadata::Piece> = Vec::new();

        // Download the pieces.
        let mut join_set = JoinSet::new();
        let semaphore = Arc::new(Semaphore::new(
            self.config.download.back_to_source_concurrent_piece_count as usize,
        ));

        // Initialize the interrupt. If a piece fails, stop dispatching the remaining pieces.
        let interrupt = Arc::new(AtomicBool::new(false));
        for interested_piece in interested_pieces.clone() {
            async fn download_from_source(
                task_id: String,
                host_id: String,
                peer_id: String,
                number: u32,
                url: String,
                offset: u64,
                length: u64,
                request_header: HeaderMap,
                is_prefetch: bool,
                need_piece_content: bool,
                piece_manager: Arc<piece::Piece>,
                download_progress_tx: Sender<Result<DownloadTaskResponse, Status>>,
                object_storage: Option<ObjectStorage>,
                hdfs: Option<Hdfs>,
                hugging_face: Option<HuggingFace>,
                model_scope: Option<ModelScope>,
                open_csg: Option<OpenCsg>,
            ) -> ClientResult<metadata::Piece> {
                let piece_id = piece_manager.id(task_id.as_str(), number);
                debug!("start to download piece {} from source", piece_id);

                let metadata = piece_manager
                    .download_from_source(
                        piece_id.as_str(),
                        task_id.as_str(),
                        number,
                        url.as_str(),
                        offset,
                        length,
                        request_header,
                        is_prefetch,
                        object_storage,
                        hdfs,
                        hugging_face,
                        model_scope,
                        open_csg,
                    )
                    .await?;

                // Construct the piece.
                let piece = Piece {
                    number: metadata.number,
                    parent_id: None,
                    offset: metadata.offset,
                    length: metadata.length,
                    digest: metadata.digest.clone(),
                    content: None,
                    traffic_type: Some(TrafficType::BackToSource as i32),
                    cost: metadata.prost_cost(),
                    created_at: Some(prost_wkt_types::Timestamp::from(metadata.created_at)),
                };

                // If need_piece_content is true, read the piece content from the local.
                if need_piece_content {
                    let mut reader = piece_manager
                        .download_from_local_into_range_reader(
                            piece_id.as_str(),
                            task_id.as_str(),
                            piece.length,
                            None,
                        )
                        .await
                        .inspect_err(|err| {
                            error!("read piece {} failed: {:?}", piece_id, err);
                        })?;

                    let mut content = vec![0; piece.length as usize];
                    reader.read_exact(&mut content).await.inspect_err(|err| {
                        error!("read piece {} failed: {:?}", piece_id, err);
                    })?;

                    let piece = Piece {
                        content: Some(content),
                        ..piece.clone()
                    };

                    // Piece content must be delivered to dfget: the piece is already marked as
                    // finished and will not be re-sent, so propagate any send failure to abort
                    // the download instead of silently losing the content.
                    download_progress_tx
                        .send(Ok(DownloadTaskResponse {
                            host_id: host_id.to_string(),
                            task_id: task_id.to_string(),
                            peer_id: peer_id.to_string(),
                            response: Some(
                                download_task_response::Response::DownloadPieceFinishedResponse(
                                    dfdaemon::v2::DownloadPieceFinishedResponse {
                                        piece: Some(piece),
                                    },
                                ),
                            ),
                        }))
                        .await
                        .map_err(|err| {
                            error!(
                                "send DownloadPieceFinishedResponse for piece {} failed: {:?}",
                                piece_id, err
                            );

                            err
                        })?;
                } else {
                    download_progress_tx
                        .send(Ok(DownloadTaskResponse {
                            host_id: host_id.to_string(),
                            task_id: task_id.to_string(),
                            peer_id: peer_id.to_string(),
                            response: Some(
                                download_task_response::Response::DownloadPieceFinishedResponse(
                                    dfdaemon::v2::DownloadPieceFinishedResponse {
                                        piece: Some(piece),
                                    },
                                ),
                            ),
                        }))
                        .await
                        .unwrap_or_else(|err| {
                            error!(
                                "send DownloadPieceFinishedResponse for piece {} failed: {:?}",
                                piece_id, err
                            );
                        });
                }

                debug!("finished piece {} from source", piece_id);
                Ok(metadata)
            }

            let task_id = task_id.to_string();
            let host_id = host_id.to_string();
            let peer_id = peer_id.to_string();
            let url = request.url.clone();
            let request_header = request_header.clone();
            let piece_manager = self.piece.clone();
            let download_progress_tx = download_progress_tx.clone();
            let object_storage = request.object_storage.clone();
            let hdfs = request.hdfs.clone();
            let hugging_face = request.hugging_face.clone();
            let model_scope = request.model_scope.clone();
            let open_csg = request.open_csg.clone();
            let permit = semaphore.clone().acquire_owned().await.unwrap();
            if interrupt.load(Ordering::SeqCst) {
                debug!("interrupt dispatching the pieces");
                break;
            }

            let interrupt = interrupt.clone();
            join_set.spawn(
                async move {
                    let _permit = permit;
                    download_from_source(
                        task_id,
                        host_id,
                        peer_id,
                        interested_piece.number,
                        url,
                        interested_piece.offset,
                        interested_piece.length,
                        request_header,
                        request.is_prefetch,
                        request.need_piece_content,
                        piece_manager,
                        download_progress_tx,
                        object_storage,
                        hdfs,
                        hugging_face,
                        model_scope,
                        open_csg,
                    )
                    .await
                    .inspect_err(|_| interrupt.store(true, Ordering::SeqCst))
                }
                .in_current_span(),
            );
        }

        // Wait for the pieces to be downloaded.
        while let Some(message) = join_set
            .join_next()
            .await
            .transpose()
            .or_err(ErrorType::AsyncRuntimeError)?
        {
            match message {
                Ok(metadata) => {
                    // Store the finished piece.
                    finished_pieces.push(metadata.clone());
                }
                Err(err) => {
                    join_set.shutdown().await;

                    // If the download failed from the source, return the error.
                    // It will stop the download from the source.
                    return Err(err);
                }
            }
        }

        // Check if all pieces are downloaded.
        if finished_pieces.len() != interested_pieces.len() {
            // If not all pieces are downloaded, return an error.
            return Err(Error::Unknown(
                "not all pieces are downloaded from source".to_string(),
            ));
        }

        return Ok(finished_pieces);
    }

    /// Returns the task metadata from scheduler.
    #[instrument(skip_all)]
    pub async fn stat(&self, task_id: &str, host_id: &str) -> ClientResult<CommonTask> {
        self.scheduler_client
            .stat_task(StatTaskRequest {
                host_id: host_id.to_string(),
                task_id: task_id.to_string(),
            })
            .await
            .inspect_err(|err| {
                error!("stat task failed: {}", err);
            })
    }

    /// Returns the task metadata from local storage.
    #[instrument(skip_all)]
    pub async fn stat_local(&self, task_id: &str) -> ClientResult<StatLocalTaskResponse> {
        let Some(task) = self.get(task_id).inspect_err(|err| {
            error!("get task {} from local storage error: {:?}", task_id, err);
        })?
        else {
            return Err(Error::TaskNotFound(task_id.to_owned()));
        };

        Ok(StatLocalTaskResponse {
            task_id: task.id,
            piece_length: task.piece_length,
            content_length: task.content_length,
            response_header: task.response_header,
            uploading_count: task.uploading_count as u64,
            uploaded_count: task.uploaded_count,
            created_at: Some(task.created_at.into()),
            updated_at: Some(task.updated_at.into()),
            prefetched_at: task.prefetched_at.map(Into::into),
            failed_at: task.failed_at.map(Into::into),
            finished_at: task.finished_at.map(Into::into),
        })
    }

    /// Returns the task metadata from the parents that have downloaded the task, which are
    /// listed by the scheduler without registering a peer.
    #[instrument(skip_all)]
    pub async fn stat_from_parents(&self, task_id: &str) -> ClientResult<metadata::Task> {
        // List the parents from the scheduler, only the first page is used.
        let response = self
            .scheduler_client
            .list_peers(ListPeersRequest {
                task_id: Some(task_id.to_string()),
                page_size: Some(PAGE_SIZE),
                page_token: None,
            })
            .await?;

        // Stat the task from the parents in order, until one of them has the content
        // length and the piece length.
        let parent_hosts = response.peers.into_iter().filter_map(|parent| parent.host);
        for parent_host in parent_hosts {
            let dfdaemon_upload_client = match DfdaemonUploadClient::new(
                self.config.clone(),
                format_url(
                    self.config.upload.client.scheme(),
                    IpAddr::from_str(&parent_host.ip)?,
                    parent_host.port as u16,
                ),
                false,
            )
            .await
            {
                Ok(client) => client,
                Err(err) => {
                    error!("failed to connect to parent {}: {}", parent_host.id, err);
                    continue;
                }
            };

            match dfdaemon_upload_client
                .stat_local_task(StatLocalTaskRequest {
                    task_id: task_id.to_string(),
                    remote_ip: self.config.host.ip.map(|ip| ip.to_string()),
                })
                .await
            {
                Ok(response)
                    if response.content_length.is_some() && response.piece_length.is_some() =>
                {
                    info!("stat task from parent {}", parent_host.id);
                    return Ok(metadata::Task {
                        id: response.task_id,
                        piece_length: response.piece_length,
                        content_length: response.content_length,
                        response_header: response.response_header,
                        ..Default::default()
                    });
                }
                Ok(_) => warn!("parent {} does not know the content length", parent_host.id),
                Err(err) => warn!("stat task from parent {} failed: {}", parent_host.id, err),
            }
        }

        Err(Error::TaskNotFound(task_id.to_string()))
    }

    /// Returns the tasks from local storage.
    #[instrument(skip_all)]
    pub async fn list_local(&self) -> ClientResult<ListLocalTasksResponse> {
        let tasks = self.storage.get_tasks().inspect_err(|err| {
            error!("list tasks from local storage error: {:?}", err);
        })?;

        Ok(ListLocalTasksResponse {
            tasks: tasks
                .into_iter()
                .map(|task| StatLocalTaskResponse {
                    task_id: task.id,
                    piece_length: task.piece_length,
                    content_length: task.content_length,
                    response_header: task.response_header,
                    uploading_count: task.uploading_count as u64,
                    uploaded_count: task.uploaded_count,
                    created_at: Some(task.created_at.into()),
                    updated_at: Some(task.updated_at.into()),
                    prefetched_at: task.prefetched_at.map(Into::into),
                    failed_at: task.failed_at.map(Into::into),
                    finished_at: task.finished_at.map(Into::into),
                })
                .collect(),
        })
    }

    /// Delete a task and reclaim local storage.
    #[instrument(skip_all)]
    pub async fn delete(&self, task_id: &str, host_id: &str) -> ClientResult<()> {
        let task = self.get(task_id).inspect_err(|err| {
            error!("get task {} from local storage error: {:?}", task_id, err);
        })?;

        match task {
            Some(task) => {
                self.storage.delete_task(task.id.as_str()).await;

                self.scheduler_client
                    .delete_task(DeleteTaskRequest {
                        host_id: host_id.to_string(),
                        task_id: task_id.to_string(),
                    })
                    .await
                    .inspect_err(|err| {
                        error!("delete task {} failed from scheduler: {:?}", task_id, err);
                    })?;

                info!("delete task {} from local storage", task.id);
                Ok(())
            }
            None => {
                error!("delete task {} not found", task_id);
                Err(Error::TaskNotFound(task_id.to_owned()))
            }
        }
    }

    /// Deletes the tasks of the image which are not referenced by other images, and
    /// deletes the peers of the deleted tasks from the scheduler in the background. All
    /// the platforms of the image are deleted if the platform is none.
    #[instrument(skip_all)]
    pub async fn delete_image(
        &self,
        image_id: &str,
        platform: Option<&str>,
        host_id: &str,
    ) -> ClientResult<DeleteImageResponse> {
        let (deleted_task_ids, retained_task_ids) =
            self.storage.delete_image(image_id, platform).await?;

        // Spawn to delete the peers from the scheduler, so the unavailable scheduler does
        // not block the deletion, and the failure does not fail the deletion like the
        // garbage collector.
        let scheduler_client = self.scheduler_client.clone();
        let host_id = host_id.to_string();
        let task_ids = deleted_task_ids.clone();
        tokio::spawn(
            async move {
                for task_id in task_ids {
                    scheduler_client
                        .delete_task(DeleteTaskRequest {
                            host_id: host_id.clone(),
                            task_id: task_id.clone(),
                        })
                        .await
                        .unwrap_or_else(|err| {
                            error!("delete task {} from scheduler failed: {}", task_id, err);
                        });
                }
            }
            .in_current_span(),
        );

        info!(
            "delete image {} {:?}, deleted tasks: {:?}, retained tasks: {:?}",
            image_id, platform, deleted_task_ids, retained_task_ids
        );

        Ok(DeleteImageResponse {
            deleted_task_ids,
            retained_task_ids,
        })
    }

    /// Delete a local task and reclaim local storage.
    #[instrument(skip_all)]
    pub async fn delete_local(&self, task_id: &str) -> ClientResult<()> {
        let task = self.get(task_id).inspect_err(|err| {
            error!("get task {} from local storage error: {:?}", task_id, err);
        })?;

        match task {
            Some(task) => {
                self.storage.delete_task(task.id.as_str()).await;
                info!("delete task {} from local storage", task.id);
                Ok(())
            }
            None => {
                error!("delete task task {} not found", task_id);
                Err(Error::TaskNotFound(task_id.to_owned()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dynconfig::Dynconfig;
    use dragonfly_api::common::v2::Host;
    use dragonfly_api::scheduler::v2::{
        AnnouncePeerResponse, NeedBackToSourceResponse, NormalTaskResponse,
    };
    use futures::future::BoxFuture;
    use std::convert::Infallible;
    use std::task::{Context, Poll};
    use tempfile::tempdir;
    use tokio::net::TcpListener;
    use tokio::time::timeout;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::body::Body;

    /// A scheduler that only serves AnnouncePeer. It schedules the peer to the parent, and
    /// lets the peer download from the source once the peer reschedules.
    #[derive(Clone)]
    struct MockScheduler {
        parent: Peer,
        requests: mpsc::UnboundedSender<announce_peer_request::Request>,
    }

    impl tonic::server::NamedService for MockScheduler {
        const NAME: &'static str = "scheduler.v2.Scheduler";
    }

    impl tower::Service<http::Request<Body>> for MockScheduler {
        type Response = http::Response<Body>;
        type Error = Infallible;
        type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<Body>) -> Self::Future {
            let scheduler = self.clone();
            Box::pin(async move {
                let codec = tonic_prost::ProstCodec::default();
                Ok(tonic::server::Grpc::new(codec)
                    .streaming(scheduler, request)
                    .await)
            })
        }
    }

    impl tonic::server::StreamingService<AnnouncePeerRequest> for MockScheduler {
        type Response = AnnouncePeerResponse;
        type ResponseStream = ReceiverStream<Result<AnnouncePeerResponse, Status>>;
        type Future = BoxFuture<'static, Result<tonic::Response<Self::ResponseStream>, Status>>;

        fn call(
            &mut self,
            request: Request<tonic::Streaming<AnnouncePeerRequest>>,
        ) -> Self::Future {
            use announce_peer_request::Request::*;

            let scheduler = self.clone();
            Box::pin(async move {
                let (tx, rx) = mpsc::channel(4);
                tokio::spawn(async move {
                    let mut stream = request.into_inner();
                    while let Ok(Some(message)) = stream.message().await {
                        let request = message.request.unwrap();
                        scheduler.requests.send(request.clone()).unwrap();

                        let response = match request {
                            RegisterPeerRequest(_) => {
                                announce_peer_response::Response::NormalTaskResponse(
                                    NormalTaskResponse {
                                        candidate_parents: vec![scheduler.parent.clone()],
                                    },
                                )
                            }
                            ReschedulePeerRequest(_) => {
                                announce_peer_response::Response::NeedBackToSourceResponse(
                                    NeedBackToSourceResponse::default(),
                                )
                            }
                            DownloadPeerFailedRequest(_)
                            | DownloadPeerBackToSourceFailedRequest(_) => return,
                            _ => continue,
                        };

                        tx.send(Ok(AnnouncePeerResponse {
                            response: Some(response),
                        }))
                        .await
                        .unwrap();
                    }
                });

                Ok(tonic::Response::new(ReceiverStream::new(rx)))
            })
        }
    }

    fn rate_limiter() -> Arc<RateLimiter> {
        Arc::new(RateLimiter::builder().initial(4096).max(4096).build())
    }

    #[tokio::test]
    async fn download_stops_without_rescheduling_when_the_client_is_gone() {
        let dir = tempdir().unwrap();

        // The parent accepts the connections without sending a piece, until it is stopped.
        let parent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let parent_port = parent.local_addr().unwrap().port() as i32;
        let parent = tokio::spawn(async move {
            let mut streams = Vec::new();
            while let Ok((stream, _)) = parent.accept().await {
                streams.push(stream);
            }
        });

        // The source must not be connected.
        let source = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let source_addr = source.local_addr().unwrap();

        let (requests_tx, mut requests_rx) = mpsc::unbounded_channel();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let scheduler_addr = listener.local_addr().unwrap();
        let (_health_reporter, health_service) = tonic_health::server::health_reporter();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(health_service)
                .add_service(MockScheduler {
                    parent: Peer {
                        id: "parent".to_string(),
                        host: Some(Host {
                            ip: "127.0.0.1".to_string(),
                            port: parent_port,
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    requests: requests_tx,
                })
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );

        let dynconfig_path = dir.path().join("dynconfig.yaml");
        std::fs::write(
            &dynconfig_path,
            format!("scheduler:\n  addrs:\n    - {scheduler_addr}\n"),
        )
        .unwrap();

        let mut config = Config::default();
        config.download.collected_piece_timeout = Duration::from_secs(1);
        let config = Arc::new(config);
        let (shutdown_complete_tx, _shutdown_complete_rx) = mpsc::unbounded_channel();
        let dynconfig = Dynconfig::new(
            config.clone(),
            dynconfig_path,
            shutdown::Shutdown::new(),
            shutdown_complete_tx.clone(),
        )
        .await
        .unwrap();

        let storage = Arc::new(
            Storage::new(config.clone(), dir.path(), dir.path().to_path_buf())
                .await
                .unwrap(),
        );
        let task_manager = Task::new(
            config.clone(),
            Arc::new(IDGenerator::new(
                "127.0.0.1".to_string(),
                "localhost".to_string(),
                false,
            )),
            storage.clone(),
            Arc::new(
                SchedulerClient::new(config.clone(), Arc::new(dynconfig))
                    .await
                    .unwrap(),
            ),
            Arc::new(BackendFactory::new(config.clone(), None).unwrap()),
            rate_limiter(),
            rate_limiter(),
            rate_limiter(),
            shutdown::Shutdown::new(),
            shutdown_complete_tx,
        )
        .unwrap();

        let task_id = "d3add1f66b0d0b8083f14479d6e181ec9e2b34cf07d4a1a2ee2fcf51d3a3f14a";
        let task = storage
            .download_task_started(task_id, 1024, 4096, None)
            .await
            .unwrap();

        let (download_progress_tx, download_progress_rx) = mpsc::channel(4);
        let download = tokio::spawn(async move {
            let request = Download {
                url: format!("http://{source_addr}/file"),
                scheduling_policy: SchedulingPolicy::Always as i32,
                ..Default::default()
            };

            task_manager
                .download(&task, "host", "peer", request, download_progress_tx)
                .await
        });

        // The client goes away while the peer is downloading from the parent.
        let mut requests = Vec::new();
        while !matches!(
            requests.last(),
            Some(announce_peer_request::Request::DownloadPeerStartedRequest(
                _
            ))
        ) {
            requests.push(requests_rx.recv().await.unwrap());
        }
        drop(download_progress_rx);
        parent.abort();

        let result = timeout(Duration::from_secs(10), download)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(result, Err(Error::DownloadCanceled)), "{result:?}");

        // The parent is not blocked, the scheduler only learns that the peer stopped.
        let request = requests_rx.recv().await.unwrap();
        assert!(
            matches!(
                request,
                announce_peer_request::Request::DownloadPeerFailedRequest(_)
            ),
            "{request:?}"
        );
        assert!(requests_rx.try_recv().is_err());
        assert!(timeout(Duration::from_millis(100), source.accept())
            .await
            .is_err());
        assert!(!storage.get_task(task_id).unwrap().unwrap().is_failed());
    }

    #[tokio::test]
    async fn delete_task_removes_the_task_from_storage() {
        let temp_dir = tempdir().unwrap();
        let log_dir = temp_dir.path().join("log");
        std::fs::create_dir_all(&log_dir).unwrap();

        let config = Arc::new(Config::default());
        let storage = Arc::new(
            Storage::new(config.clone(), temp_dir.path(), log_dir)
                .await
                .unwrap(),
        );

        let task_id = "non-existent-task-id";
        let task = storage.get_task(task_id).unwrap();
        assert!(task.is_none());

        let task_id = "test-task-id";
        storage
            .download_task_started(task_id, 1024, 4096, None)
            .await
            .unwrap();

        let task = storage.get_task(task_id).unwrap();
        assert!(task.is_some());

        storage.delete_task(task_id).await;
        let task = storage.get_task(task_id).unwrap();
        assert!(task.is_none());
    }
}
