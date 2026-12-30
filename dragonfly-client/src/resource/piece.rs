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

use super::*;
use chrono::Utc;
use dragonfly_api::common::v2::{
    Hdfs, HuggingFace, ModelScope, ObjectStorage, OpenCsg, Range, TrafficType,
};
use dragonfly_client_backend::{BackendFactory, GetRequest};
use dragonfly_client_config::dfdaemon::Config;
use dragonfly_client_core::{error::BackendError, Error, Result};
use dragonfly_client_metric::{
    collect_backend_request_failure_metrics, collect_backend_request_finished_metrics,
    collect_backend_request_started_metrics, collect_download_piece_duration_metrics,
    collect_download_piece_traffic_metrics,
};
use dragonfly_client_storage::{client::PieceContentStream, io::RangeReader, metadata, Storage};
use dragonfly_client_util::net::format_socket_addr;
use futures::StreamExt;
use leaky_bucket::RateLimiter;
use reqwest::header::HeaderMap;
use std::collections::HashMap;
use std::net::IpAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufRead, AsyncRead, AsyncReadExt};
use tokio::sync::Notify;
use tracing::{debug, error, instrument, warn, Span};

/// The minimum piece length.
pub use dragonfly_client_config::MIN_PIECE_LENGTH;

/// The maximum piece length.
pub const MAX_PIECE_LENGTH: u64 = 64 * 1024 * 1024;

/// Sets the optimization strategy of piece length.
pub enum PieceLengthStrategy {
    /// OptimizeByFileLength optimizes the piece length by the file length.
    OptimizeByFileLength(u64),

    /// Sets the fixed piece length.
    FixedPieceLength(u64),
}

/// Represents a piece manager.
pub struct Piece {
    /// The configuration of the dfdaemon.
    config: Arc<Config>,

    /// The local storage.
    storage: Arc<Storage>,

    /// The TCP piece downloader.
    tcp_downloader: Arc<dyn piece_downloader::Downloader>,

    /// The QUIC piece downloader.
    quic_downloader: Arc<dyn piece_downloader::Downloader>,

    /// The backend factory.
    backend_factory: Arc<BackendFactory>,

    /// The rate limiter of the download speed in bytes per second.
    download_bandwidth_limiter: Arc<RateLimiter>,

    /// The rate limiter of the prefetch speed in bytes per second.
    prefetch_bandwidth_limiter: Arc<RateLimiter>,

    /// The rate limiter of the back to source speed in bytes per second.
    back_to_source_bandwidth_limiter: Arc<RateLimiter>,
}

/// Implements the piece manager.
impl Piece {
    /// Returns a new Piece.
    pub fn new(
        config: Arc<Config>,
        storage: Arc<Storage>,
        backend_factory: Arc<BackendFactory>,
        download_bandwidth_limiter: Arc<RateLimiter>,
        prefetch_bandwidth_limiter: Arc<RateLimiter>,
        back_to_source_bandwidth_limiter: Arc<RateLimiter>,
    ) -> Result<Self> {
        Ok(Self {
            config: config.clone(),
            storage,
            tcp_downloader: piece_downloader::DownloaderFactory::new("tcp", config.clone())?
                .build(),
            quic_downloader: piece_downloader::DownloaderFactory::new("quic", config)?.build(),
            backend_factory,
            download_bandwidth_limiter,
            prefetch_bandwidth_limiter,
            back_to_source_bandwidth_limiter,
        })
    }

    /// Generates a new piece id.
    #[inline]
    pub fn id(&self, task_id: &str, number: u32) -> String {
        self.storage.piece_id(task_id, number)
    }

    /// Gets a piece from the local storage.
    pub fn get(&self, piece_id: &str) -> Result<Option<metadata::Piece>> {
        self.storage.get_piece(piece_id)
    }

    /// Gets the metadata of the pieces by the piece ids from the local
    /// storage, returning the pieces in the order of the ids.
    pub fn get_by_ids(&self, piece_ids: &[&str]) -> Result<Vec<Option<metadata::Piece>>> {
        self.storage.get_pieces_by_ids(piece_ids)
    }

    /// Gets all pieces of a task from the local storage.
    pub fn get_all(&self, task_id: &str) -> Result<Vec<metadata::Piece>> {
        self.storage.get_pieces(task_id)
    }

    /// Returns the completion notifier of the in-flight piece, or `None` if the
    /// piece is not being downloaded by this process.
    pub fn in_flight_notifier(&self, piece_id: &str) -> Option<Arc<Notify>> {
        self.storage.in_flight_piece_notifier(piece_id)
    }

    /// Calculates the interested pieces by content_length and range.
    pub fn calculate_interested(
        &self,
        piece_length: u64,
        content_length: u64,
        range: Option<Range>,
    ) -> Result<Vec<metadata::Piece>> {
        // If content_length is 0, return empty piece.
        if content_length == 0 {
            return Ok(Vec::new());
        }

        // If range is not None, calculate the pieces by range.
        if let Some(range) = range {
            if range.length == 0 {
                error!("range length is 0");
                return Err(Error::InvalidParameter);
            }

            let mut number = 0;
            let mut offset = 0;
            let mut pieces: Vec<metadata::Piece> = Vec::new();
            loop {
                // If offset is greater than content_length, break the loop.
                if offset >= content_length {
                    let mut piece = pieces.pop().ok_or_else(|| {
                        error!("piece not found");
                        Error::InvalidParameter
                    })?;

                    piece.length = piece_length + content_length - offset;
                    pieces.push(piece);
                    break;
                }

                // If offset is greater than range.start + range.length, break the loop.
                if offset >= range.start + range.length {
                    break;
                }

                if offset + piece_length > range.start {
                    pieces.push(metadata::Piece {
                        number: number as u32,
                        offset,
                        length: piece_length,
                        digest: "".to_string(),
                        parent_id: None,
                        uploading_count: 0,
                        uploaded_count: 0,
                        updated_at: Utc::now().naive_utc(),
                        created_at: Utc::now().naive_utc(),
                        finished_at: None,
                    });
                }

                offset = (number + 1) * piece_length;
                number += 1;
            }

            debug!(
                "calculate interested pieces by range {:?}, content length: {:?}, piece length: {:?}, pieces: count {}, range [{}, {}]",
                range,
                content_length,
                piece_length,
                pieces.len(),
                pieces.first().map(|piece| piece.number).unwrap_or_default(),
                pieces.last().map(|piece| piece.number).unwrap_or_default()
            );
            return Ok(pieces);
        }

        // Calculate the pieces by content_length without range.
        let mut number = 0;
        let mut offset = 0;
        let mut pieces: Vec<metadata::Piece> = Vec::new();
        loop {
            // If offset is greater than content_length, break the loop.
            if offset >= content_length {
                let mut piece =
                    pieces
                        .pop()
                        .ok_or(Error::InvalidParameter)
                        .inspect_err(|_err| {
                            error!("piece not found");
                        })?;

                piece.length = piece_length + content_length - offset;
                pieces.push(piece);
                break;
            }

            pieces.push(metadata::Piece {
                number: number as u32,
                offset,
                length: piece_length,
                digest: "".to_string(),
                parent_id: None,
                uploading_count: 0,
                uploaded_count: 0,
                updated_at: Utc::now().naive_utc(),
                created_at: Utc::now().naive_utc(),
                finished_at: None,
            });

            offset = (number + 1) * piece_length;
            number += 1;
        }

        debug!(
            "calculate interested pieces by content length: {:?}, piece length: {:?}, pieces: count {}, range [{}, {}]",
            content_length,
            piece_length,
            pieces.len(),
            pieces.first().map(|piece| piece.number).unwrap_or_default(),
            pieces.last().map(|piece| piece.number).unwrap_or_default()
        );
        Ok(pieces)
    }

    /// Removes the finished pieces from interested pieces.
    #[instrument(level = "debug", skip_all)]
    pub fn remove_finished_from_interested(
        &self,
        finished_pieces: Vec<metadata::Piece>,
        interested_pieces: Vec<metadata::Piece>,
    ) -> Vec<metadata::Piece> {
        interested_pieces
            .iter()
            .filter(|piece| {
                !finished_pieces
                    .iter()
                    .any(|finished_piece| finished_piece.number == piece.number)
            })
            .cloned()
            .collect::<Vec<metadata::Piece>>()
    }

    /// Merges the finished pieces and has finished pieces.
    #[instrument(level = "debug", skip_all)]
    pub fn merge_finished_pieces(
        &self,
        finished_pieces: Vec<metadata::Piece>,
        old_finished_pieces: Vec<metadata::Piece>,
    ) -> Vec<metadata::Piece> {
        let mut pieces: HashMap<u32, metadata::Piece> = HashMap::new();
        for finished_piece in finished_pieces.into_iter() {
            pieces.insert(finished_piece.number, finished_piece);
        }

        for old_finished_piece in old_finished_pieces.into_iter() {
            pieces
                .entry(old_finished_piece.number)
                .or_insert(old_finished_piece);
        }

        pieces.into_values().collect()
    }

    /// Calculates the piece size by content_length.
    pub fn calculate_piece_length(&self, strategy: PieceLengthStrategy) -> u64 {
        // The maximum piece count. If the piece count is upper than
        // MAX_PIECE_COUNT, the piece length will be optimized by the file
        // length. When piece length became the MAX_PIECE_LENGTH, the piece
        // count probably will be upper than MAX_PIECE_COUNT.
        const MAX_PIECE_COUNT: u64 = 500;

        match strategy {
            PieceLengthStrategy::OptimizeByFileLength(content_length) => {
                let piece_length = (content_length as f64 / MAX_PIECE_COUNT as f64) as u64;
                let actual_piece_length = piece_length.next_power_of_two();

                match (
                    actual_piece_length > MIN_PIECE_LENGTH,
                    actual_piece_length < MAX_PIECE_LENGTH,
                ) {
                    (true, true) => actual_piece_length,
                    (_, false) => MAX_PIECE_LENGTH,
                    (false, _) => MIN_PIECE_LENGTH,
                }
            }
            PieceLengthStrategy::FixedPieceLength(piece_length) => piece_length,
        }
    }

    /// Calculates the piece count by piece_length and content_length.
    pub fn calculate_piece_count(&self, piece_length: u64, content_length: u64) -> u32 {
        (content_length as f64 / piece_length as f64).ceil() as u32
    }

    /// Downloads a single piece from local cache.
    #[instrument(level = "debug", skip_all, fields(piece_id))]
    pub async fn download_from_local_into_range_reader(
        &self,
        piece_id: &str,
        task_id: &str,
        length: u64,
        range: Option<Range>,
    ) -> Result<RangeReader> {
        // Span record the piece_id.
        Span::current().record("piece_id", piece_id);
        Span::current().record("piece_length", length);

        // Record the start time.
        let start_time = Instant::now();

        // Upload the piece content.
        let (_, reader) = self.storage.upload_piece(piece_id, task_id, range).await?;
        collect_download_piece_duration_metrics(&TrafficType::LocalPeer, start_time.elapsed());

        Ok(reader)
    }

    /// Downloads a single piece from local cache. Fake the download piece
    /// from the local cache, just collect the metrics.
    #[instrument(level = "debug", skip_all)]
    pub fn download_from_local(&self, length: u64) {
        collect_download_piece_traffic_metrics(&TrafficType::LocalPeer, length);
    }

    /// Downloads a single piece from a parent.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip_all, fields(piece_id))]
    pub async fn download_from_parent(
        &self,
        piece_id: &str,
        host_id: &str,
        task_id: &str,
        number: u32,
        offset: u64,
        length: u64,
        parent: piece_collector::CollectedParent,
        is_prefetch: bool,
    ) -> Result<metadata::Piece> {
        // Span record the piece_id.
        Span::current().record("piece_id", piece_id);
        Span::current().record("piece_length", length);

        // Wait for the in-flight piece before acquiring the rate limiters.
        if let Ok(piece) = self.storage.wait_for_piece_finished(piece_id).await {
            debug!("finished piece {} from local", piece_id);
            collect_download_piece_traffic_metrics(&TrafficType::LocalPeer, length);
            return Ok(piece);
        }

        // Acquire the rate limiters before claiming the piece, so the claim is
        // not held while waiting for tokens.
        if is_prefetch {
            self.prefetch_bandwidth_limiter
                .acquire(length as usize)
                .await;
        }

        self.download_bandwidth_limiter
            .acquire(length as usize)
            .await;

        // Record the start of downloading piece.
        let piece = self
            .storage
            .download_piece_started(piece_id, number, offset, length)
            .await?;

        // If the piece is downloaded by the other thread,
        // return the piece directly.
        if piece.is_finished() {
            debug!("finished piece {} from local", piece_id);
            collect_download_piece_traffic_metrics(&TrafficType::LocalPeer, length);
            return Ok(piece);
        }

        let guard = scopeguard::guard((), |_| {
            if let Some(err) = self.storage.download_piece_failed(piece_id).err() {
                error!("set piece metadata failed: {}", err)
            };
        });

        // Record the start time.
        let start_time = Instant::now();
        let (stream, offset, digest) = match (
            self.config.download.protocol.as_str(),
            parent.download_ip,
            parent.download_tcp_port,
            parent.download_quic_port,
        ) {
            ("tcp", Some(ip), Some(port), _) => {
                self.tcp_downloader
                    .download_piece(
                        &format_socket_addr(IpAddr::from_str(&ip)?, port as u16),
                        number,
                        host_id,
                        task_id,
                    )
                    .await?
            }
            ("quic", Some(ip), _, Some(port)) => {
                self.quic_downloader
                    .download_piece(
                        &format_socket_addr(IpAddr::from_str(&ip)?, port as u16),
                        number,
                        host_id,
                        task_id,
                    )
                    .await?
            }
            _ => {
                warn!("fall back to grpc downloader");
                let host = parent.host.clone().ok_or_else(|| {
                    error!("parent host is empty");
                    Error::InvalidPeer(parent.id.clone())
                })?;

                self.tcp_downloader
                    .download_piece(
                        &format_socket_addr(IpAddr::from_str(&host.ip)?, host.port as u16),
                        number,
                        host_id,
                        task_id,
                    )
                    .await
                    .inspect_err(|err| {
                        error!("download piece failed: {}", err);
                    })?
            }
        };

        // Bound the idle time between chunks while streaming from the parent,
        // so a stalled parent fails fast instead of blocking until the overall
        // write timeout.
        let mut stream = with_stall_timeout(stream, self.config.download.parent_stall_timeout);

        // Record the finish of downloading piece.
        match self
            .storage
            .download_piece_from_parent_finished(
                piece_id,
                task_id,
                offset,
                length,
                digest.as_str(),
                parent.id.as_str(),
                is_prefetch,
                &mut stream,
                self.config.storage.write_piece_timeout,
            )
            .await
        {
            Ok(piece) => {
                collect_download_piece_traffic_metrics(&TrafficType::RemotePeer, length);
                collect_download_piece_duration_metrics(
                    &TrafficType::RemotePeer,
                    start_time.elapsed(),
                );

                scopeguard::ScopeGuard::into_inner(guard);
                Ok(piece)
            }
            Err(err) => {
                error!("download piece finished: {}", err);
                Err(err)
            }
        }
    }

    /// Downloads a single piece from the source.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip_all, fields(piece_id))]
    pub async fn download_from_source(
        &self,
        piece_id: &str,
        task_id: &str,
        number: u32,
        url: &str,
        offset: u64,
        length: u64,
        request_header: HeaderMap,
        is_prefetch: bool,
        object_storage: Option<ObjectStorage>,
        hdfs: Option<Hdfs>,
        hugging_face: Option<HuggingFace>,
        model_scope: Option<ModelScope>,
        open_csg: Option<OpenCsg>,
    ) -> Result<metadata::Piece> {
        // Span record the piece_id.
        Span::current().record("piece_id", piece_id);
        Span::current().record("piece_length", length);

        // Wait for the in-flight piece before acquiring the rate limiters.
        if let Ok(piece) = self.storage.wait_for_piece_finished(piece_id).await {
            debug!("finished piece {} from local", piece_id);
            collect_download_piece_traffic_metrics(&TrafficType::LocalPeer, length);
            return Ok(piece);
        }

        // Acquire the rate limiters before claiming the piece, so the claim is
        // not held while waiting for tokens.
        if is_prefetch {
            self.prefetch_bandwidth_limiter
                .acquire(length as usize)
                .await;
        }

        self.back_to_source_bandwidth_limiter
            .acquire(length as usize)
            .await;

        self.download_bandwidth_limiter
            .acquire(length as usize)
            .await;

        // Record the start of downloading piece.
        let piece = self
            .storage
            .download_piece_started(piece_id, number, offset, length)
            .await?;

        // If the piece is downloaded by the other thread,
        // return the piece directly.
        if piece.is_finished() {
            debug!("finished piece {} from local", piece_id);
            collect_download_piece_traffic_metrics(&TrafficType::LocalPeer, length);
            return Ok(piece);
        }

        let guard = scopeguard::guard((), |_| {
            if let Some(err) = self.storage.download_piece_failed(piece_id).err() {
                error!("set piece metadata failed: {}", err)
            };
        });

        // Download the piece from the source.
        let backend = self.backend_factory.build(url).inspect_err(|err| {
            error!("build backend failed: {}", err);
        })?;

        // Record the start time.
        let start_time = Instant::now();

        // Collect the backend request started metrics.
        collect_backend_request_started_metrics(
            backend.scheme().as_str(),
            http::Method::GET.as_str(),
        );

        let mut response = backend
            .get(GetRequest {
                task_id: task_id.to_string(),
                piece_id: piece_id.to_string(),
                url: url.to_string(),
                range: Some(Range {
                    start: offset,
                    length,
                }),
                http_header: Some(request_header),
                timeout: self.config.download.piece_timeout,
                client_cert: None,
                object_storage,
                hdfs,
                hugging_face,
                model_scope,
                open_csg,
            })
            .await
            .inspect_err(|err| {
                // Collect the backend request failure metrics.
                collect_backend_request_failure_metrics(
                    backend.scheme().as_str(),
                    http::Method::GET.as_str(),
                );

                // if the request is failed.
                error!("backend get failed: {}", err);
            })?;

        if !response.success {
            // Collect the backend request failure metrics.
            collect_backend_request_failure_metrics(
                backend.scheme().as_str(),
                http::Method::GET.as_str(),
            );

            // if the status code is not OK.
            let mut buffer = String::new();
            response
                .reader
                .read_to_string(&mut buffer)
                .await
                .unwrap_or_default();

            let error_message = response.error_message.unwrap_or_default();
            error!("backend get failed: {} {}", error_message, buffer.as_str());

            return Err(Error::BackendError(Box::new(BackendError {
                message: error_message,
                status_code: Some(response.http_status_code.unwrap_or_default()),
                header: Some(response.http_header.unwrap_or_default()),
            })));
        }

        // Collect the backend request finished metrics.
        collect_backend_request_finished_metrics(
            backend.scheme().as_str(),
            http::Method::GET.as_str(),
            start_time.elapsed(),
        );

        let mut stream = response.reader.into_inner();
        match self
            .storage
            .download_piece_from_source_finished(
                piece_id,
                task_id,
                offset,
                length,
                is_prefetch,
                &mut stream,
                self.config.storage.write_piece_timeout,
            )
            .await
        {
            Ok(piece) => {
                collect_download_piece_traffic_metrics(&TrafficType::BackToSource, length);
                collect_download_piece_duration_metrics(
                    &TrafficType::BackToSource,
                    start_time.elapsed(),
                );

                scopeguard::ScopeGuard::into_inner(guard);
                Ok(piece)
            }
            Err(err) => {
                error!("download piece finished: {}", err);
                Err(err)
            }
        }
    }

    /// Generates a new persistent piece id.
    #[inline]
    pub fn persistent_id(&self, task_id: &str, number: u32) -> String {
        self.storage.persistent_piece_id(task_id, number)
    }

    /// Gets a persistent piece from the local storage.
    #[instrument(level = "debug", skip_all)]
    pub fn get_persistent(&self, piece_id: &str) -> Result<Option<metadata::Piece>> {
        self.storage.get_persistent_piece(piece_id)
    }

    /// Creates a new persistent piece.
    #[instrument(skip_all)]
    pub async fn create_persistent<R: AsyncRead + Unpin + ?Sized>(
        &self,
        piece_id: &str,
        task_id: &str,
        number: u32,
        offset: u64,
        length: u64,
        reader: &mut R,
    ) -> Result<metadata::Piece> {
        self.storage
            .create_persistent_piece(piece_id, task_id, number, offset, length, reader)
            .await
    }

    /// Registers a new persistent piece.
    #[instrument(skip_all)]
    pub fn register_persistent(
        &self,
        piece_id: &str,
        number: u32,
        offset: u64,
        length: u64,
    ) -> Result<metadata::Piece> {
        self.storage
            .register_persistent_piece(piece_id, number, offset, length)
    }

    /// Downloads a persistent piece from local cache.
    #[instrument(level = "debug", skip_all, fields(piece_id))]
    pub async fn download_persistent_from_local_into_async_read(
        &self,
        piece_id: &str,
        task_id: &str,
        length: u64,
        range: Option<Range>,
    ) -> Result<impl AsyncBufRead> {
        // Span record the piece_id.
        Span::current().record("piece_id", piece_id);
        Span::current().record("piece_length", length);

        // Record the start time.
        let start_time = Instant::now();

        // Upload the piece content.
        let (_, reader) = self
            .storage
            .upload_persistent_piece(piece_id, task_id, range)
            .await?;
        collect_download_piece_duration_metrics(&TrafficType::LocalPeer, start_time.elapsed());

        Ok(reader)
    }

    /// Downloads a persistent piece from local cache. Fake the download
    /// persistent piece from the local cache, just collect the metrics.
    #[instrument(level = "debug", skip_all)]
    pub fn download_persistent_from_local(&self, length: u64) {
        collect_download_piece_traffic_metrics(&TrafficType::LocalPeer, length);
    }

    /// Downloads a persistent piece from a parent.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip_all, fields(piece_id))]
    pub async fn download_persistent_from_parent(
        &self,
        piece_id: &str,
        host_id: &str,
        task_id: &str,
        number: u32,
        offset: u64,
        length: u64,
        parent: piece_collector::CollectedParent,
    ) -> Result<metadata::Piece> {
        // Span record the piece_id.
        Span::current().record("piece_id", piece_id);
        Span::current().record("piece_length", length);

        // Acquire the download rate limiter.
        self.download_bandwidth_limiter
            .acquire(length as usize)
            .await;

        // Record the start of downloading piece.
        let piece = self
            .storage
            .download_persistent_piece_started(piece_id, number, offset, length)
            .await?;

        // If the piece is downloaded by the other thread,
        // return the piece directly.
        if piece.is_finished() {
            debug!("finished persistent piece {} from local", piece_id);
            collect_download_piece_traffic_metrics(&TrafficType::LocalPeer, length);
            return Ok(piece);
        }

        let guard = scopeguard::guard((), |_| {
            if let Some(err) = self
                .storage
                .download_persistent_piece_failed(piece_id)
                .err()
            {
                error!("set persistent piece metadata failed: {}", err)
            };
        });

        // Record the start time.
        let start_time = Instant::now();
        let (mut stream, offset, digest) = match (
            self.config.download.protocol.as_str(),
            parent.download_ip,
            parent.download_tcp_port,
            parent.download_quic_port,
        ) {
            ("tcp", Some(ip), Some(port), _) => {
                self.tcp_downloader
                    .download_persistent_piece(
                        &format_socket_addr(IpAddr::from_str(&ip)?, port as u16),
                        number,
                        host_id,
                        task_id,
                    )
                    .await?
            }
            ("quic", Some(ip), _, Some(port)) => {
                self.quic_downloader
                    .download_persistent_piece(
                        &format_socket_addr(IpAddr::from_str(&ip)?, port as u16),
                        number,
                        host_id,
                        task_id,
                    )
                    .await?
            }
            _ => {
                warn!("fall back to grpc downloader");
                let host = parent.host.clone().ok_or_else(|| {
                    error!("parent host is empty");
                    Error::InvalidPeer(parent.id.clone())
                })?;

                self.tcp_downloader
                    .download_persistent_piece(
                        &format_socket_addr(IpAddr::from_str(&host.ip)?, host.port as u16),
                        number,
                        host_id,
                        task_id,
                    )
                    .await
                    .inspect_err(|err| {
                        error!("download persistent piece failed: {}", err);
                    })?
            }
        };

        // Record the finish of downloading piece.
        match self
            .storage
            .download_persistent_piece_from_parent_finished(
                piece_id,
                task_id,
                offset,
                length,
                digest.as_str(),
                parent.id.as_str(),
                &mut stream,
            )
            .await
        {
            Ok(piece) => {
                collect_download_piece_traffic_metrics(&TrafficType::RemotePeer, length);
                collect_download_piece_duration_metrics(
                    &TrafficType::RemotePeer,
                    start_time.elapsed(),
                );

                scopeguard::ScopeGuard::into_inner(guard);
                Ok(piece)
            }
            Err(err) => {
                error!("download persistent piece finished: {}", err);
                Err(err)
            }
        }
    }

    /// Downloads a single persistent piece from the source.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip_all, fields(piece_id))]
    pub async fn download_persistent_from_source(
        &self,
        piece_id: &str,
        task_id: &str,
        number: u32,
        url: &str,
        offset: u64,
        length: u64,
        request_header: HeaderMap,
        object_storage: Option<ObjectStorage>,
        hdfs: Option<Hdfs>,
        hugging_face: Option<HuggingFace>,
        model_scope: Option<ModelScope>,
        open_csg: Option<OpenCsg>,
    ) -> Result<metadata::Piece> {
        // Span record the piece_id.
        Span::current().record("piece_id", piece_id);
        Span::current().record("piece_length", length);

        // Wait for the in-flight piece before acquiring the rate limiters.
        if let Ok(piece) = self
            .storage
            .wait_for_persistent_piece_finished(piece_id)
            .await
        {
            debug!("finished piece {} from local", piece_id);
            collect_download_piece_traffic_metrics(&TrafficType::LocalPeer, length);
            return Ok(piece);
        }

        // Acquire the rate limiters before claiming the piece, so the claim is
        // not held while waiting for tokens.
        self.back_to_source_bandwidth_limiter
            .acquire(length as usize)
            .await;

        self.download_bandwidth_limiter
            .acquire(length as usize)
            .await;

        // Record the start of downloading piece.
        let piece = self
            .storage
            .download_persistent_piece_started(piece_id, number, offset, length)
            .await?;

        // If the piece is downloaded by the other thread,
        // return the piece directly.
        if piece.is_finished() {
            debug!("finished piece {} from local", piece_id);
            collect_download_piece_traffic_metrics(&TrafficType::LocalPeer, length);
            return Ok(piece);
        }

        let guard = scopeguard::guard((), |_| {
            if let Some(err) = self
                .storage
                .download_persistent_piece_failed(piece_id)
                .err()
            {
                error!("set piece metadata failed: {}", err)
            };
        });

        // Download the piece from the source.
        let backend = self.backend_factory.build(url).inspect_err(|err| {
            error!("build backend failed: {}", err);
        })?;

        // Record the start time.
        let start_time = Instant::now();

        // Collect the backend request started metrics.
        collect_backend_request_started_metrics(
            backend.scheme().as_str(),
            http::Method::GET.as_str(),
        );
        let mut response = backend
            .get(GetRequest {
                task_id: task_id.to_string(),
                piece_id: piece_id.to_string(),
                url: url.to_string(),
                range: Some(Range {
                    start: offset,
                    length,
                }),
                http_header: Some(request_header),
                timeout: self.config.download.piece_timeout,
                client_cert: None,
                object_storage,
                hdfs,
                hugging_face,
                model_scope,
                open_csg,
            })
            .await
            .inspect_err(|err| {
                // Collect the backend request failure metrics.
                collect_backend_request_failure_metrics(
                    backend.scheme().as_str(),
                    http::Method::GET.as_str(),
                );

                // if the request is failed.
                error!("backend get failed: {}", err);
            })?;

        if !response.success {
            // Collect the backend request failure metrics.
            collect_backend_request_failure_metrics(
                backend.scheme().as_str(),
                http::Method::GET.as_str(),
            );

            // if the status code is not OK.
            let mut buffer = String::new();
            response
                .reader
                .read_to_string(&mut buffer)
                .await
                .unwrap_or_default();

            let error_message = response.error_message.unwrap_or_default();
            error!("backend get failed: {} {}", error_message, buffer.as_str());

            return Err(Error::BackendError(Box::new(BackendError {
                message: error_message,
                status_code: Some(response.http_status_code.unwrap_or_default()),
                header: Some(response.http_header.unwrap_or_default()),
            })));
        }

        // Collect the backend request finished metrics.
        collect_backend_request_finished_metrics(
            backend.scheme().as_str(),
            http::Method::GET.as_str(),
            start_time.elapsed(),
        );

        // Record the finish of downloading piece. Consumes the stream of
        // bytes chunks underlying the reader, so the chunks are written to
        // the storage without copying.
        let mut stream = response.reader.into_inner();
        match self
            .storage
            .download_persistent_piece_from_source_finished(
                piece_id,
                task_id,
                offset,
                length,
                &mut stream,
                self.config.storage.write_piece_timeout,
            )
            .await
        {
            Ok(piece) => {
                collect_download_piece_traffic_metrics(&TrafficType::BackToSource, length);
                collect_download_piece_duration_metrics(
                    &TrafficType::BackToSource,
                    start_time.elapsed(),
                );

                scopeguard::ScopeGuard::into_inner(guard);
                Ok(piece)
            }
            Err(err) => {
                error!("download piece finished: {}", err);
                Err(err)
            }
        }
    }

    /// Generates a new persistent cache piece id.
    #[inline]
    pub fn persistent_cache_id(&self, task_id: &str, number: u32) -> String {
        self.storage.persistent_cache_piece_id(task_id, number)
    }

    /// Gets a persistent cache piece from the local storage.
    #[instrument(level = "debug", skip_all)]
    pub fn get_persistent_cache(&self, piece_id: &str) -> Result<Option<metadata::Piece>> {
        self.storage.get_persistent_cache_piece(piece_id)
    }

    /// Creates a new persistent cache piece.
    #[instrument(level = "debug", skip_all)]
    pub async fn create_persistent_cache<R: AsyncRead + Unpin + ?Sized>(
        &self,
        piece_id: &str,
        task_id: &str,
        number: u32,
        offset: u64,
        length: u64,
        reader: &mut R,
    ) -> Result<metadata::Piece> {
        self.storage
            .create_persistent_cache_piece(piece_id, task_id, number, offset, length, reader)
            .await
    }

    /// Registers a new persistent cache piece.
    #[instrument(level = "debug", skip_all)]
    pub fn register_persistent_cache(
        &self,
        piece_id: &str,
        number: u32,
        offset: u64,
        length: u64,
    ) -> Result<metadata::Piece> {
        self.storage
            .register_persistent_cache_piece(piece_id, number, offset, length)
    }

    /// Downloads a persistent cache piece from local cache.
    #[instrument(level = "debug", skip_all, fields(piece_id))]
    pub async fn download_persistent_cache_from_local_into_async_read(
        &self,
        piece_id: &str,
        task_id: &str,
        length: u64,
        range: Option<Range>,
    ) -> Result<impl AsyncBufRead> {
        // Span record the piece_id.
        Span::current().record("piece_id", piece_id);
        Span::current().record("piece_length", length);

        // Record the start time.
        let start_time = Instant::now();

        // Upload the piece content.
        let (_, reader) = self
            .storage
            .upload_persistent_cache_piece(piece_id, task_id, range)
            .await?;
        collect_download_piece_duration_metrics(&TrafficType::LocalPeer, start_time.elapsed());

        Ok(reader)
    }

    /// Downloads a persistent cache piece from local cache. Fake the download
    /// persistent cache piece from the local cache, just collect the metrics.
    #[instrument(level = "debug", skip_all)]
    pub fn download_persistent_cache_from_local(&self, length: u64) {
        collect_download_piece_traffic_metrics(&TrafficType::LocalPeer, length);
    }

    /// Downloads a persistent cache piece from a parent.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip_all, fields(piece_id))]
    pub async fn download_persistent_cache_from_parent(
        &self,
        piece_id: &str,
        host_id: &str,
        task_id: &str,
        number: u32,
        offset: u64,
        length: u64,
        parent: piece_collector::CollectedParent,
    ) -> Result<metadata::Piece> {
        // Span record the piece_id.
        Span::current().record("piece_id", piece_id);
        Span::current().record("piece_length", length);

        // Acquire the download rate limiter.
        self.download_bandwidth_limiter
            .acquire(length as usize)
            .await;

        // Record the start of downloading piece.
        let piece = self
            .storage
            .download_persistent_cache_piece_started(piece_id, number, offset, length)
            .await?;

        // If the piece is downloaded by the other thread,
        // return the piece directly.
        if piece.is_finished() {
            debug!("finished persistent cache piece {} from local", piece_id);
            collect_download_piece_traffic_metrics(&TrafficType::LocalPeer, length);
            return Ok(piece);
        }

        let guard = scopeguard::guard((), |_| {
            if let Some(err) = self
                .storage
                .download_persistent_cache_piece_failed(piece_id)
                .err()
            {
                error!("set persistent cache piece metadata failed: {}", err)
            };
        });

        // Record the start time.
        let start_time = Instant::now();
        let (mut stream, offset, digest) = match (
            self.config.download.protocol.as_str(),
            parent.download_ip,
            parent.download_tcp_port,
            parent.download_quic_port,
        ) {
            ("tcp", Some(ip), Some(port), _) => {
                self.tcp_downloader
                    .download_persistent_cache_piece(
                        &format_socket_addr(IpAddr::from_str(&ip)?, port as u16),
                        number,
                        host_id,
                        task_id,
                    )
                    .await?
            }
            ("quic", Some(ip), _, Some(port)) => {
                self.quic_downloader
                    .download_persistent_cache_piece(
                        &format_socket_addr(IpAddr::from_str(&ip)?, port as u16),
                        number,
                        host_id,
                        task_id,
                    )
                    .await?
            }
            _ => {
                warn!("fall back to grpc downloader");
                let host = parent.host.clone().ok_or_else(|| {
                    error!("parent host is empty");
                    Error::InvalidPeer(parent.id.clone())
                })?;

                self.tcp_downloader
                    .download_persistent_cache_piece(
                        &format_socket_addr(IpAddr::from_str(&host.ip)?, host.port as u16),
                        number,
                        host_id,
                        task_id,
                    )
                    .await
                    .inspect_err(|err| {
                        error!("download persistent cache piece failed: {}", err);
                    })?
            }
        };

        // Record the finish of downloading piece.
        match self
            .storage
            .download_persistent_cache_piece_from_parent_finished(
                piece_id,
                task_id,
                offset,
                length,
                digest.as_str(),
                parent.id.as_str(),
                &mut stream,
            )
            .await
        {
            Ok(piece) => {
                collect_download_piece_traffic_metrics(&TrafficType::RemotePeer, length);
                collect_download_piece_duration_metrics(
                    &TrafficType::RemotePeer,
                    start_time.elapsed(),
                );

                scopeguard::ScopeGuard::into_inner(guard);
                Ok(piece)
            }
            Err(err) => {
                error!("download persistent cache piece finished: {}", err);
                Err(err)
            }
        }
    }
}

/// Wraps a parent piece stream so that waiting longer than `stall_timeout` for
/// the next chunk yields an `io::ErrorKind::TimedOut` error instead of hanging
/// until the overall write timeout. A zero `stall_timeout` disables the check.
fn with_stall_timeout(stream: PieceContentStream, stall_timeout: Duration) -> PieceContentStream {
    if stall_timeout.is_zero() {
        return stream;
    }

    Box::pin(futures::stream::unfold(
        stream,
        move |mut stream| async move {
            match tokio::time::timeout(stall_timeout, stream.next()).await {
                Ok(Some(item)) => Some((item, stream)),
                Ok(None) => None,
                Err(_) => Some((
                    Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!("parent piece stream stalled for {stall_timeout:?}"),
                    )),
                    stream,
                )),
            }
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::path::Path;
    use std::time::Duration;
    use tempfile::tempdir;

    async fn piece(dir: &Path) -> Piece {
        let config = Arc::new(Config::default());
        let storage = Arc::new(
            Storage::new(config.clone(), dir, dir.to_path_buf())
                .await
                .unwrap(),
        );
        let backend_factory = Arc::new(BackendFactory::new(config.clone(), None).unwrap());
        Piece::new(
            config,
            storage,
            backend_factory,
            Arc::new(RateLimiter::builder().build()),
            Arc::new(RateLimiter::builder().build()),
            Arc::new(RateLimiter::builder().build()),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn download_from_source_waits_for_the_in_flight_piece_before_the_rate_limiters() {
        let dir = tempdir().unwrap();
        let piece = Arc::new(piece(dir.path()).await);
        let task_id = "d3add1f66b0d0b8083f14479d6e181ec9e2b34cf07d4a1a2ee2fcf51d3a3f14a";
        let piece_id = piece.id(task_id, 0);
        let length = 64;

        piece
            .storage
            .download_task_started(task_id, length, length, None)
            .await
            .unwrap();
        piece
            .storage
            .download_piece_started(piece_id.as_str(), 0, 0, length)
            .await
            .unwrap();

        let download = tokio::spawn({
            let (piece, piece_id) = (piece.clone(), piece_id.clone());
            async move {
                piece
                    .download_from_source(
                        piece_id.as_str(),
                        task_id,
                        0,
                        "http://example.com",
                        0,
                        length,
                        HeaderMap::new(),
                        false,
                        None,
                        None,
                        None,
                        None,
                        None,
                    )
                    .await
            }
        });

        piece
            .storage
            .download_piece_from_source_finished(
                piece_id.as_str(),
                task_id,
                0,
                length,
                false,
                &mut futures::stream::iter([Ok(Bytes::from(vec![0u8; length as usize]))]),
                Duration::from_secs(10),
            )
            .await
            .unwrap();

        let finished = tokio::time::timeout(Duration::from_secs(1), download)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(finished.is_finished());
    }

    #[tokio::test]
    async fn calculate_interested_splits_the_content_into_pieces() {
        let temp_dir = tempdir().unwrap();
        let piece = piece(temp_dir.path()).await;

        let test_cases = vec![
            (1000, 1, None, vec![0], Some((0, 1))),
            (1000, 5000, None, vec![0, 1, 2, 3, 4], Some((4000, 1000))),
            (5000, 1000, None, vec![0], Some((0, 1000))),
            (
                10,
                101,
                None,
                vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
                Some((100, 1)),
            ),
            (
                1000,
                5000,
                Some(Range {
                    start: 1500,
                    length: 2000,
                }),
                vec![1, 2, 3],
                Some((3000, 1000)),
            ),
            (
                1000,
                5000,
                Some(Range {
                    start: 0,
                    length: 1,
                }),
                vec![0],
                Some((0, 1000)),
            ),
            (1000, 0, None, vec![], None),
        ];

        for (piece_length, content_length, range, expected_numbers, expected_last_piece) in
            test_cases
        {
            let pieces = piece
                .calculate_interested(piece_length, content_length, range)
                .unwrap();
            let numbers: Vec<u32> = pieces.iter().map(|piece| piece.number).collect();
            assert_eq!(numbers, expected_numbers);

            let last_piece = pieces.last().map(|piece| (piece.offset, piece.length));
            assert_eq!(last_piece, expected_last_piece);
        }
    }

    #[tokio::test]
    async fn calculate_interested_rejects_a_zero_length_range() {
        let temp_dir = tempdir().unwrap();
        let piece = piece(temp_dir.path()).await;

        let result = piece.calculate_interested(
            1000,
            5000,
            Some(Range {
                start: 0,
                length: 0,
            }),
        );
        assert!(matches!(result, Err(Error::InvalidParameter)));
    }

    #[tokio::test]
    async fn calculate_piece_length_clamps_the_optimized_length() {
        let temp_dir = tempdir().unwrap();
        let piece = piece(temp_dir.path()).await;

        let test_cases = vec![
            (0, MIN_PIECE_LENGTH),
            (500 * MIN_PIECE_LENGTH, MIN_PIECE_LENGTH),
            (500 * 5 * 1024 * 1024, 8 * 1024 * 1024),
            (500 * MAX_PIECE_LENGTH, MAX_PIECE_LENGTH),
            (1000 * MAX_PIECE_LENGTH, MAX_PIECE_LENGTH),
        ];

        for (content_length, expected) in test_cases {
            let piece_length = piece
                .calculate_piece_length(PieceLengthStrategy::OptimizeByFileLength(content_length));
            assert_eq!(piece_length, expected);
        }
    }

    #[tokio::test]
    async fn calculate_piece_count_rounds_up_to_whole_pieces() {
        let temp_dir = tempdir().unwrap();
        let piece = piece(temp_dir.path()).await;

        let test_cases = vec![(1000, 5000, 5), (1000, 5001, 6), (1000, 1, 1), (1000, 0, 0)];

        for (piece_length, content_length, expected) in test_cases {
            assert_eq!(
                piece.calculate_piece_count(piece_length, content_length),
                expected
            );
        }
    }

    #[tokio::test]
    async fn with_stall_timeout_times_out_a_stalled_parent_stream() {
        let stream: PieceContentStream = Box::pin(
            futures::stream::once(async { Ok(bytes::Bytes::from_static(b"chunk-0")) })
                .chain(futures::stream::pending()),
        );
        let mut guarded = with_stall_timeout(stream, Duration::from_millis(100));

        let first = guarded.next().await.unwrap().unwrap();
        assert_eq!(first.as_ref(), b"chunk-0");

        let started_at = Instant::now();
        let err = guarded.next().await.unwrap().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        assert!(started_at.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn with_stall_timeout_passes_through_and_can_be_disabled() {
        let stream: PieceContentStream = Box::pin(futures::stream::iter([
            Ok(bytes::Bytes::from_static(b"a")),
            Ok(bytes::Bytes::from_static(b"b")),
        ]));
        let mut guarded = with_stall_timeout(stream, Duration::from_secs(5));
        assert_eq!(guarded.next().await.unwrap().unwrap().as_ref(), b"a");
        assert_eq!(guarded.next().await.unwrap().unwrap().as_ref(), b"b");
        assert!(guarded.next().await.is_none());

        // Zero disables the stall timeout: a pending stream stays pending.
        let pending: PieceContentStream = Box::pin(futures::stream::pending());
        let mut unguarded = with_stall_timeout(pending, Duration::ZERO);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), unguarded.next())
                .await
                .is_err()
        );
    }
}
