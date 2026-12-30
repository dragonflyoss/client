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

use crate::io::RangeReader;
use crate::metadata::Piece;
use crate::rdma::{self, PieceKind, Request};
use crate::Storage;
use dragonfly_api::common::v2::TrafficType;
use dragonfly_client_config::dfdaemon::Rdma;
use dragonfly_client_core::{Error, Result};
use dragonfly_client_metric::{
    collect_upload_piece_failure_metrics, collect_upload_piece_finished_metrics,
    collect_upload_piece_started_metrics, collect_upload_piece_traffic_metrics,
};
use dragonfly_client_rdma::timing::Stage;
use dragonfly_client_rdma::{Listener, ResourceBudget, Session, SessionError};
use dragonfly_client_util::digest::{Algorithm, Digest};
use dragonfly_client_util::shutdown::Shutdown;
use leaky_bucket::RateLimiter;
use std::net::SocketAddr;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, warn};
use vortex_protocol::tlv::{
    error::{Code, Error as VortexError},
    piece_metadata::PieceMetadata,
};

const ACCEPT_INTERVAL: Duration = Duration::from_millis(100);
const MAX_RETAINED_EXPORTS: usize = 16;
const IDLE_TIMEOUT: Duration = Duration::from_secs(20);

/// Serves piece exports to trusted peers using one native owner per connection.
pub struct RdmaServer {
    storage: Arc<Storage>,
    upload_bandwidth_limiter: Arc<RateLimiter>,
    timeout: Duration,
}

impl RdmaServer {
    /// Starts the server and returns its resource budget after libfabric begins listening.
    #[instrument(skip_all, fields(%addr))]
    pub async fn start(
        config: &Rdma,
        addr: SocketAddr,
        storage: Arc<Storage>,
        upload_bandwidth_limiter: Arc<RateLimiter>,
        mut shutdown: Shutdown,
        shutdown_complete: mpsc::UnboundedSender<()>,
    ) -> Result<ResourceBudget> {
        if addr.ip().is_unspecified() || addr.port() == 0 {
            return Err(Error::Rdma(
                "listenAddr requires a concrete IP and a nonzero port".into(),
            ));
        }

        let server = Arc::new(Self {
            storage,
            upload_bandwidth_limiter,
            timeout: config.timeout,
        });
        let options = rdma::options(config, addr);
        let budget = rdma::budget(config).map_err(|err| Error::Rdma(err.to_string()))?;
        let listener_budget = budget.clone();
        let runtime = Handle::current();
        let stop = CancellationToken::new();
        let stop_on_drop = stop.clone().drop_guard();
        let listener_stop = stop.clone();
        let (ready, listening) = oneshot::channel();
        let mut task = tokio::task::spawn_blocking(move || {
            let mut listener = match Listener::bind_with_budget(&options, listener_budget) {
                Ok(listener) => listener,
                Err(err) => {
                    let _ = ready.send(Err(err));
                    return;
                }
            };
            if ready.send(Ok(())).is_err() {
                return;
            }

            let mut workers = Vec::new();
            while !listener_stop.is_cancelled() {
                let server = server.clone();
                let stop = listener_stop.clone();
                let runtime = runtime.clone();
                match listener.accept_and_spawn_receiving(ACCEPT_INTERVAL, move |session| {
                    server.serve(session, &runtime, &stop);
                }) {
                    Ok(worker) => {
                        workers
                            .retain(|thread: &std::thread::JoinHandle<()>| !thread.is_finished());
                        workers.push(worker);
                    }
                    Err(SessionError::Timeout("accept") | SessionError::ResourceLimit { .. }) => {}
                    Err(err) => {
                        debug!(%err, "RDMA accept failed");
                        std::thread::sleep(ACCEPT_INTERVAL);
                    }
                }
            }
            for worker in workers {
                let _ = worker.join();
            }
        });
        listening
            .await
            .map_err(|err| Error::Rdma(err.to_string()))?
            .map_err(|err| Error::Rdma(err.to_string()))?;
        tokio::spawn(async move {
            let _shutdown_complete = shutdown_complete;
            let _stop_on_drop = stop_on_drop;
            let result = tokio::select! {
                result = &mut task => result,
                _ = shutdown.recv() => {
                    stop.cancel();
                    task.await
                }
            };
            if let Err(err) = result {
                warn!(%addr, %err, "RDMA listener stopped");
            }
        });
        info!(%addr, "storage RDMA server listening");
        Ok(budget)
    }

    fn serve(&self, mut session: Session, runtime: &Handle, stop: &CancellationToken) {
        let mut retained_exports = 0;
        let mut retained_bytes = 0;
        while !stop.is_cancelled() {
            let frame = match session.receive_idle(IDLE_TIMEOUT, || stop.is_cancelled()) {
                Ok(frame) => frame,
                Err(
                    SessionError::Timeout(_) | SessionError::Cancelled | SessionError::Disconnected,
                ) => return,
                Err(err) => {
                    debug!(%err, "RDMA receive failed");
                    return;
                }
            };
            collect_upload_piece_started_metrics();
            let result = session.transaction(|session| {
                self.serve_piece(
                    session,
                    runtime,
                    stop,
                    &frame,
                    retained_exports,
                    retained_bytes,
                )
            });
            match result {
                Ok(Some((length, retire))) => {
                    collect_upload_piece_finished_metrics();
                    retained_exports += 1;
                    retained_bytes += length;
                    if !retire {
                        continue;
                    }
                }
                Ok(None) => collect_upload_piece_failure_metrics(),
                Err(err) => {
                    collect_upload_piece_failure_metrics();
                    debug!(%err, "RDMA upload failed");
                    return;
                }
            }
            // Allow the peer to consume the final reply before we close.
            // Additional control frames on a retiring endpoint are discarded.
            let _ = session.receive_idle(self.timeout, || stop.is_cancelled());
            return;
        }
    }

    fn serve_piece(
        &self,
        session: &mut Session,
        runtime: &Handle,
        stop: &CancellationToken,
        frame: &[u8],
        retained_exports: usize,
        retained_bytes: u64,
    ) -> std::result::Result<Option<(u64, bool)>, SessionError> {
        let request = match rdma::decode_request(frame) {
            Ok(request) => request,
            Err(err) => {
                session.send(&rdma::encode_error(VortexError::new(
                    Code::InvalidArgument,
                    err.to_string(),
                )))?;
                return Ok(None);
            }
        };
        let span = tracing::debug_span!(target: "dragonfly_rdma_perf", "serve_piece",
            task_id = %request.task_id, number = request.number);
        let _entered = span.enter();
        let open = Stage::new("server_open");
        let result = open.finish(runtime.block_on(async {
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(SessionError::Cancelled),
                result = tokio::time::timeout(self.timeout, self.open_piece(&request)) => {
                    result.map_err(|_| SessionError::Timeout("open piece"))
                }
            }
        }))?;
        let (piece, reader) = match result {
            Ok(result) => result,
            Err(err) => {
                let code = if matches!(err, Error::PieceNotFound(_)) {
                    Code::NotFound
                } else {
                    Code::Internal
                };
                debug!(piece = request.number, %err, "RDMA could not open piece");
                session.send(&rdma::encode_error(VortexError::new(
                    code,
                    "could not open piece".into(),
                )))?;
                return Ok(None);
            }
        };

        let mut buffer = match Stage::new("server_reserve")
            .finish(session.reserve_export(piece.length as usize))
        {
            Ok(buffer) => buffer,
            Err(SessionError::ResourceLimit { .. }) => {
                session.send(&[rdma::BUSY])?;
                return Ok(None);
            }
            Err(err @ SessionError::MessageTooLarge { .. }) => {
                session.send(&rdma::encode_error(VortexError::new(
                    Code::Internal,
                    err.to_string(),
                )))?;
                return Ok(None);
            }
            Err(err) => return Err(err),
        };
        let (file, offset, _) = reader.into_parts();
        if let Err(err) =
            Stage::new("server_file_read").finish(file.read_exact_at(buffer.as_mut_slice(), offset))
        {
            debug!(piece = request.number, %err, "RDMA could not read piece");
            session.send(&rdma::encode_error(VortexError::new(
                Code::Internal,
                "could not read piece".into(),
            )))?;
            return Ok(None);
        }
        if stop.is_cancelled() {
            return Err(SessionError::Cancelled);
        }

        // Hard-linked persistent imports can have metadata without a digest.
        // Compute it from the exported bytes so the client still verifies the
        // complete piece, including data imported before this transfer existed.
        let cost = piece.cost().unwrap_or_default();
        let digest = if piece.digest.is_empty() && request.kind != PieceKind::Regular {
            Digest::new(
                Algorithm::Crc32,
                crc32fast::hash(buffer.as_mut_slice()).to_string(),
            )
            .to_string()
        } else {
            piece.digest
        };
        let metadata = PieceMetadata {
            number: piece.number,
            offset: piece.offset,
            length: piece.length,
            cost,
            digest,
            parent_id: piece.parent_id.unwrap_or_default(),
            traffic_type: TrafficType::RemotePeer as u8,
            created_at: piece.created_at,
        };
        let export = Stage::new("server_publish").finish(session.export_buffer(buffer))?;
        if tracing::enabled!(target: "dragonfly_rdma_perf", tracing::Level::DEBUG) {
            if let Ok(usage) = session.resource_usage() {
                rdma::record_snapshot(usage);
            }
        }
        let ready = rdma::encode_ready(request.kind, metadata, export);
        let release = rdma::encode_release(export.id);
        if Stage::new("server_ready_to_release").finish(session.exchange(&ready))? != release {
            return Err(SessionError::Protocol("invalid RDMA release"));
        }
        // The peer has reported completion of the Read. Account for those
        // bytes before sending the ACK, since the peer may receive it and
        // disconnect before our local send completion is reported.
        collect_upload_piece_traffic_metrics(piece.length);
        // ACK confirms the control exchange only. Session teardown closes the
        // endpoint before deregistering the export and releasing the budget.
        let retire = retained_exports + 1 >= MAX_RETAINED_EXPORTS
            || retained_bytes + piece.length >= rdma::MAX_TRANSFER_SIZE as u64;
        Stage::new("server_ack").finish(session.send(&rdma::encode_ack(export.id, retire)))?;
        Ok(Some((piece.length, retire)))
    }

    async fn open_piece(&self, request: &Request) -> Result<(Piece, RangeReader)> {
        let task_id = &request.task_id;
        let number = request.number;
        let storage = &self.storage;
        let (id, piece) = match request.kind {
            PieceKind::Regular => {
                let id = storage.piece_id(task_id, number);
                let piece = storage.get_piece(&id)?;
                (id, piece)
            }
            PieceKind::Persistent => {
                let id = storage.persistent_piece_id(task_id, number);
                let piece = storage.get_persistent_piece(&id)?;
                (id, piece)
            }
            PieceKind::PersistentCache => {
                let id = storage.persistent_cache_piece_id(task_id, number);
                let piece = storage.get_persistent_cache_piece(&id)?;
                (id, piece)
            }
        };
        let piece = piece
            .filter(Piece::is_finished)
            .ok_or_else(|| Error::PieceNotFound(id.clone()))?;
        self.upload_bandwidth_limiter
            .acquire(piece.length as usize)
            .await;
        match request.kind {
            PieceKind::Regular => storage.upload_piece(&id, task_id, None).await,
            PieceKind::Persistent => storage.upload_persistent_piece(&id, task_id, None).await,
            PieceKind::PersistentCache => {
                storage
                    .upload_persistent_cache_piece(&id, task_id, None)
                    .await
            }
        }
    }
}
