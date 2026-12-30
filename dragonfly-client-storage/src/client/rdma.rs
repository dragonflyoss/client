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

use super::PieceContentStream;
use crate::rdma::{self, PieceKind};
use bytes::Bytes;
use dragonfly_client_config::dfdaemon::Rdma;
use dragonfly_client_core::{Error, Result};
use dragonfly_client_metric::{
    observe_rdma_phase, observe_rdma_read_operations, RdmaOutcome, RdmaPhase,
};
use dragonfly_client_rdma::timing::Stage;
use dragonfly_client_rdma::{
    probe, ProbeOptions, ProbeResult, ResourceBudget, SessionError, SessionWorker,
};
use futures::{stream, StreamExt};
use lru::LruCache;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};
use tracing::instrument;

const IDLE_TIMEOUT: Duration = Duration::from_secs(10);
const RETRY_DELAY: Duration = Duration::from_secs(5);
const FAILED_PEERS_CAPACITY: NonZeroUsize = NonZeroUsize::new(256).unwrap();

struct IdleSession {
    addr: SocketAddr,
    worker: SessionWorker,
    since: Instant,
}

#[derive(Default)]
struct IdleSessions(VecDeque<IdleSession>);

impl IdleSessions {
    fn expire(&mut self) {
        while self
            .0
            .front()
            .is_some_and(|s| s.since.elapsed() >= IDLE_TIMEOUT)
        {
            self.0.pop_front();
        }
    }

    fn checkout(&mut self, addr: SocketAddr) -> Option<SessionWorker> {
        self.expire();
        let index = self.0.iter().rposition(|s| s.addr == addr)?;
        self.0.remove(index).map(|s| s.worker)
    }
}

type AdmissionPermit = (OwnedSemaphorePermit, Option<OwnedSemaphorePermit>);

struct Admission {
    pieces: Arc<Semaphore>,
    bytes: Option<(Arc<Semaphore>, u32)>,
}

impl Admission {
    fn new(config: &Rdma) -> Result<Option<Self>> {
        let count = config.max_in_flight_pieces;
        if config.max_sessions == 0 {
            return Err(Error::Rdma("maxSessions must be greater than zero".into()));
        }
        let bytes = config.max_in_flight_bytes.as_u64();
        if count == 0 && bytes == 0 {
            return Ok(None);
        }
        if count > config.max_sessions {
            return Err(Error::Rdma("maxInFlightPieces exceeds maxSessions".into()));
        }
        let bytes = u32::try_from(bytes)
            .ok()
            .filter(|bytes| *bytes as usize <= Semaphore::MAX_PERMITS)
            .ok_or_else(|| Error::Rdma("maxInFlightBytes exceeds the admission limit".into()))?;
        let count = if count == 0 {
            config.max_sessions
        } else {
            count
        };
        Ok(Some(Self {
            pieces: Arc::new(Semaphore::new(usize::from(count))),
            bytes: (bytes > 0).then(|| (Arc::new(Semaphore::new(bytes as usize)), bytes)),
        }))
    }

    async fn acquire(&self, length: u64) -> Result<AdmissionPermit> {
        if let Some((_, limit)) = self.bytes.as_ref() {
            if length > u64::from(*limit) {
                return Err(Error::Rdma(format!(
                    "piece length {length} exceeds maxInFlightBytes {limit}"
                )));
            }
        }
        let pieces = self
            .pieces
            .clone()
            .acquire_owned()
            .await
            .expect("admission is never closed");
        let bytes = match self.bytes.as_ref() {
            Some((limit, _)) => Some(
                limit
                    .clone()
                    .acquire_many_owned(length as u32)
                    .await
                    .expect("admission is never closed"),
            ),
            None => None,
        };
        Ok((pieces, bytes))
    }
}

fn native_outcome(error: &SessionError) -> RdmaOutcome {
    match error {
        SessionError::Timeout(_) => RdmaOutcome::Timeout,
        SessionError::Cancelled => RdmaOutcome::Cancelled,
        _ => RdmaOutcome::Failure,
    }
}

/// An RDMA client with bounded native sessions and endpoint rotation.
pub struct RdmaClient {
    config: Rdma,
    budget: ResourceBudget,
    admission: Option<Admission>,
    max_read_bytes: NonZeroUsize,
    slots: Arc<Semaphore>,
    idle: Arc<Mutex<IdleSessions>>,
    retry_at: Mutex<LruCache<SocketAddr, Instant>>,
}

impl RdmaClient {
    /// Discovers a local verbs candidate. The session checks compatibility at connect.
    pub async fn new(config: &Rdma) -> Result<Self> {
        if config.timeout.is_zero() || config.timeout > Duration::from_secs(600) {
            return Err(Error::Rdma("timeout must be in (0, 600] seconds".into()));
        }

        let admission = Admission::new(config)?;
        let max_read_bytes = config.max_read_bytes.as_u64();
        if max_read_bytes > rdma::MAX_TRANSFER_SIZE as u64 {
            return Err(Error::Rdma("maxReadBytes must be in 0..=64 MiB".into()));
        }
        let max_read_bytes =
            NonZeroUsize::new(max_read_bytes as usize).unwrap_or(NonZeroUsize::MAX);
        let budget = rdma::budget(config).map_err(|err| Error::Rdma(err.to_string()))?;
        let options = ProbeOptions {
            domain: config.domain.clone(),
            ..ProbeOptions::default()
        };
        let result = tokio::task::spawn_blocking(move || probe(&options))
            .await
            .map_err(|err| Error::Rdma(err.to_string()))?
            .map_err(|err| Error::Rdma(err.to_string()))?;
        if let ProbeResult::Unavailable(reason) = result {
            return Err(Error::Rdma(reason.to_string()));
        }

        let idle = Arc::new(Mutex::new(IdleSessions::default()));
        let pool = Arc::downgrade(&idle);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(IDLE_TIMEOUT / 2).await;
                let Some(pool) = pool.upgrade() else {
                    break;
                };
                pool.lock().await.expire();
            }
        });
        let slots = Arc::new(Semaphore::new(budget.limits().max_sessions));
        Ok(Self {
            config: config.clone(),
            budget,
            admission,
            max_read_bytes,
            slots,
            idle,
            retry_at: Mutex::new(LruCache::new(FAILED_PEERS_CAPACITY)),
        })
    }

    pub fn resource_budget(&self) -> ResourceBudget {
        self.budget.clone()
    }

    /// Best-effort active admission snapshot. Piece slots may include byte waiters.
    pub fn admission_usage(&self) -> Option<(usize, Option<usize>)> {
        let admission = self.admission.as_ref()?;
        let piece_limit = if self.config.max_in_flight_pieces == 0 {
            self.config.max_sessions
        } else {
            self.config.max_in_flight_pieces
        };
        Some((
            usize::from(piece_limit) - admission.pieces.available_permits(),
            admission
                .bytes
                .as_ref()
                .map(|(permits, limit)| *limit as usize - permits.available_permits()),
        ))
    }

    async fn connect(&self, addr: SocketAddr, deadline: Instant) -> Result<SessionWorker> {
        if let Some(worker) = self.idle.lock().await.checkout(addr) {
            return Ok(worker);
        }
        if self
            .retry_at
            .lock()
            .await
            .get(&addr)
            .is_some_and(|retry| *retry > Instant::now())
        {
            return Err(Error::Rdma(format!(
                "connection to {addr} is in retry backoff"
            )));
        }
        let slot = match self.slots.clone().try_acquire_owned() {
            Ok(slot) => slot,
            Err(_) => {
                // The evicted worker keeps its slot until native teardown.
                let evicted = {
                    let mut idle = self.idle.lock().await;
                    if let Some(worker) = idle.checkout(addr) {
                        return Ok(worker);
                    }
                    idle.0
                        .pop_front()
                        .ok_or_else(|| Error::Rdma("all client sessions are in use".into()))?
                };
                drop(evicted);
                self.slots
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("session admission is never closed")
            }
        };
        let options = rdma::options(&self.config, addr);
        let stage = Stage::new("session_connect");
        let started = Instant::now();
        let result = stage.finish(
            SessionWorker::connect_until(options, 1, self.budget.clone(), deadline, slot).await,
        );
        observe_rdma_phase(
            RdmaPhase::Connect,
            result
                .as_ref()
                .err()
                .map_or(RdmaOutcome::Success, native_outcome),
            started.elapsed(),
        );
        match result {
            Ok(worker) => Ok(worker),
            Err(err) => {
                // Capacity and an exhausted caller budget do not establish that a
                // peer is unavailable. Let subsequent requests try again.
                if !matches!(
                    err,
                    SessionError::ResourceLimit { .. } | SessionError::Timeout(_)
                ) {
                    self.retry_at
                        .lock()
                        .await
                        .put(addr, Instant::now() + RETRY_DELAY);
                }
                Err(Error::Rdma(err.to_string()))
            }
        }
    }

    /// Reads a complete piece and confirms release before giving storage the payload.
    #[instrument(target = "dragonfly_rdma_perf", level = "debug", skip_all, fields(%addr, %task_id, number, length))]
    pub async fn download_piece(
        &self,
        addr: SocketAddr,
        kind: PieceKind,
        task_id: &str,
        number: u32,
        offset: u64,
        length: u64,
    ) -> Result<(PieceContentStream, u64, String)> {
        let deadline = Instant::now() + self.config.timeout;
        let permits = if let Some(admission) = &self.admission {
            let stage = Stage::new("admission_wait");
            let started = Instant::now();
            let result = tokio::time::timeout_at(deadline.into(), admission.acquire(length)).await;
            let outcome = match result {
                Err(_) => RdmaOutcome::Timeout,
                Ok(Err(_)) => RdmaOutcome::Failure,
                Ok(Ok(_)) => RdmaOutcome::Success,
            };
            observe_rdma_phase(RdmaPhase::Admission, outcome, started.elapsed());
            Some(
                stage.finish(
                    result
                        .map_err(|_| Error::Rdma("RDMA admission timed out".into()))
                        .and_then(|result| result),
                )?,
            )
        } else {
            None
        };
        let stage = Stage::new("session_checkout");
        let started = Instant::now();
        let result = tokio::time::timeout_at(deadline.into(), self.connect(addr, deadline)).await;
        let outcome = match result {
            Err(_) => RdmaOutcome::Timeout,
            Ok(Err(_)) => RdmaOutcome::Failure,
            Ok(Ok(_)) => RdmaOutcome::Success,
        };
        observe_rdma_phase(RdmaPhase::Checkout, outcome, started.elapsed());
        let mut worker = stage.finish(
            result
                .map_err(|_| Error::Rdma("RDMA session checkout timed out".into()))
                .and_then(|result| result),
        )?;
        rdma::record_usage(&self.budget);
        let request = rdma::encode_request(kind, task_id, number);
        let max_read_bytes = self.max_read_bytes;
        let transfer = move |session: &mut dragonfly_client_rdma::Session| {
            // A timed-out async waiter leaves the request's permits with the
            // native operation until it stops using the provider resources.
            let _permits = permits;
            let (metadata, export) = match rdma::decode_response(
                &Stage::new("request_ready").finish(session.exchange(&request))?,
                kind,
            )? {
                Ok(value) => value,
                Err(err) => return Ok(Err(err)),
            };
            if metadata.number != number {
                return Err(SessionError::Protocol("RDMA piece number mismatch"));
            }
            if metadata.offset != offset {
                return Err(SessionError::Protocol("RDMA piece offset mismatch"));
            }
            if metadata.length != length {
                return Err(SessionError::Protocol("RDMA piece length mismatch"));
            }
            if metadata.digest.is_empty() {
                return Err(SessionError::Protocol("RDMA piece digest is missing"));
            }

            let data = Stage::new("read_total")
                .finish(session.read_lease_segmented(export.region, max_read_bytes))?;
            observe_rdma_read_operations(length.div_ceil(max_read_bytes.get() as u64));
            // Release ends the application exchange. It does not revoke access.
            let release = rdma::encode_release(export.id);
            let ack = Stage::new("release_ack").finish(session.exchange(&release))?;
            let retire = rdma::decode_ack(&ack, export.id)?;
            if !retire {
                session.clear_read_pool()?;
            }
            Ok(Ok((data, metadata.digest, retire)))
        };
        let started = Instant::now();
        let reply = worker.execute_until(deadline, transfer).await;
        let outcome = match &reply {
            Ok(Ok(_)) => RdmaOutcome::Success,
            Ok(Err(_)) => RdmaOutcome::Failure,
            Err(error) => native_outcome(error),
        };
        observe_rdma_phase(RdmaPhase::Transfer, outcome, started.elapsed());
        rdma::record_usage(&self.budget);
        let reply = reply.map_err(|err| match err {
            SessionError::Cancelled => Error::RdmaCancelled,
            SessionError::Protocol(message) => Error::RdmaProtocol(message.into()),
            _ => Error::Rdma(err.to_string()),
        })?;

        let (data, digest, retire) = reply.map_err(|err| match err {
            rdma::ResponseError::Busy => Error::RdmaBusy,
            rdma::ResponseError::Application(err) => {
                Error::VortexProtocolStatus(err.code, err.message)
            }
        })?;
        if !retire {
            // The piece deadline also covers obtaining the pool lock. Dropping
            // a busy or late endpoint is safe and never delays completed bytes.
            if let Ok(mut idle) = self.idle.try_lock() {
                idle.0.push_back(IdleSession {
                    addr,
                    worker,
                    since: Instant::now(),
                });
            }
        }
        let stream = stream::iter([Ok(Bytes::from_owner(data))]).boxed();
        Ok((stream, offset, digest))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytesize::ByteSize;

    #[test]
    fn admission_rejects_zero_sessions_and_limits_above_the_underlying_caps() {
        for config in [
            Rdma {
                max_sessions: 0,
                ..Rdma::default()
            },
            Rdma {
                max_sessions: 1,
                max_in_flight_pieces: 2,
                ..Rdma::default()
            },
            Rdma {
                max_in_flight_bytes: ByteSize::b(u64::from(u32::MAX) + 1),
                ..Rdma::default()
            },
        ] {
            assert!(Admission::new(&config).is_err());
        }
        assert!(Admission::new(&Rdma::default()).unwrap().is_none());
    }

    #[tokio::test]
    async fn admission_enforces_both_limits_and_restores_cancelled_waits() {
        let config = Rdma {
            max_in_flight_pieces: 2,
            max_in_flight_bytes: ByteSize::mib(8),
            ..Rdma::default()
        };
        let admission = Admission::new(&config).unwrap().unwrap();
        assert!(admission.acquire(ByteSize::mib(9).as_u64()).await.is_err());

        let large = Arc::new(admission.acquire(ByteSize::mib(8).as_u64()).await.unwrap());
        let native_owner = large.clone();
        drop(large);
        let wait = admission.acquire(1);
        tokio::pin!(wait);
        assert!(futures::poll!(&mut wait).is_pending());
        drop(native_owner);
        let first = wait.await.unwrap();
        let second = admission.acquire(1).await.unwrap();
        {
            let cancelled = admission.acquire(1);
            tokio::pin!(cancelled);
            assert!(futures::poll!(&mut cancelled).is_pending());
        }
        drop(first);
        drop(second);
        assert!(admission.acquire(ByteSize::mib(8).as_u64()).await.is_ok());
    }
}
