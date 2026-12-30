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

use super::exports::Exports;
use super::progress::Progress;
use super::read::ReadWindow;
#[path = "reads.rs"]
mod reads;
#[cfg(test)]
use super::ExportId;
use super::{ExportBuffer, ExportedRegion, RemoteRegion, SessionOptions};
use crate::error::check;
use crate::ffi::{query_session as query, raw::*, SelectedInfo};
use crate::resource::completion::operation::{Context, Kind, PendingOperation};
use crate::resource::endpoint::{Endpoint, EventQueue};
use crate::resource::handle;
use crate::resource::memory::RegisteredBuffer;
use crate::timing::Stage;
use crate::{CompletionQueue, CqOptions, Domain, Fabric, ResourceBudget, SessionError};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Connecting,
    Connected,
    Failed,
    Closed,
}
impl State {
    fn name(self) -> &'static str {
        match self {
            Self::Connecting => "connecting",
            Self::Connected => "connected",
            Self::Failed => "failed",
            Self::Closed => "closed",
        }
    }
}

const CONTROL_RX: usize = 0;
const CONTROL_TX: usize = 1;
type ControlBuffer = (RegisteredBuffer, usize);

// An endpoint retains its queues. Keep the entire bundle on close failure so
// neither in-flight memory nor its registration can be released prematurely.
struct Resources {
    ep: Endpoint,
    pending: [Option<PendingOperation>; 2],
    initial_receive_posted: bool,
    exports: Exports<RegisteredBuffer>,
    send_buffer: Option<RegisteredBuffer>,
    receive_buffer: Option<RegisteredBuffer>,
    read_pool: Vec<RegisteredBuffer>,
    read_pool_bytes: usize,
    reads: Option<ReadWindow<reads::NativeRead>>,
    tx: CompletionQueue,
    rx: CompletionQueue,
    eq: EventQueue,
    domain: Domain,
    fabric: Option<Fabric>,
    budget: ResourceBudget,
    _session: crate::limits::Permit,
    mr_mode: u64,
    max_size: usize,
    next_key: u64,
}

/// Blocking connection with one owner. A failed transaction disables further
/// I/O, but cleanup can still be retried. Exports stay registered until
/// endpoint close or a successful explicit release.
pub struct Session {
    inner: Option<Box<Resources>>,
    state: State,
    timeout: Duration,
    deadline: Option<Instant>,
    #[cfg(test)]
    after_read_segment: Option<Box<dyn FnMut() + Send>>,
}
impl Session {
    /// Connect using a new resource budget. Use connect_with_budget to share limits.
    #[tracing::instrument(level = "debug", skip_all, fields(peer = %options.node, port = options.port))]
    pub fn connect(options: &SessionOptions) -> Result<Self, SessionError> {
        Self::connect_with_budget(options, ResourceBudget::new(options.limits.clone())?)
    }
    pub fn connect_with_budget(
        options: &SessionOptions,
        budget: ResourceBudget,
    ) -> Result<Self, SessionError> {
        options.validate()?;
        Self::connect_native(options, budget)
    }
    pub(crate) fn connect_native(
        options: &SessionOptions,
        budget: ResourceBudget,
    ) -> Result<Self, SessionError> {
        Self::connect_native_until(options, budget, Instant::now() + options.timeout)
    }
    pub(crate) fn connect_until(
        options: &SessionOptions,
        budget: ResourceBudget,
        deadline: Instant,
    ) -> Result<Self, SessionError> {
        options.validate()?;
        Self::connect_native_until(options, budget, deadline)
    }
    pub(crate) fn connect_native_until(
        options: &SessionOptions,
        budget: ResourceBudget,
        deadline: Instant,
    ) -> Result<Self, SessionError> {
        if Instant::now() >= deadline {
            return Err(SessionError::Timeout("connect"));
        }
        let permit = budget.session()?;
        let info = query(options, false)?;
        if Instant::now() >= deadline {
            return Err(SessionError::Timeout("connect query"));
        }
        // SAFETY: info retains the native destination through fi_connect.
        let address = unsafe { d7y_rdma_session_dest(info.as_ptr()) };
        if address.is_null() {
            return Err(SessionError::Protocol("query returned no destination"));
        }
        let fabric = crate::resource::fabric::fabric_from_info(info.duplicate()?)?;
        let mut session = Self::build(fabric, &info, options.timeout, budget, permit, &mut false)?;
        if Instant::now() >= deadline {
            return Err(SessionError::Timeout("connect setup"));
        }
        check("fi_connect", unsafe {
            d7y_rdma_ep_connect(session.resources()?.ep.handle.as_ptr()?, address)
        })?;
        session.wait_connected(deadline)?;
        Ok(session)
    }
    pub(super) fn build(
        fabric: Fabric,
        info: &SelectedInfo,
        timeout: Duration,
        budget: ResourceBudget,
        permit: crate::limits::Permit,
        endpoint_opened: &mut bool,
    ) -> Result<Self, SessionError> {
        // SAFETY: info owns the complete query or CM result, alive throughout setup.
        check("validate connection fi_info", unsafe {
            d7y_rdma_session_validate(info.as_ptr())
        })?;
        let max_size = unsafe { d7y_rdma_session_max_size(info.as_ptr()) };
        if max_size < budget.limits().max_message_size {
            return Err(SessionError::InvalidOptions(
                "control buffer exceeds provider message limit",
            ));
        }
        let mr_mode = unsafe { d7y_rdma_session_mr_mode(info.as_ptr()) };
        let domain = crate::resource::fabric::domain_from_info(&fabric, info.duplicate()?)?;
        let eq = EventQueue::open(&fabric)?;
        let options = CqOptions {
            size: budget.limits().completion_queue_size,
        };
        let tx = domain.open_completion_queue(options)?;
        let rx = domain.open_completion_queue(options)?;
        let ep = Endpoint::open(&domain, &eq, &tx, &rx, info)?;
        *endpoint_opened = true;
        let session = Self {
            inner: Some(Box::new(Resources {
                ep,
                pending: [None, None],
                initial_receive_posted: false,
                exports: Exports::new()?,
                send_buffer: None,
                receive_buffer: None,
                read_pool: Vec::new(),
                read_pool_bytes: 0,
                reads: None,
                tx,
                rx,
                eq,
                domain,
                fabric: Some(fabric),
                budget,
                _session: permit,
                mr_mode,
                max_size,
                next_key: 1,
            })),
            state: State::Connecting,
            timeout,
            deadline: None,
            #[cfg(test)]
            after_read_segment: None,
        };
        // Own the complete bundle before a native bind/enable can fail.
        let r = session.resources()?;
        r.ep.bind_enable(&r.eq, &r.tx, &r.rx)?;
        Ok(session)
    }
    fn invalid_state(&self, operation: &'static str) -> SessionError {
        SessionError::InvalidState {
            operation,
            state: self.state.name(),
        }
    }
    fn resources(&self) -> Result<&Resources, SessionError> {
        self.inner
            .as_deref()
            .ok_or_else(|| self.invalid_state("access resources"))
    }
    fn resources_mut(&mut self) -> Result<&mut Resources, SessionError> {
        let error = self.invalid_state("access resources");
        self.inner.as_deref_mut().ok_or(error)
    }
    /// Post the first request receive while the endpoint is enabled but
    /// before the peer can send its first request.
    pub(super) fn post_initial_receive(&mut self, deadline: Instant) -> Result<(), SessionError> {
        let (buffer, length) = self.receive_control_buffer()?;
        let r = self.resources_mut()?;
        r.pending[CONTROL_RX] = Some(PendingOperation {
            buffer,
            context: Context::new()?,
            kind: Kind::Receive,
        });
        let mut progress = Progress::default();
        loop {
            if Instant::now() >= deadline {
                return Err(SessionError::Timeout("initial receive"));
            }
            if Self::post_control(r, CONTROL_RX, length)? {
                r.initial_receive_posted = true;
                return Ok(());
            }
            progress.wait(deadline, "initial receive")?;
        }
    }

    pub(super) fn accept_connection(&mut self, deadline: Instant) -> Result<(), SessionError> {
        if Instant::now() >= deadline {
            return Err(SessionError::Timeout("accept"));
        }
        // SAFETY: the endpoint owns this FI_CONNREQ and all its bound resources.
        check("fi_accept", unsafe {
            d7y_rdma_ep_accept(self.resources()?.ep.handle.as_ptr()?)
        })?;
        self.wait_connected(deadline)
    }
    pub(super) fn wait_connected(&mut self, deadline: Instant) -> Result<(), SessionError> {
        let mut progress = Progress::default();
        loop {
            if Instant::now() >= deadline {
                return Err(SessionError::Timeout("connect"));
            }
            let r = self.resources()?;
            if let Some(event) = r.eq.poll()? {
                // SAFETY: event and endpoint belong to this connection's EQ.
                if event.fid != r.ep.handle.as_ptr()?
                    || unsafe { d7y_rdma_is_connected(event.event) } == 0
                {
                    return Err(SessionError::UnexpectedEvent {
                        expected: "FI_CONNECTED on this endpoint",
                        event: event.event,
                    });
                }
                self.state = State::Connected;
                return Ok(());
            }
            progress.wait(deadline, "connect")?;
        }
    }
    /// Apply one deadline across all messages, reads and caller work in a request.
    /// Native queries/registration calls cannot be interrupted; expiry is checked
    /// before posting and after each operation. An error requires explicit close.
    pub fn transaction<T>(
        &mut self,
        operation: impl FnOnce(&mut Self) -> Result<T, SessionError>,
    ) -> Result<T, SessionError> {
        self.transaction_until(Instant::now() + self.timeout, operation)
    }
    pub(crate) fn transaction_until<T>(
        &mut self,
        requested: Instant,
        operation: impl FnOnce(&mut Self) -> Result<T, SessionError>,
    ) -> Result<T, SessionError> {
        if self.state != State::Connected {
            return Err(self.invalid_state("start transaction"));
        }
        let previous = self.deadline;
        // Nested calls, including control messages, cannot extend the request budget.
        let deadline = previous.map_or(requested, |existing| existing.min(requested));
        self.deadline = Some(deadline);
        let mut result = if Instant::now() >= deadline {
            Err(SessionError::Timeout("transaction"))
        } else {
            let outcome =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| operation(self)));
            let outcome = match outcome {
                Ok(value) => value,
                Err(payload) => {
                    self.state = State::Failed;
                    self.deadline = previous;
                    std::panic::resume_unwind(payload)
                }
            };
            outcome.and_then(|value| {
                if Instant::now() >= deadline {
                    Err(SessionError::Timeout("transaction"))
                } else {
                    Ok(value)
                }
            })
        };
        if result.is_ok() && self.state != State::Connected {
            result = Err(self.invalid_state("finish transaction"));
        }
        if result.is_err() {
            self.state = State::Failed;
        }
        self.deadline = previous;
        result
    }
    /// Send one bounded control message, reusing the registration after completion.
    pub fn send(&mut self, message: &[u8]) -> Result<(), SessionError> {
        self.transaction(|session| {
            let send = session.send_control_buffer(message)?;
            let [_, sent] = session.transfer(None, Some(send), Progress::default())?;
            let (buffer, _) = sent.ok_or(SessionError::Protocol("missing send completion"))?;
            session.resources_mut()?.send_buffer = Some(buffer);
            Ok(())
        })
    }

    /// Posts the reply receive before sending a control message. Both operations
    /// use the same transaction deadline and retain their buffers on failure.
    pub fn exchange(&mut self, message: &[u8]) -> Result<Vec<u8>, SessionError> {
        self.transaction(|session| {
            let send = session.send_control_buffer(message)?;
            let receive = session.receive_control_buffer()?;
            let [received, sent] =
                session.transfer(Some(receive), Some(send), Progress::default())?;
            let (buffer, _) = sent.ok_or(SessionError::Protocol("missing send completion"))?;
            session.resources_mut()?.send_buffer = Some(buffer);
            session.finish_receive(received)
        })
    }

    /// Receive one control message. Returned bytes do not borrow registered memory.
    pub fn receive(&mut self) -> Result<Vec<u8>, SessionError> {
        self.transaction(|session| session.receive_with_progress(Progress::default()))
    }

    /// Waits for a request between transactions with a longer polling backoff.
    /// Timeout or cancellation closes out the session through its usual teardown.
    pub fn receive_idle(
        &mut self,
        timeout: Duration,
        cancelled: impl Fn() -> bool,
    ) -> Result<Vec<u8>, SessionError> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(SessionError::InvalidOptions("invalid idle receive timeout"))?;
        self.transaction_until(deadline, |session| {
            session.receive_with_progress(Progress::idle(Some(&cancelled)))
        })
    }

    fn send_control_buffer(&mut self, message: &[u8]) -> Result<ControlBuffer, SessionError> {
        let limit = self.resources()?.budget.limits().max_message_size;
        if message.is_empty() || message.len() > limit {
            return Err(SessionError::MessageTooLarge {
                actual: message.len(),
                limit,
            });
        }
        let mut buffer = match self.resources_mut()?.send_buffer.take() {
            Some(buffer) => buffer,
            None => self.register(zeroed(limit)?, false)?,
        };
        buffer.data_mut()?[..message.len()].copy_from_slice(message);
        Ok((buffer, message.len()))
    }

    fn receive_control_buffer(&mut self) -> Result<ControlBuffer, SessionError> {
        let limit = self.resources()?.budget.limits().max_message_size;
        let buffer = match self.resources_mut()?.receive_buffer.take() {
            Some(buffer) => buffer,
            None => self.register(zeroed(limit)?, false)?,
        };
        Ok((buffer, limit))
    }

    fn receive_with_progress(&mut self, progress: Progress<'_>) -> Result<Vec<u8>, SessionError> {
        let receive = if self.resources()?.initial_receive_posted {
            None
        } else {
            Some(self.receive_control_buffer()?)
        };
        let [received, _] = self.transfer(receive, None, progress)?;
        self.finish_receive(received)
    }

    fn finish_receive(&mut self, received: Option<ControlBuffer>) -> Result<Vec<u8>, SessionError> {
        let (buffer, length) =
            received.ok_or(SessionError::Protocol("missing receive completion"))?;
        let mut bytes = zeroed(length)?;
        bytes.copy_from_slice(&buffer.data()?[..length]);
        self.resources_mut()?.receive_buffer = Some(buffer);
        Ok(bytes)
    }
    /// Reserve an export AND both reusable control buffers before accepting a
    /// transfer. Once control buffers are initialized, an admission ResourceLimit
    /// leaves the session usable for an application-level drain/rotate exchange.
    /// Initial control-buffer setup failure requires closing/retrying. Admission is
    /// atomic across
    /// the shared budget, unlike inspecting resource_usage(). A reservation must
    /// be consumed or dropped before rotating/closing the connection.
    pub fn reserve_export(&mut self, length: usize) -> Result<ExportBuffer, SessionError> {
        if self.state != State::Connected {
            return Err(self.invalid_state("reserve export"));
        }
        self.validate_length(length)?;
        let limit = self.resources()?.budget.limits().max_message_size;
        if self.resources()?.send_buffer.is_none() {
            let buffer = self.register(zeroed(limit)?, false)?;
            self.resources_mut()?.send_buffer = Some(buffer);
        }
        if self.resources()?.receive_buffer.is_none() {
            let buffer = self.register(zeroed(limit)?, false)?;
            self.resources_mut()?.receive_buffer = Some(buffer);
        }
        let r = self.resources()?;
        r.exports.next_id()?;
        ExportBuffer::allocate(r.exports.session(), length, &r.budget)
    }

    pub fn resource_usage(&self) -> Result<crate::ResourceUsage, SessionError> {
        Ok(self.resources()?.budget.usage())
    }

    /// Publish an allocation obtained by reserve_export without copying it.
    pub fn export_buffer(&mut self, buffer: ExportBuffer) -> Result<ExportedRegion, SessionError> {
        self.transaction(|session| {
            if buffer.session != session.resources()?.exports.session() {
                return Err(SessionError::Protocol(
                    "export reservation belongs to another session",
                ));
            }
            let r = session.resources_mut()?;
            r.exports.next_id()?;
            let key = r.next_key;
            r.next_key = key
                .checked_add(1)
                .ok_or(SessionError::Protocol("MR key exhausted"))?;
            let buffer = RegisteredBuffer::register_reserved(
                &r.domain,
                buffer.data,
                key,
                true,
                buffer.permit,
            )?;
            session.track_export(buffer)
        })
    }

    /// Export immutable bytes with an application release identity. Prefer
    /// reserve_export/export_buffer for recoverable admission and allocation reuse.
    pub fn export_tracked(&mut self, data: Vec<u8>) -> Result<ExportedRegion, SessionError> {
        self.transaction(|session| {
            session.validate_length(data.len())?;
            session.resources()?.exports.next_id()?;
            let buffer = session.register(data, true)?;
            session.track_export(buffer)
        })
    }
    fn track_export(&mut self, buffer: RegisteredBuffer) -> Result<ExportedRegion, SessionError> {
        let region = RemoteRegion {
            length: buffer.data()?.len() as u64,
            address: buffer.address(self.resources()?.mr_mode)?,
            key: buffer.key()?,
        };
        let id = self.resources_mut()?.exports.insert(buffer)?;
        Ok(ExportedRegion { id, region })
    }

    /// Exports a region without a release ID. The registration lasts until
    /// the endpoint closes successfully.
    #[tracing::instrument(level = "debug", skip_all, fields(bytes = data.len()))]
    pub fn export(&mut self, data: Vec<u8>) -> Result<RemoteRegion, SessionError> {
        self.export_tracked(data).map(|export| export.region)
    }

    /// Deregisters a quiescent export and returns its allocation to the cache.
    /// A duplicate release returns `false`. IDs outside this session's issued
    /// range are errors. Failed deregistration retains the MR, bytes and permit
    /// for retry and disables further I/O.
    ///
    /// # Safety
    /// Every peer must have completed all operations targeting the export and
    /// discarded its address and key. A release message provides this guarantee
    /// only under a trusted peer protocol. Validate provider key revocation and
    /// reuse behavior before using early release. Otherwise retain the export
    /// until endpoint close.
    #[cfg(test)]
    unsafe fn release_export(&mut self, id: ExportId) -> Result<bool, SessionError> {
        if !matches!(self.state, State::Connected | State::Failed) {
            return Err(self.invalid_state("release export"));
        }
        let r = self.resources_mut()?;
        let Some(buffer) = r.exports.get_mut(id)? else {
            return Ok(false);
        };
        let data = match buffer.deregister() {
            Ok(data) => data,
            Err(error) => {
                self.state = State::Failed;
                return Err(error.into());
            }
        };
        r.exports.remove(id);
        if let Some(data) = data {
            r.budget.cache_export_buffer(data);
        }
        Ok(true)
    }
    fn validate_length(&self, length: usize) -> Result<(), SessionError> {
        let r = self.resources()?;
        if length == 0 || length > r.max_size.min(r.budget.limits().max_transfer_size) {
            return Err(SessionError::MessageTooLarge {
                actual: length,
                limit: r.max_size.min(r.budget.limits().max_transfer_size),
            });
        }
        Ok(())
    }
    fn register(&mut self, data: Vec<u8>, remote: bool) -> Result<RegisteredBuffer, SessionError> {
        let r = self.resources_mut()?;
        let key = r.next_key;
        r.next_key = key
            .checked_add(1)
            .ok_or(SessionError::Protocol("MR key exhausted"))?;
        RegisteredBuffer::register(&r.domain, data, key, remote, &r.budget)
    }
    fn post_control(r: &mut Resources, slot: usize, length: usize) -> Result<bool, SessionError> {
        let operation = r.pending[slot]
            .as_mut()
            .ok_or(SessionError::Protocol("missing pending control operation"))?;
        let ep = r.ep.handle.as_ptr()?;
        let data = operation.buffer.pointer()?;
        let desc = operation.buffer.descriptor()?;
        let context = operation.context.pointer();
        // SAFETY: the pending slot owns the buffer, live MR and context
        // from before submission until completion or endpoint close.
        let code = unsafe {
            if slot == CONTROL_RX {
                d7y_rdma_post_recv(ep, data, length, desc, context)
            } else {
                d7y_rdma_post_send(ep, data, length, desc, context)
            }
        };
        if unsafe { d7y_rdma_is_again(code) } != 0 {
            return Ok(false);
        }
        check("post control transfer", code)?;
        Ok(true)
    }

    fn transfer(
        &mut self,
        receive: Option<ControlBuffer>,
        send: Option<ControlBuffer>,
        mut progress: Progress<'_>,
    ) -> Result<[Option<ControlBuffer>; 2], SessionError> {
        let deadline = self.deadline.ok_or(SessionError::InvalidState {
            operation: "transfer",
            state: "missing deadline",
        })?;
        let r = self.resources_mut()?;
        let initial_receive = r.initial_receive_posted && receive.is_none() && send.is_none();
        if r.pending[CONTROL_RX].is_some() != initial_receive || r.pending[CONTROL_TX].is_some() {
            return Err(SessionError::InvalidState {
                operation: "transfer",
                state: "operation pending",
            });
        }
        r.initial_receive_posted = false;
        let mut lengths = [0; 2];
        if initial_receive {
            lengths[CONTROL_RX] = r.budget.limits().max_message_size;
        }
        let mut posted = [initial_receive, false];
        let mut completed = [None, None];
        for (slot, buffer) in [receive, send].into_iter().enumerate() {
            if let Some((buffer, length)) = buffer {
                lengths[slot] = length;
                r.pending[slot] = Some(PendingOperation {
                    buffer,
                    context: Context::new()?,
                    kind: if slot == CONTROL_RX {
                        Kind::Receive
                    } else {
                        Kind::Send
                    },
                });
            }
        }

        while r.pending.iter().any(Option::is_some) {
            if Instant::now() >= deadline {
                return Err(SessionError::Timeout("control transfer"));
            }
            // If posting the receive is backpressured, don't send the request
            // until its reply buffer is in place. Drive both queues meanwhile.
            for slot in [CONTROL_RX, CONTROL_TX] {
                if r.pending[slot].is_none() || posted[slot] {
                    continue;
                }
                if !Self::post_control(r, slot, lengths[slot])? {
                    break;
                }
                posted[slot] = true;
            }
            for (slot, cq) in [(CONTROL_RX, &r.rx), (CONTROL_TX, &r.tx)] {
                let Some(event) = cq.poll()? else {
                    continue;
                };
                let operation = r.pending[slot]
                    .as_ref()
                    .filter(|_| posted[slot])
                    .ok_or(SessionError::Protocol("unexpected control completion"))?;
                let context_matches = event.context == operation.context.pointer();
                if !context_matches
                    || unsafe { d7y_rdma_completion_matches(event.flags, operation.kind as i32) }
                        == 0
                {
                    return Err(SessionError::CompletionMismatch {
                        operation: operation.kind.name(),
                        queue: if slot == CONTROL_RX {
                            "receive"
                        } else {
                            "transmit"
                        },
                        flags: event.flags,
                        context_matches,
                    });
                }
                let length = if slot == CONTROL_RX {
                    if event.length == 0 || event.length > lengths[slot] {
                        return Err(SessionError::Protocol("received frame length mismatch"));
                    }
                    event.length
                } else {
                    lengths[slot]
                };
                completed[slot] = r.pending[slot].take().map(|entry| (entry.buffer, length));
            }
            if r.pending.iter().all(Option::is_none) {
                break;
            }
            Self::check_peer(r)?;
            progress.wait(deadline, "control transfer")?;
        }
        Ok(completed)
    }

    fn check_peer(r: &Resources) -> Result<(), SessionError> {
        if let Some(event) = r.eq.poll()? {
            if unsafe { d7y_rdma_is_shutdown(event.event) } != 0 {
                return Err(SessionError::Disconnected);
            }
            return Err(SessionError::UnexpectedEvent {
                expected: "FI_SHUTDOWN",
                event: event.event,
            });
        }
        Ok(())
    }

    /// Close endpoint before memory and queues. Failures retain resources for retry.
    pub fn try_close(&mut self) -> Result<(), SessionError> {
        let Some(r) = self.inner.as_mut() else {
            return Ok(());
        };
        let cleanup = Stage::new("session_close");
        self.state = State::Failed;
        // Keep pending buffers and contexts until endpoint close succeeds.
        // Shutdown does not establish completion of posted operations.
        if let Ok(ep) = r.ep.handle.as_ptr() {
            // SAFETY: the endpoint and its dependencies are still live.
            let code = unsafe { d7y_rdma_ep_shutdown(ep) };
            if code < 0 {
                tracing::debug!(code, "RDMA shutdown failed; attempting endpoint close");
            }
            // Drive manual progress and consume cancellation completions
            // while their contexts and allocations are still retained.
            // A CQ error must not prevent attempting endpoint close.
            for _ in 0..16 {
                let tx = r.tx.poll();
                let rx = r.rx.poll();
                if matches!(tx, Ok(None)) && matches!(rx, Ok(None)) {
                    break;
                }
                if let Err(error) = tx {
                    tracing::debug!(%error, "TX CQ during shutdown");
                }
                if let Err(error) = rx {
                    tracing::debug!(%error, "RX CQ during shutdown");
                }
            }
        }
        handle::try_close(&mut r.ep.handle)?;
        for slot in &mut r.pending {
            if let Some(operation) = slot.as_mut() {
                operation.buffer.try_close()?;
            }
            slot.take();
        }
        if let Some(reads) = r.reads.as_mut() {
            for entry in &mut reads.entries {
                entry.value.buffer.try_close()?;
            }
        }
        r.reads.take();
        for buffer in &mut r.read_pool {
            buffer.try_close()?;
        }
        r.read_pool.clear();
        r.read_pool_bytes = 0;
        for buffer in r.exports.values_mut() {
            buffer.try_close()?;
        }
        r.exports.clear();
        for slot in [&mut r.send_buffer, &mut r.receive_buffer] {
            if let Some(buffer) = slot.as_mut() {
                buffer.try_close()?;
            }
            slot.take();
        }
        r.tx.try_close()?;
        r.rx.try_close()?;
        handle::try_close(&mut r.eq.handle)?;
        r.domain.try_close()?;
        if let Some(fabric) = r.fabric.as_mut() {
            if Arc::strong_count(&fabric.inner) == 1 {
                fabric.try_close()?;
            }
        }
        // An accepted session may share Fabric with the Listener. Release
        // our reference, leaving final close to the last owner.
        r.fabric.take();
        self.inner.take();
        self.state = State::Closed;
        cleanup.finish(Ok(()))
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if let Err(error) = self.try_close() {
            tracing::error!(%error, "session close failed; retaining live resources and in-flight memory");
            if let Some(r) = self.inner.as_ref() {
                r.budget.cleanup_failed();
            }
            std::mem::forget(self.inner.take());
        }
    }
}

fn zeroed(length: usize) -> Result<Vec<u8>, SessionError> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| SessionError::Allocation { bytes: length })?;
    bytes.resize(length, 0);
    Ok(bytes)
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
