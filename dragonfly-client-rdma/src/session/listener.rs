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

use super::connection::Session;
use super::progress::Progress;
use super::*;
use crate::ffi::query_session as query;
use crate::ffi::raw::*;
use crate::resource::endpoint::{EventQueue, PassiveEndpoint};
use crate::resource::handle;
use crate::{Fabric, ResourceBudget};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Instant;

/// One listening endpoint. Each accepted Session gets its own EQ and CQs.
pub struct Listener {
    pep: PassiveEndpoint,
    eq: EventQueue,
    fabric: Fabric,
    options: SessionOptions,
    budget: ResourceBudget,
}

struct AcceptedSession(Session);

// SAFETY: the handoff moves the whole FI_THREAD_DOMAIN ownership group.
// The listener keeps no reference to the accepted domain, endpoint or queues.
// Only the fabric is shared, and its control operations are thread-safe.
unsafe impl Send for AcceptedSession {}

impl AcceptedSession {
    fn run(self, serve: impl FnOnce(Session)) {
        serve(self.0);
    }
}

impl Listener {
    pub fn bind(options: &SessionOptions) -> Result<Self, SessionError> {
        options.validate()?;
        Self::bind_with_budget(options, ResourceBudget::new(options.limits.clone())?)
    }

    pub fn bind_with_budget(
        options: &SessionOptions,
        budget: ResourceBudget,
    ) -> Result<Self, SessionError> {
        options.validate()?;
        Self::bind_native(options, budget)
    }

    pub(crate) fn bind_native(
        options: &SessionOptions,
        budget: ResourceBudget,
    ) -> Result<Self, SessionError> {
        let info = query(options, true)?;
        let fabric = crate::resource::fabric::fabric_from_info(info.duplicate()?)?;
        let eq = EventQueue::open(&fabric)?;
        let pep = PassiveEndpoint::listen(&fabric, &eq, &info)?;
        Ok(Self {
            pep,
            eq,
            fabric,
            options: options.clone(),
            budget,
        })
    }

    pub fn accept(&mut self) -> Result<Session, SessionError> {
        self.accept_with_timeout(self.options.timeout)
    }

    /// Bound idle listener waits separately from accepted session transactions.
    pub fn accept_with_timeout(
        &mut self,
        timeout: std::time::Duration,
    ) -> Result<Session, SessionError> {
        self.accept_session(timeout, None, false)
    }

    fn accept_session(
        &mut self,
        timeout: Duration,
        handshake_timeout: Option<Duration>,
        post_initial_receive: bool,
    ) -> Result<Session, SessionError> {
        if timeout.is_zero() || timeout > std::time::Duration::from_secs(600) {
            return Err(SessionError::InvalidOptions(
                "accept timeout must be in (0, 600] seconds",
            ));
        }
        let deadline = Instant::now() + timeout;
        let mut progress = Progress::idle(None);
        loop {
            if let Some(event) = self.eq.poll()? {
                if unsafe { d7y_rdma_is_connreq(event.event) } == 0
                    || event.fid != self.pep.handle.as_ptr()?
                {
                    return Err(SessionError::UnexpectedEvent {
                        expected: "FI_CONNREQ on this listener",
                        event: event.event,
                    });
                }
                let info = event
                    .info
                    .ok_or(SessionError::Protocol("connection request has no fi_info"))?;
                let deadline =
                    handshake_timeout.map_or(deadline, |timeout| Instant::now() + timeout);
                let mut endpoint_opened = false;
                let result = (|| {
                    let permit = self.budget.session()?;
                    let fabric = Fabric {
                        inner: Arc::clone(&self.fabric.inner),
                    };
                    let mut session = Session::build(
                        fabric,
                        &info,
                        self.options.timeout,
                        self.budget.clone(),
                        permit,
                        &mut endpoint_opened,
                    )?;
                    if post_initial_receive {
                        session.post_initial_receive(deadline)?;
                    }
                    session.accept_connection(deadline)?;
                    Ok(session)
                })();
                // Before endpoint creation the listener must reject a failed
                // request. After that, endpoint teardown owns cleanup.
                if result.is_err() && !endpoint_opened {
                    self.pep.reject(&info);
                }
                return result;
            }
            progress.wait(deadline, "accept")?;
        }
    }

    /// Accepts a connection and moves its exclusive ownership to a new thread.
    /// The shared resource budget bounds the number of outstanding workers.
    pub fn accept_and_spawn(
        &mut self,
        timeout: Duration,
        serve: impl FnOnce(Session) + Send + 'static,
    ) -> Result<JoinHandle<()>, SessionError> {
        self.spawn_session(timeout, false, serve)
    }

    /// Posts the first control receive before accepting. The worker must first
    /// call Session::receive or Session::receive_idle to consume that request.
    pub fn accept_and_spawn_receiving(
        &mut self,
        timeout: Duration,
        serve: impl FnOnce(Session) + Send + 'static,
    ) -> Result<JoinHandle<()>, SessionError> {
        self.spawn_session(timeout, true, serve)
    }

    fn spawn_session(
        &mut self,
        timeout: Duration,
        post_initial_receive: bool,
        serve: impl FnOnce(Session) + Send + 'static,
    ) -> Result<JoinHandle<()>, SessionError> {
        let handshake_timeout = self.options.timeout.min(Duration::from_secs(2));
        let session = AcceptedSession(self.accept_session(
            timeout,
            Some(handshake_timeout),
            post_initial_receive,
        )?);
        thread::Builder::new()
            .name("dragonfly-rdma-upload".into())
            .spawn(move || session.run(serve))
            .map_err(|_| SessionError::WorkerStopped)
    }

    /// May report InUse while accepted sessions still retain the fabric.
    pub fn try_close(&mut self) -> Result<(), SessionError> {
        handle::try_close(&mut self.pep.handle)?;
        handle::try_close(&mut self.eq.handle)?;
        self.fabric.try_close()?;
        Ok(())
    }
}
