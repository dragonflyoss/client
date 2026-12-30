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

//! Async command boundary for a thread-affine native Session.

use crate::timing::Stage;
use crate::{ResourceBudget, Session, SessionError, SessionOptions};
use tokio::sync::{mpsc, oneshot};

type Job = Box<dyn FnOnce(&mut Session) + Send>;
enum Command {
    Run(Job),
    Close(oneshot::Sender<Result<(), SessionError>>),
}

/// Bounded async handle to a connection owned by one dedicated OS thread.
///
/// Submit a whole request with [`Self::execute`] to share one deadline. A queued
/// request is skipped if its caller drops the reply. In-flight work keeps its
/// native resources on the owner thread. Use [`Self::close`] to observe cleanup
/// errors. Dropping the worker only disconnects the queue.
pub struct SessionWorker {
    sender: mpsc::Sender<Command>,
    timeout: std::time::Duration,
}
impl SessionWorker {
    pub async fn connect_with_budget(
        options: SessionOptions,
        queue_capacity: usize,
        budget: ResourceBudget,
    ) -> Result<Self, SessionError> {
        options.validate()?;
        let deadline = std::time::Instant::now() + options.timeout;
        Self::connect_until(options, queue_capacity, budget, deadline, ()).await
    }

    /// Keep the caller's admission guard on the native owner through connect,
    /// execution and teardown, including when the async waiter times out.
    pub async fn connect_until(
        options: SessionOptions,
        queue_capacity: usize,
        budget: ResourceBudget,
        deadline: std::time::Instant,
        owner: impl Send + 'static,
    ) -> Result<Self, SessionError> {
        options.validate()?;
        Self::connect_using(
            options,
            queue_capacity,
            budget,
            deadline,
            owner,
            Session::connect_until,
        )
        .await
    }

    async fn connect_using(
        options: SessionOptions,
        queue_capacity: usize,
        budget: ResourceBudget,
        deadline: std::time::Instant,
        owner: impl Send + 'static,
        connect: fn(
            &SessionOptions,
            ResourceBudget,
            std::time::Instant,
        ) -> Result<Session, SessionError>,
    ) -> Result<Self, SessionError> {
        if queue_capacity == 0 || queue_capacity > 1024 {
            return Err(SessionError::InvalidOptions(
                "worker queue capacity must be in 1..=1024",
            ));
        }
        let timeout = options.timeout;
        let (sender, mut receiver) = mpsc::channel(queue_capacity);
        let (ready_tx, ready_rx) = oneshot::channel();
        std::thread::Builder::new()
            .name("dragonfly-rdma".into())
            .spawn(move || {
                let _owner = owner;
                let mut session = match connect(&options, budget, deadline) {
                    Ok(session) => session,
                    Err(error) => {
                        let _ = ready_tx.send(Err(error));
                        return;
                    }
                };
                // A cancelled connect must close the connection on its owning thread.
                if ready_tx.send(Ok(())).is_err() {
                    return;
                }
                while let Some(command) = receiver.blocking_recv() {
                    match command {
                        Command::Run(job) => job(&mut session),
                        Command::Close(reply) => {
                            let result = session.try_close();
                            let closed = result.is_ok();
                            let _ = reply.send(result);
                            if closed {
                                return;
                            }
                        }
                    }
                }
                // Session::Drop preserves the resource bundle if provider close fails.
            })
            .map_err(|_| SessionError::WorkerStopped)?;
        tokio::time::timeout_at(deadline.into(), ready_rx)
            .await
            .map_err(|_| SessionError::Timeout("connect"))?
            .map_err(|_| SessionError::WorkerStopped)??;
        Ok(Self { sender, timeout })
    }
    /// Run a complete request on the native owner, including queue wait in its deadline.
    pub async fn execute<T: Send + 'static>(
        &mut self,
        operation: impl FnOnce(&mut Session) -> Result<T, SessionError> + Send + 'static,
    ) -> Result<T, SessionError> {
        self.execute_until(std::time::Instant::now() + self.timeout, operation)
            .await
    }

    /// Include an application admission wait in the native request deadline.
    pub async fn execute_until<T: Send + 'static>(
        &mut self,
        deadline: std::time::Instant,
        operation: impl FnOnce(&mut Session) -> Result<T, SessionError> + Send + 'static,
    ) -> Result<T, SessionError> {
        let (reply, result) = oneshot::channel();
        let queue = Stage::new("worker_queue");
        let span = tracing::Span::current();
        let job = Box::new(move |session: &mut Session| {
            let _entered = span.enter();
            if reply.is_closed() {
                return;
            }
            let admitted = if std::time::Instant::now() >= deadline {
                Err(SessionError::Timeout("worker queue"))
            } else {
                Ok(())
            };
            let value = queue
                .finish(admitted)
                .and_then(|()| session.transaction_until(deadline, operation));
            let _ = reply.send(value);
        });
        // Queue admission consumes the same deadline as the native transaction.
        tokio::time::timeout_at(
            tokio::time::Instant::from_std(deadline),
            self.sender.send(Command::Run(job)),
        )
        .await
        .map_err(|_| SessionError::Timeout("worker queue"))?
        .map_err(|_| SessionError::WorkerStopped)?;
        tokio::time::timeout_at(deadline.into(), result)
            .await
            .map_err(|_| SessionError::Timeout("worker transaction"))?
            .map_err(|_| SessionError::WorkerStopped)?
    }
    /// Retryable explicit cleanup; a failed close leaves the worker owning resources.
    pub async fn close(&mut self) -> Result<(), SessionError> {
        let (reply, result) = oneshot::channel();
        self.sender
            .send(Command::Close(reply))
            .await
            .map_err(|_| SessionError::WorkerStopped)?;
        result.await.map_err(|_| SessionError::WorkerStopped)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn invalid_worker_options_are_rejected_before_starting_a_thread() {
        let options = SessionOptions::new("127.0.0.1", 1);
        let budget = ResourceBudget::new(options.limits.clone()).unwrap();
        assert!(matches!(
            SessionWorker::connect_with_budget(options, 0, budget).await,
            Err(SessionError::InvalidOptions(_))
        ));
    }
    #[cfg(all(target_os = "linux", feature = "rdma"))]
    #[tokio::test]
    async fn dropping_connect_waiter_releases_native_session_budget() {
        use crate::session::{connection::Session, listener::Listener};

        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let options = SessionOptions {
            provider: "tcp".into(),
            timeout: std::time::Duration::from_secs(5),
            ..SessionOptions::new("127.0.0.1", port)
        };
        let server_options = options.clone();
        let (ready_tx, ready_rx) = oneshot::channel();
        let (accept_tx, accept_rx) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let budget = ResourceBudget::new(server_options.limits.clone()).unwrap();
            let mut listener = Listener::bind_native(&server_options, budget.clone()).unwrap();
            ready_tx.send(()).unwrap();
            accept_rx.recv_timeout(server_options.timeout).unwrap();
            let mut session = listener.accept().unwrap();
            assert!(session.receive().is_err());
            session.try_close().unwrap();
            listener.try_close().unwrap();
            assert_eq!(budget.usage().sessions, 0);
        });
        ready_rx.await.unwrap();
        let budget = ResourceBudget::new(options.limits.clone()).unwrap();
        let mut connect = Box::pin(SessionWorker::connect_using(
            options,
            1,
            budget.clone(),
            std::time::Instant::now() + std::time::Duration::from_secs(5),
            (),
            Session::connect_native_until,
        ));
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                tokio::select! {
                    _ = &mut connect => panic!("connected before the server accepted"),
                    _ = tokio::time::sleep(std::time::Duration::from_millis(5)) => {}
                }
                if budget.usage().sessions == 1 {
                    break;
                }
            }
        })
        .await
        .unwrap();
        drop(connect);
        accept_tx.send(()).unwrap();
        server.join().unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while budget.usage().sessions != 0 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(budget.usage().registered_bytes, 0);
        assert_eq!(budget.usage().cleanup_failures, 0);
    }

    #[cfg(all(target_os = "linux", feature = "rdma"))]
    #[tokio::test]
    async fn cancelled_waiter_does_not_free_in_flight_resources_or_interleave_requests() {
        use crate::session::{connection::Session, listener::Listener};
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let options = SessionOptions {
            provider: "tcp".into(),
            ..SessionOptions::new("127.0.0.1", port)
        };
        let server_options = options.clone();
        let (ready_tx, ready_rx) = oneshot::channel();
        let (started_tx, started_rx) = oneshot::channel();
        let server = std::thread::spawn(move || {
            let budget = ResourceBudget::new(server_options.limits.clone()).unwrap();
            let mut listener = Listener::bind_native(&server_options, budget).unwrap();
            ready_tx.send(()).unwrap();
            let mut session = listener.accept().unwrap();
            assert_eq!(session.receive().unwrap(), b"first");
            started_tx.send(()).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(100));
            session.send(b"first done").unwrap();
            assert_eq!(session.receive().unwrap(), b"second");
            session.send(b"second done").unwrap();
            session.try_close().unwrap();
            listener.try_close().unwrap();
        });
        ready_rx.await.unwrap();
        let budget = ResourceBudget::new(options.limits.clone()).unwrap();
        let mut worker = SessionWorker::connect_using(
            options,
            1,
            budget.clone(),
            std::time::Instant::now() + std::time::Duration::from_secs(5),
            (),
            Session::connect_native_until,
        )
        .await
        .unwrap();
        let mut request = Box::pin(worker.execute(|session| {
            session.send(b"first")?;
            session.receive()
        }));
        tokio::select! {
            result = &mut request => panic!("request finished before cancellation: {result:?}"),
            _ = started_rx => {}
        }
        drop(request);
        assert!(budget.usage().registered_bytes > 0);
        let second = worker
            .execute(|session| {
                session.send(b"second")?;
                session.receive()
            })
            .await
            .unwrap();
        assert_eq!(second, b"second done");
        worker.close().await.unwrap();
        assert_eq!(budget.usage().registered_bytes, 0);
        assert_eq!(budget.usage().sessions, 0);
        server.join().unwrap();
    }
    #[cfg(all(target_os = "linux", feature = "rdma"))]
    #[tokio::test]
    async fn timeout_replies_before_blocked_owner_releases_native_resources() {
        use crate::session::listener::Listener;
        use std::sync::Arc;
        use std::time::{Duration, Instant};

        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let options = SessionOptions {
            provider: "tcp".into(),
            timeout: Duration::from_secs(5),
            ..SessionOptions::new("127.0.0.1", port)
        };
        let server_options = options.clone();
        let (ready_tx, ready_rx) = oneshot::channel();
        let (unblock_tx, unblock_rx) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let budget = ResourceBudget::new(server_options.limits.clone()).unwrap();
            let mut listener = Listener::bind_native(&server_options, budget).unwrap();
            ready_tx.send(()).unwrap();
            let mut first = listener.accept().unwrap();
            assert_eq!(first.receive().unwrap(), b"before blocking");
            // Simulate a late completion while the client is still inside its
            // blocking operation. It must never revive the timed-out result.
            first.send(b"late").unwrap();
            let _ = first.receive();
            first.try_close().unwrap();
            let mut second = listener.accept().unwrap();
            assert_eq!(second.receive().unwrap(), b"recovered");
            second.send(b"ok").unwrap();
            let _ = second.receive();
            second.try_close().unwrap();
            listener.try_close().unwrap();
        });
        ready_rx.await.unwrap();
        let budget = ResourceBudget::new(options.limits.clone()).unwrap();
        let owner = Arc::new(());
        let weak = Arc::downgrade(&owner);
        let mut worker = SessionWorker::connect_using(
            options.clone(),
            1,
            budget.clone(),
            Instant::now() + options.timeout,
            owner,
            Session::connect_native_until,
        )
        .await
        .unwrap();
        let (entered_tx, mut entered_rx) = oneshot::channel();
        let result = {
            let request = worker.execute_until(
                Instant::now() + Duration::from_millis(500),
                move |session| {
                    session.send(b"before blocking")?;
                    entered_tx.send(()).unwrap();
                    unblock_rx.recv_timeout(Duration::from_secs(4)).unwrap();
                    session.receive()
                },
            );
            tokio::pin!(request);
            tokio::select! {
                result = &mut request => panic!("operation ended before entering blocking call: {result:?}"),
                entered = &mut entered_rx => entered.unwrap(),
            }
            request.await
        };
        assert!(matches!(
            result,
            Err(SessionError::Timeout("worker transaction"))
        ));
        drop(worker);
        assert!(weak.upgrade().is_some());
        assert_eq!(budget.usage().sessions, 1);
        assert!(budget.usage().registered_bytes > 0);
        unblock_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while weak.upgrade().is_some() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(budget.usage().sessions, 0);
        assert_eq!(budget.usage().registered_bytes, 0);
        assert_eq!(budget.usage().cleanup_failures, 0);

        let mut worker = SessionWorker::connect_using(
            options.clone(),
            1,
            budget.clone(),
            Instant::now() + options.timeout,
            (),
            Session::connect_native_until,
        )
        .await
        .unwrap();
        assert_eq!(
            worker
                .execute(|session| session.exchange(b"recovered"))
                .await
                .unwrap(),
            b"ok"
        );
        worker.close().await.unwrap();
        assert_eq!(budget.usage().sessions, 0);
        server.join().unwrap();
    }
}
