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

use crate::resource::task::Task;
use dragonfly_client_config::dfdaemon::{Config, Reannounce};
use dragonfly_client_storage::{metadata, Storage};
use dragonfly_client_util::{id_generator::IDGenerator, shutdown};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, Semaphore};
use tokio::task::JoinSet;
use tracing::{debug, info, instrument, warn};

/// Re-announces finished tasks persisted in local storage to the scheduler after
/// dfdaemon restarts with `storage.keep` enabled, so the persisted cache becomes
/// visible to P2P scheduling again without waiting for new requests.
pub struct PersistedTaskReannouncer {
    /// Configuration of the dfdaemon.
    config: Arc<Config>,

    /// ID of the host.
    host_id: String,

    /// Generator for peer IDs.
    id_generator: Arc<IDGenerator>,

    /// Local storage instance.
    storage: Arc<Storage>,

    /// Task manager used to send metadata_only announcements.
    task: Arc<Task>,

    /// Used to shut down the reannouncer.
    shutdown: shutdown::Shutdown,

    /// Used to notify that the reannouncer shutdown is complete.
    _shutdown_complete: mpsc::UnboundedSender<()>,
}

impl PersistedTaskReannouncer {
    /// Creates a new persisted task reannouncer.
    pub fn new(
        config: Arc<Config>,
        host_id: String,
        id_generator: Arc<IDGenerator>,
        storage: Arc<Storage>,
        task: Arc<Task>,
        shutdown: shutdown::Shutdown,
        shutdown_complete_tx: mpsc::UnboundedSender<()>,
    ) -> Self {
        Self {
            config,
            host_id,
            id_generator,
            storage,
            task,
            shutdown,
            _shutdown_complete: shutdown_complete_tx,
        }
    }

    /// Runs the startup re-announcement once and returns.
    #[instrument(skip_all)]
    pub async fn run(&self) {
        let reannounce = &self.config.storage.reannounce;
        if !self.config.storage.keep || !reannounce.enable {
            return;
        }

        let mut shutdown = self.shutdown.clone();
        if !reannounce.max_jitter.is_zero() {
            let jitter =
                Duration::from_millis(fastrand::u64(..=reannounce.max_jitter.as_millis() as u64));
            debug!("delay persisted task re-announcement by {:?}", jitter);
            tokio::select! {
                _ = tokio::time::sleep(jitter) => {}
                _ = shutdown.recv() => return
            }
        }

        let tasks = match self.storage.get_tasks() {
            Ok(tasks) => select_tasks(tasks, reannounce),
            Err(err) => {
                warn!("list persisted tasks for re-announcement failed: {}", err);
                return;
            }
        };
        if tasks.is_empty() {
            info!("no persisted tasks to re-announce");
            return;
        }

        info!("start to re-announce {} persisted tasks", tasks.len());
        let semaphore = Arc::new(Semaphore::new(reannounce.concurrency.max(1)));
        let mut join_set = JoinSet::new();
        let total = tasks.len();
        for task_metadata in tasks {
            let permit = tokio::select! {
                permit = semaphore.clone().acquire_owned() => match permit {
                    Ok(permit) => permit,
                    Err(_) => return,
                },
                _ = shutdown.recv() => break,
            };

            let task = self.task.clone();
            let host_id = self.host_id.clone();
            let peer_id = self.id_generator.peer_id();
            let timeout = reannounce.timeout;
            join_set.spawn(async move {
                let _permit = permit;
                if let Err(err) = task
                    .announce_local_task(
                        &task_metadata,
                        host_id.as_str(),
                        peer_id.as_str(),
                        timeout,
                    )
                    .await
                {
                    debug!(
                        "re-announce persisted task {} failed: {}",
                        task_metadata.id, err
                    );
                }
            });

            if !reannounce.interval.is_zero() {
                tokio::select! {
                    _ = tokio::time::sleep(reannounce.interval) => {}
                    _ = shutdown.recv() => break,
                }
            }
        }

        while join_set.join_next().await.is_some() {}
        info!("re-announced {} persisted tasks", total);
    }
}

/// Selects finished tasks with recent activity, newest first, up to `max_tasks`.
fn select_tasks(mut tasks: Vec<metadata::Task>, reannounce: &Reannounce) -> Vec<metadata::Task> {
    tasks.retain(|task| {
        task.is_finished()
            && !task.is_failed()
            && task.content_length().is_some()
            && task.piece_length().is_some()
            && !task.is_expired(reannounce.task_max_age)
    });
    tasks.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
    tasks.truncate(reannounce.max_tasks);
    tasks
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dynconfig::Dynconfig;
    use crate::grpc::scheduler::SchedulerClient;
    use bytesize::ByteSize;
    use chrono::{Duration as ChronoDuration, Utc};
    use dragonfly_api::scheduler::v2::{
        announce_peer_request, announce_peer_response,
        scheduler_server::{Scheduler, SchedulerServer},
        AnnouncePeerRequest, AnnouncePeerResponse, MetadataOnlyResponse,
    };
    use dragonfly_client_backend::BackendFactory;
    use dragonfly_client_util::ratelimiter::new_bandwidth_limiter;
    use std::sync::Mutex as StdMutex;
    use tempfile::tempdir;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
    use tonic::{Request, Status};

    fn finished_task(id: &str, age_secs: i64) -> metadata::Task {
        let updated_at = Utc::now().naive_utc() - ChronoDuration::seconds(age_secs);
        metadata::Task {
            id: id.to_string(),
            piece_length: Some(1024),
            content_length: Some(4096),
            updated_at,
            created_at: updated_at,
            finished_at: Some(updated_at),
            ..Default::default()
        }
    }

    #[test]
    fn select_tasks_keeps_recent_finished_tasks_newest_first_within_limit() {
        let mut unfinished = finished_task("unfinished", 10);
        unfinished.finished_at = None;
        let mut failed = finished_task("failed", 10);
        failed.failed_at = Some(Utc::now().naive_utc());
        let mut no_length = finished_task("no-length", 10);
        no_length.content_length = None;

        let reannounce = Reannounce {
            enable: true,
            max_tasks: 2,
            task_max_age: Duration::from_secs(3600),
            ..Default::default()
        };
        let selected = select_tasks(
            vec![
                finished_task("old-but-valid", 300),
                finished_task("expired", 7200),
                unfinished,
                failed,
                no_length,
                finished_task("newest", 5),
                finished_task("middle", 60),
            ],
            &reannounce,
        );

        let ids: Vec<&str> = selected.iter().map(|task| task.id.as_str()).collect();
        assert_eq!(ids, vec!["newest", "middle"]);
    }

    #[derive(Clone, Default)]
    struct MetadataOnlyScheduler {
        registrations: Arc<StdMutex<Vec<AnnouncePeerRequest>>>,
        completions: Arc<StdMutex<Vec<String>>>,
    }

    #[tonic::async_trait]
    impl Scheduler for MetadataOnlyScheduler {
        type AnnouncePeerStream = ReceiverStream<Result<AnnouncePeerResponse, Status>>;
        type AnnounceCachePeerStream =
            ReceiverStream<Result<dragonfly_api::scheduler::v2::AnnounceCachePeerResponse, Status>>;
        type AnnouncePersistentPeerStream = ReceiverStream<
            Result<dragonfly_api::scheduler::v2::AnnouncePersistentPeerResponse, Status>,
        >;
        type AnnouncePersistentCachePeerStream = ReceiverStream<
            Result<dragonfly_api::scheduler::v2::AnnouncePersistentCachePeerResponse, Status>,
        >;

        async fn announce_peer(
            &self,
            request: Request<tonic::Streaming<AnnouncePeerRequest>>,
        ) -> Result<tonic::Response<Self::AnnouncePeerStream>, Status> {
            let mut in_stream = request.into_inner();
            let (out_tx, out_rx) = mpsc::channel(4);
            let register = in_stream
                .message()
                .await?
                .ok_or_else(|| Status::invalid_argument("missing register request"))?;
            let is_metadata_only = matches!(
                &register.request,
                Some(announce_peer_request::Request::RegisterPeerRequest(req))
                    if req.download.as_ref().is_some_and(|d| d.metadata_only)
            );
            assert!(is_metadata_only, "re-announcement must set metadata_only");
            self.registrations.lock().unwrap().push(register);

            out_tx
                .send(Ok(AnnouncePeerResponse {
                    response: Some(announce_peer_response::Response::MetadataOnlyResponse(
                        MetadataOnlyResponse {},
                    )),
                }))
                .await
                .map_err(|err| Status::internal(err.to_string()))?;

            let completions = self.completions.clone();
            tokio::spawn(async move {
                while let Ok(Some(req)) = in_stream.message().await {
                    if matches!(
                        req.request,
                        Some(announce_peer_request::Request::DownloadPeerFinishedRequest(
                            _
                        ))
                    ) {
                        completions.lock().unwrap().push(req.task_id);
                        break;
                    }
                }
            });

            Ok(tonic::Response::new(ReceiverStream::new(out_rx)))
        }

        async fn stat_peer(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::StatPeerRequest>,
        ) -> Result<tonic::Response<dragonfly_api::common::v2::Peer>, Status> {
            unimplemented!()
        }
        async fn delete_peer(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::DeletePeerRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn stat_task(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::StatTaskRequest>,
        ) -> Result<tonic::Response<dragonfly_api::common::v2::Task>, Status> {
            unimplemented!()
        }
        async fn delete_task(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::DeleteTaskRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn list_peers(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::ListPeersRequest>,
        ) -> Result<tonic::Response<dragonfly_api::scheduler::v2::ListPeersResponse>, Status>
        {
            unimplemented!()
        }
        async fn announce_host(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::AnnounceHostRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn list_hosts(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::ListHostsRequest>,
        ) -> Result<tonic::Response<dragonfly_api::scheduler::v2::ListHostsResponse>, Status>
        {
            unimplemented!()
        }
        async fn delete_host(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::DeleteHostRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn announce_cache_peer(
            &self,
            _request: Request<
                tonic::Streaming<dragonfly_api::scheduler::v2::AnnounceCachePeerRequest>,
            >,
        ) -> Result<tonic::Response<Self::AnnounceCachePeerStream>, Status> {
            unimplemented!()
        }
        async fn stat_cache_peer(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::StatCachePeerRequest>,
        ) -> Result<tonic::Response<dragonfly_api::common::v2::CachePeer>, Status> {
            unimplemented!()
        }
        async fn delete_cache_peer(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::DeleteCachePeerRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn stat_cache_task(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::StatCacheTaskRequest>,
        ) -> Result<tonic::Response<dragonfly_api::common::v2::CacheTask>, Status> {
            unimplemented!()
        }
        async fn delete_cache_task(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::DeleteCacheTaskRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn announce_persistent_peer(
            &self,
            _request: Request<
                tonic::Streaming<dragonfly_api::scheduler::v2::AnnouncePersistentPeerRequest>,
            >,
        ) -> Result<tonic::Response<Self::AnnouncePersistentPeerStream>, Status> {
            unimplemented!()
        }
        async fn stat_persistent_peer(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::StatPersistentPeerRequest>,
        ) -> Result<tonic::Response<dragonfly_api::common::v2::PersistentPeer>, Status> {
            unimplemented!()
        }
        async fn delete_persistent_peer(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::DeletePersistentPeerRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn upload_persistent_task_started(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::UploadPersistentTaskStartedRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn upload_persistent_task_finished(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::UploadPersistentTaskFinishedRequest>,
        ) -> Result<tonic::Response<dragonfly_api::common::v2::PersistentTask>, Status> {
            unimplemented!()
        }
        async fn upload_persistent_task_failed(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::UploadPersistentTaskFailedRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn stat_persistent_task(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::StatPersistentTaskRequest>,
        ) -> Result<tonic::Response<dragonfly_api::common::v2::PersistentTask>, Status> {
            unimplemented!()
        }
        async fn delete_persistent_task(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::DeletePersistentTaskRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn announce_persistent_cache_peer(
            &self,
            _request: Request<
                tonic::Streaming<dragonfly_api::scheduler::v2::AnnouncePersistentCachePeerRequest>,
            >,
        ) -> Result<tonic::Response<Self::AnnouncePersistentCachePeerStream>, Status> {
            unimplemented!()
        }
        async fn stat_persistent_cache_peer(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::StatPersistentCachePeerRequest>,
        ) -> Result<tonic::Response<dragonfly_api::common::v2::PersistentCachePeer>, Status>
        {
            unimplemented!()
        }
        async fn delete_persistent_cache_peer(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::DeletePersistentCachePeerRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn upload_persistent_cache_task_started(
            &self,
            _request: Request<
                dragonfly_api::scheduler::v2::UploadPersistentCacheTaskStartedRequest,
            >,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn upload_persistent_cache_task_finished(
            &self,
            _request: Request<
                dragonfly_api::scheduler::v2::UploadPersistentCacheTaskFinishedRequest,
            >,
        ) -> Result<tonic::Response<dragonfly_api::common::v2::PersistentCacheTask>, Status>
        {
            unimplemented!()
        }
        async fn upload_persistent_cache_task_failed(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::UploadPersistentCacheTaskFailedRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn stat_persistent_cache_task(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::StatPersistentCacheTaskRequest>,
        ) -> Result<tonic::Response<dragonfly_api::common::v2::PersistentCacheTask>, Status>
        {
            unimplemented!()
        }
        async fn delete_persistent_cache_task(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::DeletePersistentCacheTaskRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn preheat_image(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::PreheatImageRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn stat_image(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::StatImageRequest>,
        ) -> Result<tonic::Response<dragonfly_api::scheduler::v2::StatImageResponse>, Status>
        {
            unimplemented!()
        }
        async fn preheat_file(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::PreheatFileRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
        async fn stat_file(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::StatFileRequest>,
        ) -> Result<tonic::Response<dragonfly_api::scheduler::v2::StatFileResponse>, Status>
        {
            unimplemented!()
        }
        async fn stat_manifest_tag(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::StatManifestTagRequest>,
        ) -> Result<tonic::Response<dragonfly_api::scheduler::v2::StatManifestTagResponse>, Status>
        {
            unimplemented!()
        }
        async fn announce_manifest_tag(
            &self,
            _request: Request<dragonfly_api::scheduler::v2::AnnounceManifestTagRequest>,
        ) -> Result<tonic::Response<()>, Status> {
            unimplemented!()
        }
    }

    async fn run_reannounce_case(
        keep: bool,
        enable: bool,
    ) -> (Vec<AnnouncePeerRequest>, Vec<String>) {
        let scheduler = MetadataOnlyScheduler::default();
        let registrations = scheduler.registrations.clone();
        let completions = scheduler.completions.clone();
        let (health_reporter, health_service) = tonic_health::server::health_reporter();
        health_reporter
            .set_service_status("", tonic_health::ServingStatus::Serving)
            .await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let scheduler_addr = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(health_service)
                .add_service(SchedulerServer::new(scheduler))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });

        let temp_dir = tempdir().unwrap();
        let log_dir = temp_dir.path().join("log");
        std::fs::create_dir_all(&log_dir).unwrap();
        let dynconfig_path = temp_dir.path().join("dynconfig.yaml");
        std::fs::write(
            &dynconfig_path,
            format!("scheduler:\n  addrs:\n    - \"{scheduler_addr}\"\n"),
        )
        .unwrap();

        let mut config = Config::default();
        config.manager.addr = None;
        config.storage.keep = keep;
        config.storage.reannounce = Reannounce {
            enable,
            max_tasks: 10,
            task_max_age: Duration::from_secs(3600),
            max_jitter: Duration::ZERO,
            interval: Duration::from_millis(1),
            concurrency: 2,
            timeout: Duration::from_secs(5),
        };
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
        let storage = Arc::new(
            Storage::new(config.clone(), temp_dir.path(), log_dir)
                .await
                .unwrap(),
        );
        let id_generator = Arc::new(IDGenerator::new(
            "127.0.0.1".to_string(),
            "test-host".to_string(),
            false,
        ));
        let backend_factory = Arc::new(BackendFactory::new(config.clone(), None).unwrap());
        let limiter = || Arc::new(new_bandwidth_limiter(ByteSize::gb(10)));
        let task = Arc::new(
            Task::new(
                config.clone(),
                id_generator.clone(),
                storage.clone(),
                scheduler_client,
                backend_factory,
                limiter(),
                limiter(),
                limiter(),
                shutdown.clone(),
                shutdown_complete_tx.clone(),
            )
            .unwrap(),
        );

        // Two finished tasks, one unfinished task and one failed task.
        for id in ["finished-a", "finished-b"] {
            storage
                .download_task_started(id, 1024, 4096, None)
                .await
                .unwrap();
            storage.download_task_finished(id).unwrap();
        }
        storage
            .download_task_started("unfinished", 1024, 4096, None)
            .await
            .unwrap();
        storage
            .download_task_started("failed", 1024, 4096, None)
            .await
            .unwrap();
        storage.download_task_failed("failed").await.unwrap();

        let reannouncer = PersistedTaskReannouncer::new(
            config,
            "host-0".to_string(),
            id_generator,
            storage,
            task,
            shutdown,
            shutdown_complete_tx,
        );
        reannouncer.run().await;

        let regs = registrations.lock().unwrap().clone();
        let mut done = completions.lock().unwrap().clone();
        done.sort();
        (regs, done)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reannounces_only_finished_persisted_tasks_with_metadata() {
        let (registrations, completions) = run_reannounce_case(true, true).await;
        assert_eq!(completions, vec!["finished-a", "finished-b"]);
        assert_eq!(registrations.len(), 2);
        for req in registrations {
            let Some(announce_peer_request::Request::RegisterPeerRequest(register)) = req.request
            else {
                panic!("expected RegisterPeerRequest");
            };
            let download = register.download.unwrap();
            assert!(download.metadata_only);
            assert_eq!(download.actual_content_length, Some(4096));
            assert_eq!(download.actual_piece_length, Some(1024));
            assert_eq!(download.actual_piece_count, Some(4));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn skips_reannouncement_when_disabled_or_storage_not_kept() {
        let (registrations, completions) = run_reannounce_case(true, false).await;
        assert!(registrations.is_empty());
        assert!(completions.is_empty());

        let (registrations, completions) = run_reannounce_case(false, true).await;
        assert!(registrations.is_empty());
        assert!(completions.is_empty());
    }
}
