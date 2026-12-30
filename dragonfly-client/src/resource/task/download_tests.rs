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

use super::*;
use crate::dynconfig::Dynconfig;
use bytesize::ByteSize;
use dragonfly_api::common::v2::SchedulingPolicy;
use dragonfly_api::scheduler::v2::{
    announce_peer_response,
    scheduler_server::{Scheduler, SchedulerServer},
    AnnouncePeerResponse, NeedBackToSourceResponse,
};
use dragonfly_client_util::{id_generator::IDGenerator, ratelimiter::new_bandwidth_limiter};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Mutex as StdMutex;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};

#[derive(Clone, Default)]
struct BackToSourceScheduler {
    received: Arc<StdMutex<Vec<AnnouncePeerRequest>>>,
    /// When true, read the AnnouncePeer stream slowly after replying
    /// NeedBackToSourceResponse, simulating a slow scheduler that backpressures
    /// DownloadPieceBackToSourceFinishedRequest sends.
    stall_after_register: bool,
}

#[tonic::async_trait]
impl Scheduler for BackToSourceScheduler {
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
        let (out_tx, out_rx) = mpsc::channel(8);
        let register = in_stream
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("missing register request"))?;
        self.received.lock().unwrap().push(register);

        out_tx
            .send(Ok(AnnouncePeerResponse {
                response: Some(announce_peer_response::Response::NeedBackToSourceResponse(
                    NeedBackToSourceResponse { description: None },
                )),
            }))
            .await
            .map_err(|err| Status::internal(err.to_string()))?;

        let read_delay = self
            .stall_after_register
            .then(|| std::time::Duration::from_millis(50));
        let received = self.received.clone();
        tokio::spawn(async move {
            while let Ok(Some(request)) = in_stream.message().await {
                if let Some(delay) = read_delay {
                    tokio::time::sleep(delay).await;
                }
                let finished = matches!(
                    request.request,
                    Some(announce_peer_request::Request::DownloadPeerBackToSourceFailedRequest(_))
                        | Some(
                            announce_peer_request::Request::DownloadPeerBackToSourceFinishedRequest(
                                _
                            )
                        )
                        | Some(announce_peer_request::Request::DownloadPeerFailedRequest(_))
                );
                received.lock().unwrap().push(request);
                if finished {
                    break;
                }
            }
        });

        Ok(tonic::Response::new(ReceiverStream::new(out_rx)))
    }

    async fn announce_cache_peer(
        &self,
        _request: tonic::Request<
            tonic::Streaming<dragonfly_api::scheduler::v2::AnnounceCachePeerRequest>,
        >,
    ) -> std::result::Result<tonic::Response<Self::AnnounceCachePeerStream>, tonic::Status> {
        unimplemented!()
    }

    async fn stat_peer(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::StatPeerRequest>,
    ) -> std::result::Result<tonic::Response<dragonfly_api::common::v2::Peer>, tonic::Status> {
        unimplemented!()
    }

    async fn delete_peer(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::DeletePeerRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn stat_task(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::StatTaskRequest>,
    ) -> std::result::Result<tonic::Response<dragonfly_api::common::v2::Task>, tonic::Status> {
        unimplemented!()
    }

    async fn delete_task(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::DeleteTaskRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn list_peers(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::ListPeersRequest>,
    ) -> std::result::Result<
        tonic::Response<dragonfly_api::scheduler::v2::ListPeersResponse>,
        tonic::Status,
    > {
        unimplemented!()
    }

    async fn announce_host(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::AnnounceHostRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn list_hosts(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::ListHostsRequest>,
    ) -> std::result::Result<
        tonic::Response<dragonfly_api::scheduler::v2::ListHostsResponse>,
        tonic::Status,
    > {
        unimplemented!()
    }

    async fn delete_host(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::DeleteHostRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn stat_cache_peer(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::StatCachePeerRequest>,
    ) -> std::result::Result<tonic::Response<dragonfly_api::common::v2::CachePeer>, tonic::Status>
    {
        unimplemented!()
    }

    async fn delete_cache_peer(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::DeleteCachePeerRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn stat_cache_task(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::StatCacheTaskRequest>,
    ) -> std::result::Result<tonic::Response<dragonfly_api::common::v2::CacheTask>, tonic::Status>
    {
        unimplemented!()
    }

    async fn delete_cache_task(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::DeleteCacheTaskRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn announce_persistent_peer(
        &self,
        _request: tonic::Request<
            tonic::Streaming<dragonfly_api::scheduler::v2::AnnouncePersistentPeerRequest>,
        >,
    ) -> std::result::Result<tonic::Response<Self::AnnouncePersistentPeerStream>, tonic::Status>
    {
        unimplemented!()
    }

    async fn stat_persistent_peer(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::StatPersistentPeerRequest>,
    ) -> std::result::Result<
        tonic::Response<dragonfly_api::common::v2::PersistentPeer>,
        tonic::Status,
    > {
        unimplemented!()
    }

    async fn delete_persistent_peer(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::DeletePersistentPeerRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn upload_persistent_task_started(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::UploadPersistentTaskStartedRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn upload_persistent_task_finished(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::UploadPersistentTaskFinishedRequest>,
    ) -> std::result::Result<
        tonic::Response<dragonfly_api::common::v2::PersistentTask>,
        tonic::Status,
    > {
        unimplemented!()
    }

    async fn upload_persistent_task_failed(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::UploadPersistentTaskFailedRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn stat_persistent_task(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::StatPersistentTaskRequest>,
    ) -> std::result::Result<
        tonic::Response<dragonfly_api::common::v2::PersistentTask>,
        tonic::Status,
    > {
        unimplemented!()
    }

    async fn delete_persistent_task(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::DeletePersistentTaskRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn announce_persistent_cache_peer(
        &self,
        _request: tonic::Request<
            tonic::Streaming<dragonfly_api::scheduler::v2::AnnouncePersistentCachePeerRequest>,
        >,
    ) -> std::result::Result<tonic::Response<Self::AnnouncePersistentCachePeerStream>, tonic::Status>
    {
        unimplemented!()
    }

    async fn stat_persistent_cache_peer(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::StatPersistentCachePeerRequest>,
    ) -> std::result::Result<
        tonic::Response<dragonfly_api::common::v2::PersistentCachePeer>,
        tonic::Status,
    > {
        unimplemented!()
    }

    async fn delete_persistent_cache_peer(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::DeletePersistentCachePeerRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn upload_persistent_cache_task_started(
        &self,
        _request: tonic::Request<
            dragonfly_api::scheduler::v2::UploadPersistentCacheTaskStartedRequest,
        >,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn upload_persistent_cache_task_finished(
        &self,
        _request: tonic::Request<
            dragonfly_api::scheduler::v2::UploadPersistentCacheTaskFinishedRequest,
        >,
    ) -> std::result::Result<
        tonic::Response<dragonfly_api::common::v2::PersistentCacheTask>,
        tonic::Status,
    > {
        unimplemented!()
    }

    async fn upload_persistent_cache_task_failed(
        &self,
        _request: tonic::Request<
            dragonfly_api::scheduler::v2::UploadPersistentCacheTaskFailedRequest,
        >,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn stat_persistent_cache_task(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::StatPersistentCacheTaskRequest>,
    ) -> std::result::Result<
        tonic::Response<dragonfly_api::common::v2::PersistentCacheTask>,
        tonic::Status,
    > {
        unimplemented!()
    }

    async fn delete_persistent_cache_task(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::DeletePersistentCacheTaskRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn preheat_image(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::PreheatImageRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn stat_image(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::StatImageRequest>,
    ) -> std::result::Result<
        tonic::Response<dragonfly_api::scheduler::v2::StatImageResponse>,
        tonic::Status,
    > {
        unimplemented!()
    }

    async fn preheat_file(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::PreheatFileRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }

    async fn stat_file(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::StatFileRequest>,
    ) -> std::result::Result<
        tonic::Response<dragonfly_api::scheduler::v2::StatFileResponse>,
        tonic::Status,
    > {
        unimplemented!()
    }

    async fn stat_manifest_tag(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::StatManifestTagRequest>,
    ) -> std::result::Result<
        tonic::Response<dragonfly_api::scheduler::v2::StatManifestTagResponse>,
        tonic::Status,
    > {
        unimplemented!()
    }

    async fn announce_manifest_tag(
        &self,
        _request: tonic::Request<dragonfly_api::scheduler::v2::AnnounceManifestTagRequest>,
    ) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        unimplemented!()
    }
}

enum OriginMode {
    UnauthorizedAfter { allow: usize, reject: AtomicBool },
    ServiceUnavailableOnce { fail_on: usize },
}

struct OriginState {
    content: Vec<u8>,
    piece_length: u64,
    mode: OriginMode,
    piece_requests: StdMutex<Vec<u32>>,
    unauthorized_count: AtomicUsize,
}

async fn start_origin(state: Arc<OriginState>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let state = state.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    let header_end = loop {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                        let Ok(n) = stream.read(&mut tmp).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                    };
                    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    buf.drain(..header_end);

                    let range = head.lines().find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        if !name.eq_ignore_ascii_case("range") {
                            return None;
                        }
                        let (start, end) = value.trim().strip_prefix("bytes=")?.split_once('-')?;
                        Some((start.parse::<u64>().ok()?, end.parse::<u64>().ok()?))
                    });

                    let total = state.content.len();
                    let response = match range {
                        Some((0, 0)) => {
                            let mut resp = format!(
                                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-0/{total}\r\nContent-Length: 1\r\nAccept-Ranges: bytes\r\n\r\n"
                            )
                            .into_bytes();
                            resp.push(state.content[0]);
                            resp
                        }
                        Some((start, end)) => {
                            let number = (start / state.piece_length) as u32;
                            let call = {
                                let mut requests = state.piece_requests.lock().unwrap();
                                requests.push(number);
                                requests.len()
                            };
                            let rejection = match &state.mode {
                                OriginMode::UnauthorizedAfter { allow, reject } => {
                                    if reject.load(AtomicOrdering::SeqCst) && call > *allow {
                                        state
                                            .unauthorized_count
                                            .fetch_add(1, AtomicOrdering::SeqCst);
                                        Some("401 Unauthorized")
                                    } else {
                                        None
                                    }
                                }
                                OriginMode::ServiceUnavailableOnce { fail_on } => {
                                    (call == *fail_on).then_some("503 Service Unavailable")
                                }
                            };

                            if let Some(status) = rejection {
                                format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n")
                                    .into_bytes()
                            } else {
                                let body = &state.content[start as usize..=end as usize];
                                let mut resp = format!(
                                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{total}\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\n\r\n",
                                    body.len()
                                )
                                .into_bytes();
                                resp.extend_from_slice(body);
                                resp
                            }
                        }
                        None => b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n".to_vec(),
                    };

                    if stream.write_all(&response).await.is_err() {
                        return;
                    }
                }
            });
        }
    });

    format!("http://{addr}/blob")
}

async fn start_scheduler() -> (String, Arc<StdMutex<Vec<AnnouncePeerRequest>>>) {
    start_scheduler_with_stall(false).await
}

async fn start_scheduler_with_stall(
    stall_after_register: bool,
) -> (String, Arc<StdMutex<Vec<AnnouncePeerRequest>>>) {
    let scheduler = BackToSourceScheduler {
        stall_after_register,
        ..Default::default()
    };
    let received = scheduler.received.clone();
    let (health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(health_service)
            .add_service(SchedulerServer::new(scheduler))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    (format!("127.0.0.1:{}", addr.port()), received)
}

async fn setup_task(
    scheduler_addr: &str,
    max_retries: u32,
) -> (Arc<Task>, Arc<Storage>, tempfile::TempDir) {
    setup_task_with_concurrency(scheduler_addr, max_retries, 1).await
}

async fn setup_task_with_concurrency(
    scheduler_addr: &str,
    max_retries: u32,
    back_to_source_concurrent_piece_count: u32,
) -> (Arc<Task>, Arc<Storage>, tempfile::TempDir) {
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
    config.backend.max_retries = max_retries;
    config.download.back_to_source_concurrent_piece_count = back_to_source_concurrent_piece_count;
    config.download.piece_timeout = Duration::from_secs(10);
    config.scheduler.schedule_timeout = Duration::from_secs(10);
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
    let backend_factory = Arc::new(BackendFactory::new(config.clone(), None).unwrap());
    let id_generator = Arc::new(IDGenerator::new(
        "127.0.0.1".to_string(),
        "test-host".to_string(),
        false,
    ));
    let limiter = || Arc::new(new_bandwidth_limiter(ByteSize::gb(10)));

    let task = Arc::new(
        Task::new(
            config,
            id_generator,
            storage.clone(),
            scheduler_client,
            backend_factory,
            limiter(),
            limiter(),
            limiter(),
            shutdown,
            shutdown_complete_tx,
        )
        .unwrap(),
    );

    (task, storage, temp_dir)
}

fn make_download(url: &str, piece_length: u64, token: &str) -> Download {
    Download {
        url: url.to_string(),
        r#type: dragonfly_api::common::v2::TaskType::Standard as i32,
        piece_length: Some(piece_length),
        scheduling_policy: SchedulingPolicy::Always as i32,
        need_piece_content: true,
        request_header: HashMap::from([("authorization".to_string(), format!("Bearer {token}"))]),
        ..Default::default()
    }
}

fn spawn_progress_collector(
    mut rx: mpsc::Receiver<Result<DownloadTaskResponse, Status>>,
) -> tokio::task::JoinHandle<Vec<u32>> {
    tokio::spawn(async move {
        let mut pieces = Vec::new();
        while let Some(Ok(response)) = rx.recv().await {
            if let Some(download_task_response::Response::DownloadPieceFinishedResponse(finished)) =
                response.response
            {
                let piece = finished.piece.unwrap();
                assert_eq!(
                    piece.content.as_ref().map(Vec::len),
                    Some(piece.length as usize)
                );
                pieces.push(piece.number);
            }
        }
        pieces
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn download_fails_fast_on_unauthorized_back_to_source_and_resumes_after_reauth() {
    let piece_length = 1024u64;
    let piece_count = 8u32;
    let content: Vec<u8> = (0..piece_length * piece_count as u64)
        .map(|i| (i % 251) as u8)
        .collect();
    let origin = Arc::new(OriginState {
        content,
        piece_length,
        mode: OriginMode::UnauthorizedAfter {
            allow: 3,
            reject: AtomicBool::new(true),
        },
        piece_requests: StdMutex::new(Vec::new()),
        unauthorized_count: AtomicUsize::new(0),
    });
    let url = start_origin(origin.clone()).await;
    let (scheduler_addr, scheduler_received) = start_scheduler().await;
    let (task_manager, storage, _temp_dir) = setup_task(&scheduler_addr, 0).await;

    // First attempt: token expires after 3 pieces.
    let task_id = "task-unauthorized";
    let download = make_download(&url, piece_length, "expired");
    let task = task_manager
        .download_started(task_id, download.clone())
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(64);
    let collector = spawn_progress_collector(rx);
    let err = task_manager
        .download(&task, "host-0", "peer-0", download, tx)
        .await
        .expect_err("expired token must fail the download");
    task_manager.download_failed(task_id).await.unwrap();
    let mut reported = collector.await.unwrap();
    reported.sort_unstable();

    match &err {
        Error::BackendError(err) => {
            assert_eq!(err.status_code, Some(reqwest::StatusCode::UNAUTHORIZED))
        }
        other => panic!("expected BackendError(401), got {other:?}"),
    }
    // Fail fast: no fallback round hitting the origin again with the same expired token.
    assert_eq!(origin.unauthorized_count.load(AtomicOrdering::SeqCst), 1);
    // Each completed piece is reported exactly once.
    assert_eq!(reported, vec![0, 1, 2]);
    // Completed pieces remain persisted in local storage.
    for number in 0..3 {
        let piece_id = task_manager.piece.id(task_id, number);
        assert!(storage.get_piece(&piece_id).unwrap().unwrap().is_finished());
    }
    assert!(scheduler_received
        .lock()
        .unwrap()
        .iter()
        .any(|req| matches!(
            req.request,
            Some(announce_peer_request::Request::DownloadPeerBackToSourceFailedRequest(_))
        )));

    // Second attempt with a fresh token resumes from piece 3.
    if let OriginMode::UnauthorizedAfter { reject, .. } = &origin.mode {
        reject.store(false, AtomicOrdering::SeqCst);
    }
    origin.piece_requests.lock().unwrap().clear();

    let download = make_download(&url, piece_length, "fresh");
    let task = task_manager
        .download_started(task_id, download.clone())
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(64);
    let collector = spawn_progress_collector(rx);
    task_manager
        .download(&task, "host-0", "peer-1", download, tx)
        .await
        .unwrap();
    let mut reported = collector.await.unwrap();
    reported.sort_unstable();

    assert_eq!(reported, (0..piece_count).collect::<Vec<_>>());
    let mut fetched = origin.piece_requests.lock().unwrap().clone();
    fetched.sort_unstable();
    assert_eq!(fetched, vec![3, 4, 5, 6, 7]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn download_preserves_finished_pieces_on_retryable_backend_error() {
    let piece_length = 1024u64;
    let piece_count = 6u32;
    let content: Vec<u8> = (0..piece_length * piece_count as u64)
        .map(|i| (i % 241) as u8)
        .collect();
    let origin = Arc::new(OriginState {
        content,
        piece_length,
        mode: OriginMode::ServiceUnavailableOnce { fail_on: 4 },
        piece_requests: StdMutex::new(Vec::new()),
        unauthorized_count: AtomicUsize::new(0),
    });
    let url = start_origin(origin.clone()).await;
    let (scheduler_addr, _scheduler_received) = start_scheduler().await;
    let (task_manager, _storage, _temp_dir) = setup_task(&scheduler_addr, 0).await;

    let task_id = "task-retryable";
    let download = make_download(&url, piece_length, "valid");
    let task = task_manager
        .download_started(task_id, download.clone())
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(64);
    let collector = spawn_progress_collector(rx);
    task_manager
        .download(&task, "host-0", "peer-0", download, tx)
        .await
        .unwrap();
    let mut reported = collector.await.unwrap();
    reported.sort_unstable();

    // No duplicate DownloadPieceFinishedResponse for pieces completed before the 503.
    assert_eq!(reported, (0..piece_count).collect::<Vec<_>>());
    let fetched = origin.piece_requests.lock().unwrap().clone();
    // Pieces 0..2 fetched once, piece 3 failed once then retried, pieces 4..5 fetched once.
    assert_eq!(fetched.iter().filter(|&&n| n < 3).count(), 3);
    assert_eq!(fetched.iter().filter(|&&n| n == 3).count(), 2);
    assert_eq!(fetched.len(), (piece_count as usize) + 1);
}

#[tokio::test]
async fn download_preserves_concurrently_finished_pieces_on_retryable_backend_error() {
    let piece_length = 1024u64;
    let piece_count = 12u32;
    let content: Vec<u8> = (0..piece_length * piece_count as u64)
        .map(|i| (i % 241) as u8)
        .collect();
    let origin = Arc::new(OriginState {
        content,
        piece_length,
        // Fail the last of 12 concurrent piece requests. The first 11 pieces
        // finish downloading and report progress, then backpressure on the
        // stalled scheduler stream (channel capacity 4) before returning their
        // metadata, so an abort that discards them loses finished pieces.
        mode: OriginMode::ServiceUnavailableOnce { fail_on: 12 },
        piece_requests: StdMutex::new(Vec::new()),
        unauthorized_count: AtomicUsize::new(0),
    });
    let url = start_origin(origin.clone()).await;
    let (scheduler_addr, _scheduler_received) = start_scheduler_with_stall(true).await;
    let (task_manager, _storage, _temp_dir) =
        setup_task_with_concurrency(&scheduler_addr, 0, 12).await;

    let task_id = "task-retryable-concurrent";
    let download = make_download(&url, piece_length, "valid");
    let task = task_manager
        .download_started(task_id, download.clone())
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(64);
    let collector = spawn_progress_collector(rx);
    task_manager
        .download(&task, "host-0", "peer-0", download, tx)
        .await
        .unwrap();
    let mut reported = collector.await.unwrap();
    let reported_count = reported.len();
    reported.sort_unstable();

    // Every piece is reported exactly once: pieces that already finished
    // alongside the failing piece must not be dropped and re-reported by the
    // fallback download.
    assert_eq!(
        reported,
        (0..piece_count).collect::<Vec<_>>(),
        "expected {piece_count} unique progress events, got {reported_count}: {reported:?}"
    );
}
