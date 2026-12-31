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

use crate::grpc::scheduler::SchedulerClient;
use dragonfly_api::scheduler::v2::DeleteTaskRequest;
use dragonfly_client_config::dfdaemon::Config;
use dragonfly_client_core::Result;
use dragonfly_client_storage::{metadata, Storage};
use dragonfly_client_util::shutdown;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{debug, error, info, instrument, warn};

/// Garbage collector for dfdaemon.
pub struct GC {
    /// Configuration of the dfdaemon.
    config: Arc<Config>,

    /// ID of the host.
    host_id: String,

    /// Local storage instance.
    storage: Arc<Storage>,

    /// gRPC client for the scheduler.
    scheduler_client: Arc<SchedulerClient>,

    /// Used to shut down the garbage collector.
    shutdown: shutdown::Shutdown,

    /// Used to notify that the garbage collector shutdown is complete.
    _shutdown_complete: mpsc::UnboundedSender<()>,
}

impl GC {
    /// Creates a new garbage collector.
    pub fn new(
        config: Arc<Config>,
        host_id: String,
        storage: Arc<Storage>,
        scheduler_client: Arc<SchedulerClient>,
        shutdown: shutdown::Shutdown,
        shutdown_complete_tx: mpsc::UnboundedSender<()>,
    ) -> Self {
        Self {
            config,
            host_id,
            storage,
            scheduler_client,
            shutdown,
            _shutdown_complete: shutdown_complete_tx,
        }
    }

    /// Runs the garbage collector.
    pub async fn run(&self) {
        // Clone the shutdown channel.
        let mut shutdown = self.shutdown.clone();

        // Start the collect loop.
        let mut interval = tokio::time::interval(self.config.gc.interval);
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    // Snapshot the tasks once and share it between the passes.
                    if let Ok(tasks) = self.storage.get_tasks().inspect_err(|err| {
                        info!("failed to get tasks: {}", err);
                    }) {
                        // Drop the page cache of the cold tasks.
                        if let Err(err) = self.drop_task_page_cache(&tasks).await {
                            info!("failed to drop task page cache: {}", err);
                        }

                        // Evict the task by ttl.
                        if let Err(err) = self.evict_task_by_ttl(&tasks).await {
                            info!("failed to evict task by ttl: {}", err);
                        }
                    }

                    // Evict the task by disk usage.
                    if let Err(err) = self.evict_task_by_disk_usage().await {
                        info!("failed to evict task by disk usage: {}", err);
                    }

                    // Evict the task by image.
                    if let Err(err) = self.evict_task_by_image().await {
                        info!("failed to evict task by image: {}", err);
                    }

                    // Snapshot the persistent cache tasks once and share it between the passes.
                    if let Ok(persistent_cache_tasks) = self.storage.get_persistent_cache_tasks().inspect_err(|err| {
                        info!("failed to get persistent cache tasks: {}", err);
                    }) {
                        // Drop the page cache of the cold persistent cache tasks.
                        if let Err(err) = self.drop_persistent_cache_task_page_cache(&persistent_cache_tasks).await {
                            info!("failed to drop persistent cache task page cache: {}", err);
                        }

                        // Evict the persistent cache task by ttl.
                        if let Err(err) = self.evict_persistent_cache_task_by_ttl(&persistent_cache_tasks).await {
                            info!("failed to evict persistent cache task by ttl: {}", err);
                        }
                    }

                    // Evict the cache by disk usage.
                    if let Err(err) = self.evict_persistent_cache_task_by_disk_usage().await {
                        info!("failed to evict persistent cache task by disk usage: {}", err);
                    }

                    // Snapshot the persistent tasks once and share it between the passes.
                    if let Ok(persistent_tasks) = self.storage.get_persistent_tasks().inspect_err(|err| {
                        info!("failed to get persistent tasks: {}", err);
                    }) {
                        // Drop the page cache of the cold persistent tasks.
                        if let Err(err) = self.drop_persistent_task_page_cache(&persistent_tasks).await {
                            info!("failed to drop persistent task page cache: {}", err);
                        }

                        // Evict the persistent task by ttl.
                        if let Err(err) = self.evict_persistent_task_by_ttl(&persistent_tasks).await {
                            info!("failed to evict persistent task by ttl: {}", err);
                        }
                    }

                    // Evict the by disk usage.
                    if let Err(err) = self.evict_persistent_task_by_disk_usage().await {
                        info!("failed to evict persistent task by disk usage: {}", err);
                    }
                }
                _ = shutdown.recv() => {
                    // Shutdown the garbage collector.
                    info!("garbage collector shutting down");
                    return
                }
            }
        }
    }

    /// Evicts tasks that have exceeded their TTL.
    #[instrument(skip_all)]
    async fn evict_task_by_ttl(&self, tasks: &[metadata::Task]) -> Result<()> {
        info!("start to evict by task ttl");
        for task in tasks {
            // If the task is expired and not being downloaded or uploaded, evict the task.
            if task.is_active() {
                info!("task {} is active, skip evicting by ttl", task.id);
                continue;
            }

            if task.is_expired(self.config.gc.policy.task_ttl) {
                self.storage.delete_task(&task.id).await;
                info!("evict task {}", task.id);

                self.delete_task_from_scheduler(task.clone()).await;
                info!("delete task {} from scheduler", task.id);
            }
        }

        info!("evict by task ttl done");
        Ok(())
    }

    /// Drops the page cache of the cold tasks, so the
    /// write-once content does not occupy the page cache of the node.
    #[instrument(skip_all)]
    async fn drop_task_page_cache(&self, tasks: &[metadata::Task]) -> Result<()> {
        info!("start to drop task page cache");
        for task in tasks {
            // The drop is idempotent, so the task heated by new uploads is
            // dropped again after it cools down.
            if task.need_drop_page_cache(self.config.gc.policy.page_cache_idle_timeout) {
                self.storage
                    .fadvise_dontneed_task(&task.id)
                    .await
                    .unwrap_or_else(|err| {
                        debug!("failed to drop page cache of task {}: {}", task.id, err);
                    });
            }
        }

        info!("drop task page cache done");
        Ok(())
    }

    /// Evicts tasks when disk usage exceeds the threshold.
    #[instrument(skip_all)]
    async fn evict_task_by_disk_usage(&self) -> Result<()> {
        let available_space = self.storage.available_space()?;
        let total_space = self.storage.total_space()?;

        // Calculate the usage percent.
        let usage_percent = (100 - available_space * 100 / total_space) as u8;
        if usage_percent >= self.config.gc.policy.disk_high_threshold_percent {
            info!(
                "start to evict task by disk usage, disk usage {}% is higher than high threshold {}%",
                usage_percent, self.config.gc.policy.disk_high_threshold_percent
            );

            // Calculate the need evict space.
            let need_evict_space = total_space as f64
                * ((usage_percent - self.config.gc.policy.disk_low_threshold_percent) as f64
                    / 100.0);

            // Only when disk usage reaches the critical threshold may GC fall back
            // to evicting tasks still within `min_task_age`, and then only enough
            // to bring usage back below the high threshold. On a shared disk (e.g.
            // colocated with containerd), another consumer can push usage past the
            // high threshold with a gap far larger than dfdaemon's own cache; without
            // this gate the fallback would run on every GC interval and wipe freshly
            // downloaded tasks immediately.
            let critical_percent = self.config.gc.policy.disk_critical_threshold_percent;
            let fallback_need_space = (critical_percent > 0 && usage_percent >= critical_percent)
                .then(|| {
                    (total_space as f64
                        * ((usage_percent - self.config.gc.policy.disk_high_threshold_percent)
                            as f64
                            / 100.0)) as u64
                });

            // Evict the task by the need evict space.
            if let Err(err) = self
                .evict_task_space(need_evict_space as u64, fallback_need_space)
                .await
            {
                info!("failed to evict task by disk usage: {}", err);
            }

            info!("evict task by disk usage done");
        }

        Ok(())
    }

    /// Evicts tasks to free up the given amount of space.
    ///
    /// The first pass respects `gc.policy.minTaskAge`. The fallback pass (which
    /// ignores `minTaskAge`) only runs when `fallback_need_space` is `Some`,
    /// i.e. disk usage reached `gc.policy.diskCriticalThresholdPercent`.
    #[instrument(skip_all)]
    async fn evict_task_space(
        &self,
        need_evict_space: u64,
        fallback_need_space: Option<u64>,
    ) -> Result<()> {
        let mut tasks = self.storage.get_tasks()?;
        tasks.sort_by_key(|task| task.last_active_at());

        let min_task_age = self.config.gc.policy.min_task_age;
        let now = chrono::Utc::now().naive_utc();
        let mut evicted_task_ids = HashSet::new();
        let mut evicted_space = self
            .evict_task_space_pass(
                &tasks,
                need_evict_space,
                min_task_age,
                now,
                &mut evicted_task_ids,
            )
            .await?;

        // Only under critical disk pressure (e.g. a small disk filled up by a
        // burst of recent tasks), fall back to evicting the least recently
        // active recent tasks so the disk does not fill up. Tasks already
        // evicted by the first pass and tasks with in-flight downloads or
        // uploads are still skipped.
        if let Some(fallback_need_space) = fallback_need_space {
            if evicted_space < fallback_need_space && !min_task_age.is_zero() {
                warn!(
                    "disk usage reached critical threshold {}%, evicted {} bytes < needed {} bytes with min task age {:?}, falling back to recent tasks",
                    self.config.gc.policy.disk_critical_threshold_percent,
                    evicted_space,
                    fallback_need_space,
                    min_task_age
                );
                evicted_space += self
                    .evict_task_space_pass(
                        &tasks,
                        fallback_need_space - evicted_space,
                        Duration::ZERO,
                        now,
                        &mut evicted_task_ids,
                    )
                    .await?;
            }
        }

        info!("evict total size {}", evicted_space);
        Ok(())
    }

    /// Runs a single LRU eviction pass over `tasks` (sorted by last activity
    /// ascending), skipping active tasks, tasks already in `evicted_task_ids`,
    /// and tasks active within `min_task_age`. Newly evicted task IDs are
    /// recorded in `evicted_task_ids` and the evicted bytes are returned.
    async fn evict_task_space_pass(
        &self,
        tasks: &[metadata::Task],
        need_evict_space: u64,
        min_task_age: Duration,
        now: chrono::NaiveDateTime,
        evicted_task_ids: &mut HashSet<String>,
    ) -> Result<u64> {
        let mut evicted_space = 0;
        for task in tasks {
            // Evict enough space.
            if evicted_space >= need_evict_space {
                break;
            }

            // Skip tasks already evicted by an earlier pass over this snapshot.
            if evicted_task_ids.contains(&task.id) {
                continue;
            }

            // If the task has downloaded finished, task has the content length, evicted space is the
            // content length. If the task has started and did not download the data, and content
            // length is 0, evicted space is 0.
            let task_space = match task.content_length() {
                Some(content_length) => content_length,
                None => {
                    // If the task has no content length, skip it.
                    if !task.is_failed() {
                        error!("task {} has no content length", task.id);
                        continue;
                    }

                    // If the task has started and did not download the data, and content length is 0.
                    info!("task {} is failed, has no content length", task.id);
                    0
                }
            };

            // If the task does not need to be evicted (e.g. it is being downloaded
            // or uploaded), skip it.
            if !task.need_evict() {
                info!("task {} does not need to be evicted, skip it", task.id);
                continue;
            }

            // Skip tasks with recent download or upload activity, so just-finished
            // or actively served tasks are not deleted while still in use.
            if !min_task_age.is_zero() && task.last_active_at() + min_task_age > now {
                info!(
                    "task {} was active within min task age {:?}, skip it",
                    task.id, min_task_age
                );
                continue;
            }

            // Evict the task.
            self.storage.delete_task(&task.id).await;
            evicted_task_ids.insert(task.id.clone());

            // Update the evicted space.
            evicted_space += task_space;
            info!("evict task {} size {}", task.id, task_space);

            self.delete_task_from_scheduler(task.clone()).await;
            info!("delete task {} from scheduler", task.id);
        }

        Ok(evicted_space)
    }

    /// Evicts tasks by image whose tasks do not exist and have exceeded the download
    /// timeout.
    #[instrument(skip_all)]
    async fn evict_task_by_image(&self) -> Result<()> {
        info!("start to evict task by image");
        let tasks = self.storage.get_all_tasks_by_image()?;
        for task in tasks {
            if task.is_expired(metadata::DEFAULT_DOWNLOAD_TASK_TIMEOUT)
                && !self.storage.is_task_exists(&task.task_id)?
            {
                self.storage
                    .delete_task_by_image(&task.image_id, &task.platform, &task.task_id)
                    .await?;
                info!(
                    "evict task by image {} {} {}",
                    task.image_id, task.platform, task.task_id
                );
            }
        }

        info!("evict task by image done");
        Ok(())
    }

    /// Deletes the task from the scheduler.
    #[instrument(skip_all)]
    async fn delete_task_from_scheduler(&self, task: metadata::Task) {
        self.scheduler_client
            .delete_task(DeleteTaskRequest {
                host_id: self.host_id.clone(),
                task_id: task.id.clone(),
            })
            .await
            .unwrap_or_else(|err| {
                error!("failed to delete peer {}: {}", task.id, err);
            });
    }

    /// Evicts persistent tasks that have exceeded their TTL.
    #[instrument(skip_all)]
    async fn evict_persistent_task_by_ttl(&self, tasks: &[metadata::PersistentTask]) -> Result<()> {
        info!("start to evict by persistent task ttl");
        for task in tasks {
            // If the persistent task is expired and not uploading, evict the persistent task.
            if task.is_expired() {
                self.storage.delete_persistent_task(&task.id).await;
                info!("evict persistent task {}", task.id);
            }
        }

        info!("evict by persistent task ttl done");
        Ok(())
    }

    /// Drops the page cache of the cold persistent tasks,
    /// so the write-once content does not occupy the page cache of the node.
    #[instrument(skip_all)]
    async fn drop_persistent_task_page_cache(
        &self,
        tasks: &[metadata::PersistentTask],
    ) -> Result<()> {
        info!("start to drop persistent task page cache");
        for task in tasks {
            // Unlike the evictions, the persistent task is not skipped, since
            // dropping the page cache does not delete the content.
            if task.need_drop_page_cache(self.config.gc.policy.page_cache_idle_timeout) {
                self.storage
                    .fadvise_dontneed_persistent_task(&task.id)
                    .await
                    .unwrap_or_else(|err| {
                        debug!(
                            "failed to drop page cache of persistent task {}: {}",
                            task.id, err
                        );
                    });
            }
        }

        info!("drop persistent task page cache done");
        Ok(())
    }

    /// Evicts persistent tasks when disk usage exceeds the threshold.
    #[instrument(skip_all)]
    async fn evict_persistent_task_by_disk_usage(&self) -> Result<()> {
        let available_space = self.storage.available_space()?;
        let total_space = self.storage.total_space()?;

        // Calculate the usage percent.
        let usage_percent = (100 - available_space * 100 / total_space) as u8;
        if usage_percent >= self.config.gc.policy.disk_high_threshold_percent {
            info!(
                "start to evict persistent task by disk usage, disk usage {}% is higher than high threshold {}%",
                usage_percent, self.config.gc.policy.disk_high_threshold_percent
            );

            // Calculate the need evict space.
            let need_evict_space = total_space as f64
                * ((usage_percent - self.config.gc.policy.disk_low_threshold_percent) as f64
                    / 100.0);

            // Evict the persistent task by the need evict space.
            if let Err(err) = self
                .evict_persistent_task_space(need_evict_space as u64)
                .await
            {
                info!("failed to evict task by disk usage: {}", err);
            }

            info!("evict persistent task by disk usage done");
        }

        Ok(())
    }

    /// Evicts persistent cache tasks that have exceeded their TTL.
    #[instrument(skip_all)]
    async fn evict_persistent_cache_task_by_ttl(
        &self,
        tasks: &[metadata::PersistentCacheTask],
    ) -> Result<()> {
        info!("start to evict by persistent cache task ttl");
        for task in tasks {
            // If the persistent cache task is expired and not uploading, evict the persistent cache task.
            if task.is_expired() {
                self.storage.delete_persistent_cache_task(&task.id).await;
                info!("evict persistent cache task {}", task.id);
            }
        }

        info!("evict by persistent cache task ttl done");
        Ok(())
    }

    /// Drops the page cache of the cold persistent cache tasks, so the write-once content does not occupy the page cache of the
    /// node.
    #[instrument(skip_all)]
    async fn drop_persistent_cache_task_page_cache(
        &self,
        tasks: &[metadata::PersistentCacheTask],
    ) -> Result<()> {
        info!("start to drop persistent cache task page cache");
        for task in tasks {
            // Unlike the evictions, the persistent task is not skipped, since
            // dropping the page cache does not delete the content.
            if task.need_drop_page_cache(self.config.gc.policy.page_cache_idle_timeout) {
                self.storage
                    .fadvise_dontneed_persistent_cache_task(&task.id)
                    .await
                    .unwrap_or_else(|err| {
                        debug!(
                            "failed to drop page cache of persistent cache task {}: {}",
                            task.id, err
                        );
                    });
            }
        }

        info!("drop persistent cache task page cache done");
        Ok(())
    }

    /// Evicts persistent cache tasks when disk usage exceeds the threshold.
    #[instrument(skip_all)]
    async fn evict_persistent_cache_task_by_disk_usage(&self) -> Result<()> {
        let available_space = self.storage.available_space()?;
        let total_space = self.storage.total_space()?;

        // Calculate the usage percent.
        let usage_percent = (100 - available_space * 100 / total_space) as u8;
        if usage_percent >= self.config.gc.policy.disk_high_threshold_percent {
            info!(
                "start to evict persistent cache task by disk usage, disk usage {}% is higher than high threshold {}%",
                usage_percent, self.config.gc.policy.disk_high_threshold_percent
            );

            // Calculate the need evict space.
            let need_evict_space = total_space as f64
                * ((usage_percent - self.config.gc.policy.disk_low_threshold_percent) as f64
                    / 100.0);

            // Evict the persistent cache task by the need evict space.
            if let Err(err) = self
                .evict_persistent_cache_task_space(need_evict_space as u64)
                .await
            {
                info!("failed to evict task by disk usage: {}", err);
            }

            info!("evict persistent cache task by disk usage done");
        }

        Ok(())
    }

    /// Evicts persistent tasks to free up the given amount of space.
    #[instrument(skip_all)]
    async fn evict_persistent_task_space(&self, need_evict_space: u64) -> Result<()> {
        let mut tasks = self.storage.get_persistent_tasks()?;
        tasks.sort_by(|a, b| a.updated_at.cmp(&b.updated_at));

        let mut evicted_space = 0;
        for task in tasks {
            // Evict enough space.
            if evicted_space >= need_evict_space {
                break;
            }

            // If the persistent task does not need to be evicted, skip it.
            if !task.need_evict() {
                info!(
                    "persistent task {} does not need to be evicted, skip it",
                    task.id
                );
                continue;
            }

            // Evict the task.
            self.storage.delete_persistent_task(&task.id).await;

            // Update the evicted space.
            let task_space = task.content_length();
            evicted_space += task_space;
            info!("evict persistent task {} size {}", task.id, task_space);
        }

        info!("evict total size {}", evicted_space);
        Ok(())
    }

    /// Evicts persistent cache tasks to free up the given amount of space.
    #[instrument(skip_all)]
    async fn evict_persistent_cache_task_space(&self, need_evict_space: u64) -> Result<()> {
        let mut tasks = self.storage.get_persistent_cache_tasks()?;
        tasks.sort_by(|a, b| a.updated_at.cmp(&b.updated_at));

        let mut evicted_space = 0;
        for task in tasks {
            // Evict enough space.
            if evicted_space >= need_evict_space {
                break;
            }

            // If the persistent cache task does not need to be evicted, skip it.
            if !task.need_evict() {
                info!(
                    "persistent cache task {} does not need to be evicted, skip it",
                    task.id
                );
                continue;
            }

            // Evict the task.
            self.storage.delete_persistent_cache_task(&task.id).await;

            // Update the evicted space.
            let task_space = task.content_length();
            evicted_space += task_space;
            info!(
                "evict persistent cache task {} size {}",
                task.id, task_space
            );
        }

        info!("evict total size {}", evicted_space);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dynconfig::Dynconfig;
    use tempfile::tempdir;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;

    async fn start_health_only_scheduler() -> String {
        let (health_reporter, health_service) = tonic_health::server::health_reporter();
        health_reporter
            .set_service_status("", tonic_health::ServingStatus::Serving)
            .await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(health_service)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });

        format!("127.0.0.1:{}", addr.port())
    }

    async fn setup_gc(
        min_task_age: Duration,
        task_ttl: Duration,
    ) -> (GC, Arc<Storage>, tempfile::TempDir) {
        let temp_dir = tempdir().unwrap();
        let log_dir = temp_dir.path().join("log");
        std::fs::create_dir_all(&log_dir).unwrap();

        let scheduler_addr = start_health_only_scheduler().await;
        let dynconfig_path = temp_dir.path().join("dynconfig.yaml");
        std::fs::write(
            &dynconfig_path,
            format!("scheduler:\n  addrs:\n    - \"{scheduler_addr}\"\n"),
        )
        .unwrap();

        let mut config = Config::default();
        config.manager.addr = None;
        config.gc.policy.min_task_age = min_task_age;
        config.gc.policy.task_ttl = task_ttl;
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

        let gc = GC::new(
            config,
            "host-0".to_string(),
            storage.clone(),
            scheduler_client,
            shutdown,
            shutdown_complete_tx,
        );
        (gc, storage, temp_dir)
    }

    async fn create_finished_task(storage: &Storage, task_id: &str, size: u64) {
        storage
            .download_task_started(task_id, size, size, None)
            .await
            .unwrap();
        let piece_id = format!("{task_id}-0");
        storage
            .download_piece_started(&piece_id, 0, 0, size)
            .await
            .unwrap();
        let mut stream = tokio_stream::iter(vec![Ok::<_, std::io::Error>(bytes::Bytes::from(
            vec![7u8; size as usize],
        ))]);
        storage
            .download_piece_from_source_finished(
                &piece_id,
                task_id,
                0,
                size,
                false,
                &mut stream,
                Duration::from_secs(10),
            )
            .await
            .unwrap();
        storage.download_task_finished(task_id).unwrap();
    }

    #[tokio::test]
    async fn evict_task_space_evicts_least_recently_active_first() {
        let (gc, storage, _temp_dir) = setup_gc(Duration::ZERO, Duration::from_secs(3600)).await;
        create_finished_task(&storage, "cold", 1024).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        create_finished_task(&storage, "hot", 1024).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        create_finished_task(&storage, "served", 1024).await;

        // "cold" was downloaded first, but is about to serve a peer, so "hot"
        // becomes the least recently active task and is evicted first.
        tokio::time::sleep(Duration::from_millis(20)).await;
        // Serving a piece to a peer refreshes the task's upload activity.
        let (_piece, _reader) = storage.upload_piece("cold-0", "cold", None).await.unwrap();

        gc.evict_task_space(1024, None).await.unwrap();
        assert!(storage.is_task_exists("cold").unwrap());
        assert!(!storage.is_task_exists("hot").unwrap());
        assert!(storage.is_task_exists("served").unwrap());
    }

    #[tokio::test]
    async fn evict_task_space_prefers_tasks_older_than_min_task_age() {
        let (gc, storage, _temp_dir) =
            setup_gc(Duration::from_millis(500), Duration::from_secs(3600)).await;
        create_finished_task(&storage, "old", 1024).await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        create_finished_task(&storage, "recent", 1024).await;

        // "old" is beyond min_task_age while "recent" is protected in the
        // first pass, so only "old" is evicted.
        gc.evict_task_space(1024, None).await.unwrap();
        assert!(!storage.is_task_exists("old").unwrap());
        assert!(storage.is_task_exists("recent").unwrap());
    }

    #[tokio::test]
    async fn evict_skips_tasks_with_in_flight_downloads() {
        let (gc, storage, _temp_dir) = setup_gc(Duration::ZERO, Duration::ZERO).await;
        create_finished_task(&storage, "downloading", 1024).await;

        let guard = storage.track_task_download("downloading");
        gc.evict_task_space(1024, None).await.unwrap();
        assert!(storage.is_task_exists("downloading").unwrap());

        let tasks = storage.get_tasks().unwrap();
        gc.evict_task_by_ttl(&tasks).await.unwrap();
        assert!(storage.is_task_exists("downloading").unwrap());

        drop(guard);
        gc.evict_task_space(1024, None).await.unwrap();
        assert!(!storage.is_task_exists("downloading").unwrap());
    }

    #[tokio::test]
    async fn evict_task_space_skips_task_while_piece_reader_is_open() {
        let (gc, storage, _temp_dir) = setup_gc(Duration::ZERO, Duration::from_secs(3600)).await;
        create_finished_task(&storage, "streaming", 1024).await;

        // The reader is still open (no bytes read yet), so the task must stay
        // marked as uploading and must not be evicted even with min_task_age=0.
        let (_piece, reader) = storage
            .upload_piece("streaming-0", "streaming", None)
            .await
            .unwrap();
        let task = storage.get_task("streaming").unwrap().unwrap();
        assert!(task.is_uploading());

        gc.evict_task_space(1024, None).await.unwrap();
        assert!(storage.is_task_exists("streaming").unwrap());

        drop(reader);
        let task = storage.get_task("streaming").unwrap().unwrap();
        assert!(!task.is_uploading());
        gc.evict_task_space(1024, None).await.unwrap();
        assert!(!storage.is_task_exists("streaming").unwrap());
    }

    #[tokio::test]
    async fn evict_task_space_falls_back_to_recent_tasks_when_needed() {
        let (gc, storage, _temp_dir) =
            setup_gc(Duration::from_secs(3600), Duration::from_secs(3600)).await;
        create_finished_task(&storage, "downloading", 1024).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        create_finished_task(&storage, "older", 1024).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        create_finished_task(&storage, "newer", 1024).await;

        // All tasks are within min_task_age, so the first pass frees nothing;
        // the fallback pass still skips the oldest task because it has an
        // in-flight download, evicts the next least recently active ("older"),
        // and keeps "newer".
        let guard = storage.track_task_download("downloading");
        gc.evict_task_space(1024, Some(1024)).await.unwrap();
        assert!(!storage.is_task_exists("older").unwrap());
        assert!(storage.is_task_exists("newer").unwrap());
        assert!(storage.is_task_exists("downloading").unwrap());
        drop(guard);
    }

    #[tokio::test]
    async fn evict_task_space_fallback_does_not_double_count_first_pass_victims() {
        let (gc, storage, _temp_dir) =
            setup_gc(Duration::from_millis(500), Duration::from_secs(3600)).await;
        create_finished_task(&storage, "old", 1024).await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        create_finished_task(&storage, "recent", 1024).await;

        // Pass 1 evicts "old" (1024 < 1536 needed). The fallback pass needs 512
        // more bytes and must not re-count "old" (which would satisfy 512 and
        // stop early); it must actually evict "recent".
        gc.evict_task_space(1536, Some(1536)).await.unwrap();
        assert!(!storage.is_task_exists("old").unwrap());
        assert!(!storage.is_task_exists("recent").unwrap());
    }

    #[tokio::test]
    async fn evict_task_space_keeps_recent_tasks_when_below_critical_threshold() {
        let (gc, storage, _temp_dir) =
            setup_gc(Duration::from_secs(300), Duration::from_secs(3600)).await;
        create_finished_task(&storage, "just-finished", 1024).await;

        // Shared-disk scenario: another consumer (e.g. containerd) pushes usage
        // past the high threshold, producing a ~184 GiB target that dfdaemon's
        // own cache can never satisfy. Because usage is below the critical
        // threshold (fallback_need_space = None), the fallback pass must not run
        // and the freshly finished task must survive for min_task_age.
        let huge_gap = 184 * 1024 * 1024 * 1024;
        gc.evict_task_space(huge_gap, None).await.unwrap();
        assert!(storage.is_task_exists("just-finished").unwrap());

        // Under critical disk pressure the fallback pass may evict it.
        gc.evict_task_space(huge_gap, Some(1024)).await.unwrap();
        assert!(!storage.is_task_exists("just-finished").unwrap());
    }
}
