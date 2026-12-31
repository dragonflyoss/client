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

use chrono::{NaiveDateTime, Utc};
use dashmap::DashMap;
use dragonfly_client_config::dfdaemon::Config;
use dragonfly_client_core::{Error, Result};
use dragonfly_client_util::{digest, http::headermap_to_hashmap};
use reqwest::header::HeaderMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info, instrument};

use crate::storage_engine::{
    rocksdb::RocksdbStorageEngine, DatabaseObject, StorageEngineOwned, WriteBatch,
};

/// The default timeout for downloading tasks. The started task that exceeds the
/// timeout will be garbage collected by disk usage.
pub const DEFAULT_DOWNLOAD_TASK_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

/// The metadata of the task.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    /// The task id.
    pub id: String,

    /// The length of the piece.
    pub piece_length: Option<u64>,

    /// The length of the content.
    pub content_length: Option<u64>,

    /// The header of the response.
    pub response_header: HashMap<String, String>,

    /// The count of the task being uploaded by other peers.
    pub uploading_count: i64,

    /// The count of the task has been uploaded by other peers.
    pub uploaded_count: u64,

    /// The time when the task metadata is updated. If the task is downloaded
    /// by other peers, it will also update updated_at.
    pub updated_at: NaiveDateTime,

    /// The time when the task metadata is created.
    pub created_at: NaiveDateTime,

    /// The time when the task prefetched.
    pub prefetched_at: Option<NaiveDateTime>,

    /// The time when the task downloads failed.
    pub failed_at: Option<NaiveDateTime>,

    /// The time when the task downloads finished.
    pub finished_at: Option<NaiveDateTime>,

    /// The last time when the task served an upload to another peer in this
    /// process. Kept in memory only and never persisted.
    #[serde(skip)]
    pub last_upload_at: Option<NaiveDateTime>,

    /// The count of in-flight piece downloads of the task in this process.
    /// Kept in memory only and never persisted.
    #[serde(skip)]
    pub downloading_count: i64,
}

/// Implements the task database object.
impl DatabaseObject for Task {
    /// The namespace of [Task] objects.
    const NAMESPACE: &'static str = "task";
}

/// Implements the task metadata.
impl Task {
    /// Returns whether the task downloads started.
    pub fn is_started(&self) -> bool {
        self.finished_at.is_none()
    }

    /// Returns whether the task is uploading.
    pub fn is_uploading(&self) -> bool {
        self.uploading_count > 0
    }

    /// Returns whether the task has in-flight piece downloads.
    pub fn is_downloading(&self) -> bool {
        self.downloading_count > 0
    }

    /// Returns whether the task is being downloaded or uploaded.
    pub fn is_active(&self) -> bool {
        self.is_downloading() || self.is_uploading()
    }

    /// Returns the last time the task had download or upload activity.
    pub fn last_active_at(&self) -> NaiveDateTime {
        match self.last_upload_at {
            Some(last_upload_at) => last_upload_at.max(self.updated_at),
            None => self.updated_at,
        }
    }

    /// Returns whether the task is expired.
    pub fn is_expired(&self, ttl: Duration) -> bool {
        self.last_active_at() + ttl < Utc::now().naive_utc()
    }

    /// Returns whether the page cache of the task needs to be dropped:
    /// downloads finished, not uploading and no download or upload activity
    /// within the idle timeout.
    pub fn need_drop_page_cache(&self, idle_timeout: Duration) -> bool {
        self.is_finished()
            && !self.is_active()
            && self.last_active_at() + idle_timeout < Utc::now().naive_utc()
    }

    /// Returns whether the task needs to be evicted: the task is not being
    /// downloaded or uploaded, and the download is finished, failed, or has
    /// exceeded the download timeout.
    pub fn need_evict(&self) -> bool {
        !self.is_active()
            && (self.is_finished()
                || self.is_failed()
                || self.last_active_at() + DEFAULT_DOWNLOAD_TASK_TIMEOUT < Utc::now().naive_utc())
    }

    /// Returns whether the task is prefetched.
    pub fn is_prefetched(&self) -> bool {
        self.prefetched_at.is_some()
    }

    /// Returns whether the task downloads failed.
    pub fn is_failed(&self) -> bool {
        self.failed_at.is_some()
    }

    /// Returns whether the task downloads finished.
    pub fn is_finished(&self) -> bool {
        self.finished_at.is_some()
    }

    /// Returns whether the task is empty.
    pub fn is_empty(&self) -> bool {
        match self.content_length() {
            Some(content_length) => content_length == 0,
            None => false,
        }
    }

    /// Returns the piece length of the task.
    pub fn piece_length(&self) -> Option<u64> {
        self.piece_length
    }

    /// Returns the content length of the task.
    pub fn content_length(&self) -> Option<u64> {
        self.content_length
    }

    /// Returns the piece count of the task.
    pub fn piece_count(&self) -> Option<u64> {
        self.content_length()
            .zip(self.piece_length())
            .map(|(content_length, piece_length)| content_length.div_ceil(piece_length))
    }
}

/// The metadata of the persistent task.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistentTask {
    /// The task id.
    pub id: String,

    /// Represents whether the persistent task is persistent.
    /// If the persistent task is persistent, the persistent peer will
    /// not be deleted when dfdamon runs garbage collection.
    pub persistent: bool,

    /// The time to live of the persistent task.
    pub ttl: Duration,

    /// The length of the piece.
    pub piece_length: u64,

    /// The length of the content.
    pub content_length: u64,

    /// The count of the task being uploaded by other peers.
    pub uploading_count: i64,

    /// The count of the task has been uploaded by other peers.
    pub uploaded_count: u64,

    /// The time when the task metadata is updated. If the task is downloaded
    /// by other peers, it will also update updated_at.
    pub updated_at: NaiveDateTime,

    /// The time when the task metadata is created.
    pub created_at: NaiveDateTime,

    /// The time when the task downloads failed.
    pub failed_at: Option<NaiveDateTime>,

    /// The time when the task downloads finished.
    pub finished_at: Option<NaiveDateTime>,
}

/// Implements the persistent task database object.
impl DatabaseObject for PersistentTask {
    /// The namespace of [PersistentTask] objects.
    const NAMESPACE: &'static str = "persistent_task";
}

/// Implements the persistent task metadata.
impl PersistentTask {
    /// Returns whether the persistent task downloads started.
    pub fn is_started(&self) -> bool {
        self.finished_at.is_none()
    }

    /// Returns whether the persistent task is uploading.
    pub fn is_uploading(&self) -> bool {
        self.uploading_count > 0
    }

    /// Returns whether the persistent task is expired.
    pub fn is_expired(&self) -> bool {
        self.created_at + self.ttl < Utc::now().naive_utc()
    }

    /// Returns whether the page cache of the persistent task needs to be
    /// dropped: downloads finished, not uploading and no download or upload
    /// activity within the idle timeout.
    pub fn need_drop_page_cache(&self, idle_timeout: Duration) -> bool {
        self.is_finished()
            && !self.is_uploading()
            && self.updated_at + idle_timeout < Utc::now().naive_utc()
    }

    /// Returns whether the persistent task needs to be evicted: not
    /// persistent and the download is finished, failed, or has exceeded the
    /// download timeout.
    pub fn need_evict(&self) -> bool {
        !self.is_persistent()
            && (self.is_finished()
                || self.is_failed()
                || self.updated_at + DEFAULT_DOWNLOAD_TASK_TIMEOUT < Utc::now().naive_utc())
    }

    /// Returns whether the persistent task downloads failed.
    pub fn is_failed(&self) -> bool {
        self.failed_at.is_some()
    }

    /// Returns whether the persistent task downloads finished.
    pub fn is_finished(&self) -> bool {
        self.finished_at.is_some()
    }

    /// Returns whether the persistent task is empty.
    pub fn is_empty(&self) -> bool {
        self.content_length == 0
    }

    /// Returns whether the persistent task is persistent.
    pub fn is_persistent(&self) -> bool {
        self.persistent
    }

    /// Returns the piece length of the persistent task.
    pub fn piece_length(&self) -> u64 {
        self.piece_length
    }

    /// Returns the content length of the persistent task.
    pub fn content_length(&self) -> u64 {
        self.content_length
    }

    /// Returns the piece count of the persistent task.
    pub fn piece_count(&self) -> u64 {
        self.content_length.div_ceil(self.piece_length)
    }
}

/// The metadata of the persistent cache task.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistentCacheTask {
    /// The task id.
    pub id: String,

    /// Represents whether the persistent cache task is persistent.
    /// If the persistent cache task is persistent, the persistent cache peer will
    /// not be deleted when dfdamon runs garbage collection.
    pub persistent: bool,

    /// The time to live of the persistent cache task.
    pub ttl: Duration,

    /// The length of the piece.
    pub piece_length: u64,

    /// The length of the content.
    pub content_length: u64,

    /// The count of the task being uploaded by other peers.
    pub uploading_count: i64,

    /// The count of the task has been uploaded by other peers.
    pub uploaded_count: u64,

    /// The time when the task metadata is updated. If the task is downloaded
    /// by other peers, it will also update updated_at.
    pub updated_at: NaiveDateTime,

    /// The time when the task metadata is created.
    pub created_at: NaiveDateTime,

    /// The time when the task downloads failed.
    pub failed_at: Option<NaiveDateTime>,

    /// The time when the task downloads finished.
    pub finished_at: Option<NaiveDateTime>,
}

/// Implements the persistent cache task database object.
impl DatabaseObject for PersistentCacheTask {
    /// The namespace of [PersistentCacheTask] objects.
    const NAMESPACE: &'static str = "persistent_cache_task";
}

/// Implements the persistent cache task metadata.
impl PersistentCacheTask {
    /// Returns whether the persistent cache task downloads started.
    pub fn is_started(&self) -> bool {
        self.finished_at.is_none()
    }

    /// Returns whether the persistent cache task is uploading.
    pub fn is_uploading(&self) -> bool {
        self.uploading_count > 0
    }

    /// Returns whether the persistent cache task is expired.
    pub fn is_expired(&self) -> bool {
        self.created_at + self.ttl < Utc::now().naive_utc()
    }

    /// Returns whether the page cache of the persistent cache task needs to
    /// be dropped: downloads finished, not uploading and no download or
    /// upload activity within the idle timeout.
    pub fn need_drop_page_cache(&self, idle_timeout: Duration) -> bool {
        self.is_finished()
            && !self.is_uploading()
            && self.updated_at + idle_timeout < Utc::now().naive_utc()
    }

    /// Returns whether the persistent cache task needs to be evicted: not
    /// persistent and the download is finished, failed, or has exceeded the
    /// download timeout.
    pub fn need_evict(&self) -> bool {
        !self.is_persistent()
            && (self.is_finished()
                || self.is_failed()
                || self.updated_at + DEFAULT_DOWNLOAD_TASK_TIMEOUT < Utc::now().naive_utc())
    }

    /// Returns whether the persistent cache task downloads failed.
    pub fn is_failed(&self) -> bool {
        self.failed_at.is_some()
    }

    /// Returns whether the persistent cache task downloads finished.
    pub fn is_finished(&self) -> bool {
        self.finished_at.is_some()
    }

    /// Returns whether the persistent cache task is empty.
    pub fn is_empty(&self) -> bool {
        self.content_length == 0
    }

    /// Returns whether the persistent cache task is persistent.
    pub fn is_persistent(&self) -> bool {
        self.persistent
    }

    /// Returns the piece length of the persistent cache task.
    pub fn piece_length(&self) -> u64 {
        self.piece_length
    }

    /// Returns the content length of the persistent cache task.
    pub fn content_length(&self) -> u64 {
        self.content_length
    }

    /// Returns the piece count of the persistent cache task.
    pub fn piece_count(&self) -> u64 {
        self.content_length.div_ceil(self.piece_length)
    }
}

/// The metadata of the cache task.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheTask {
    /// The task id.
    pub id: String,

    /// The length of the piece.
    pub piece_length: Option<u64>,

    /// The length of the content.
    pub content_length: Option<u64>,

    /// The header of the response.
    pub response_header: HashMap<String, String>,

    /// The count of the task being uploaded by other peers.
    pub uploading_count: i64,

    /// The count of the task has been uploaded by other peers.
    pub uploaded_count: u64,

    /// The time when the task metadata is updated. If the task is downloaded
    /// by other peers, it will also update updated_at.
    pub updated_at: NaiveDateTime,

    /// The time when the task metadata is created.
    pub created_at: NaiveDateTime,

    /// The time when the task downloads failed.
    pub failed_at: Option<NaiveDateTime>,

    /// The time when the task downloads finished.
    pub finished_at: Option<NaiveDateTime>,
}

/// Implements the cache task database object.
impl DatabaseObject for CacheTask {
    /// The namespace of [CacheTask] objects.
    const NAMESPACE: &'static str = "cache_task";
}

/// Implements the cache task metadata.
impl CacheTask {
    /// Returns whether the cache task downloads started.
    pub fn is_started(&self) -> bool {
        self.finished_at.is_none()
    }

    /// Returns whether the cache task is uploading.
    pub fn is_uploading(&self) -> bool {
        self.uploading_count > 0
    }

    /// Returns whether the cache task is expired.
    pub fn is_expired(&self, ttl: Duration) -> bool {
        self.updated_at + ttl < Utc::now().naive_utc()
    }

    /// Returns whether the cache task downloads failed.
    pub fn is_failed(&self) -> bool {
        self.failed_at.is_some()
    }

    /// Returns whether the cache task downloads finished.
    pub fn is_finished(&self) -> bool {
        self.finished_at.is_some()
    }

    /// Returns whether the cache task is empty.
    pub fn is_empty(&self) -> bool {
        match self.content_length() {
            Some(content_length) => content_length == 0,
            None => false,
        }
    }

    /// Returns the piece length of the cache task.
    pub fn piece_length(&self) -> Option<u64> {
        self.piece_length
    }

    /// Returns the content length of the cache task.
    pub fn content_length(&self) -> Option<u64> {
        self.content_length
    }

    /// Returns the piece count of the cache task.
    pub fn piece_count(&self) -> Option<u64> {
        self.content_length()
            .zip(self.piece_length())
            .map(|(content_length, piece_length)| content_length.div_ceil(piece_length))
    }
}

/// The metadata of the piece.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Piece {
    /// The piece number.
    pub number: u32,

    /// The offset of the piece in the task.
    pub offset: u64,

    /// The length of the piece.
    pub length: u64,

    /// The digest of the piece.
    pub digest: String,

    /// The parent id of the piece.
    pub parent_id: Option<String>,

    /// DEPRECATED: The count of the piece being uploaded by other peers.
    pub uploading_count: u64,

    /// DEPRECATED: The count of the piece has been uploaded by other peers.
    pub uploaded_count: u64,

    /// The time when the piece metadata is updated.
    pub updated_at: NaiveDateTime,

    /// The time when the piece metadata is created.
    pub created_at: NaiveDateTime,

    /// The time when the piece downloads finished.
    pub finished_at: Option<NaiveDateTime>,
}

/// Implements the piece database object.
impl DatabaseObject for Piece {
    /// The namespace of [Piece] objects.
    const NAMESPACE: &'static str = "piece";
}

/// Implements the piece metadata.
impl Piece {
    /// Returns whether the piece downloads started.
    pub fn is_started(&self) -> bool {
        self.finished_at.is_none()
    }

    /// Returns whether the piece downloads finished.
    pub fn is_finished(&self) -> bool {
        self.finished_at.is_some()
    }

    /// Returns the cost of the piece downloaded.
    pub fn cost(&self) -> Option<Duration> {
        match self
            .finished_at
            .map(|finished_at| finished_at - self.created_at)
        {
            Some(cost) => match cost.to_std() {
                Ok(cost) => Some(cost),
                Err(err) => {
                    error!("convert cost error: {:?}", err);
                    None
                }
            },
            None => None,
        }
    }

    /// Returns the prost cost of the piece downloaded.
    pub fn prost_cost(&self) -> Option<prost_wkt_types::Duration> {
        match self.cost() {
            Some(cost) => match prost_wkt_types::Duration::try_from(cost) {
                Ok(cost) => Some(cost),
                Err(err) => {
                    error!("convert cost error: {:?}", err);
                    None
                }
            },
            None => None,
        }
    }

    /// Returns the digest of the piece metadata, including the piece number,
    /// offset, length and content digest. The digest is used to check the integrity of the
    /// piece metadata.
    pub fn calculate_digest(&self) -> String {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&self.number.to_be_bytes());
        hasher.update(&self.offset.to_be_bytes());
        hasher.update(&self.length.to_be_bytes());
        hasher.update(self.digest.as_bytes());

        let encoded = hasher.finalize().to_string();
        digest::Digest::new(digest::Algorithm::Crc32, encoded).to_string()
    }
}

/// The metadata of the task referenced by the platform of the image, keyed by the
/// image id, the platform and the task id, so the tasks of the image are got by the
/// image id and the platform.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskByImage {
    /// The image id.
    pub image_id: String,

    /// The platform of the image in the format of os/arch.
    pub platform: String,

    /// The task id.
    pub task_id: String,

    /// The reference of the image.
    pub reference: String,

    /// The time when the metadata is updated.
    pub updated_at: NaiveDateTime,

    /// The time when the metadata is created.
    pub created_at: NaiveDateTime,
}

/// Implements the task by image database object.
impl DatabaseObject for TaskByImage {
    /// The namespace of [TaskByImage] objects.
    const NAMESPACE: &'static str = "task_by_image";
}

/// Implements the task by image metadata.
impl TaskByImage {
    /// Returns whether the task by image is expired.
    pub fn is_expired(&self, ttl: Duration) -> bool {
        self.updated_at + ttl < Utc::now().naive_utc()
    }
}

/// The index of [TaskByImage] keyed by the task id, the image id and the platform,
/// so the images of the task are got by the task id.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageByTask {
    /// The task id.
    pub task_id: String,

    /// The image id.
    pub image_id: String,

    /// The platform of the image in the format of os/arch.
    pub platform: String,
}

/// Implements the image by task database object.
impl DatabaseObject for ImageByTask {
    /// The namespace of [ImageByTask] objects.
    const NAMESPACE: &'static str = "image_by_task";
}

/// UploadStats is the in-memory upload statistics of a task, tracked outside of
/// the storage engine to keep uploads from writing to it. It is filled into the
/// task metadata when the task is read.
#[derive(Clone, Default)]
struct UploadStats {
    /// The count of the task being uploaded by other peers.
    pub uploading_count: i64,

    /// The count of the task has been uploaded by other peers.
    pub uploaded_count: u64,

    /// The last time when the task served an upload to another peer.
    pub last_upload_at: Option<NaiveDateTime>,

    /// The count of in-flight piece downloads of the task.
    pub downloading_count: i64,
}

/// Tracks an in-flight piece download of a task and releases it on drop, so
/// cancelled or failed downloads never leave the task marked as downloading.
pub struct TaskDownloadGuard {
    /// The ID of the task.
    task_id: String,

    /// The in-memory statistics of the tasks.
    upload_stats: Arc<DashMap<String, UploadStats>>,
}

impl Drop for TaskDownloadGuard {
    fn drop(&mut self) {
        if let Some(mut stats) = self.upload_stats.get_mut(&self.task_id) {
            stats.downloading_count = stats.downloading_count.saturating_sub(1);
        }
    }
}

/// Tracks an in-flight piece upload of a task for the whole lifetime of the
/// piece reader (including zero-copy sends), and releases it on drop so the
/// task stays marked as uploading while its bytes are still being streamed.
pub struct TaskUploadGuard {
    /// The ID of the task.
    task_id: String,

    /// The in-memory statistics of the tasks.
    upload_stats: Arc<DashMap<String, UploadStats>>,

    /// Whether the piece reader was opened successfully, so the upload is
    /// counted in `uploaded_count` when the guard is dropped.
    succeeded: bool,
}

impl TaskUploadGuard {
    /// Marks the upload as having successfully opened the piece reader, so it
    /// is counted in `uploaded_count` when the guard is dropped.
    pub fn mark_succeeded(&mut self) {
        self.succeeded = true;
    }
}

impl Drop for TaskUploadGuard {
    fn drop(&mut self) {
        if let Some(mut stats) = self.upload_stats.get_mut(&self.task_id) {
            stats.uploading_count = stats.uploading_count.saturating_sub(1);
            if self.succeeded {
                stats.uploaded_count += 1;
            }
            stats.last_upload_at = Some(Utc::now().naive_utc());
        }
    }
}

/// Metadata manages the metadata of Task, Piece, PersistentCacheTask, etc.
pub struct Metadata<E = RocksdbStorageEngine>
where
    E: StorageEngineOwned,
{
    /// The underlying storage engine instance.
    db: E,

    /// The in-memory upload and download statistics of the tasks.
    upload_stats: Arc<DashMap<String, UploadStats>>,

    /// The in-memory upload statistics of the persistent tasks.
    persistent_task_upload_stats: DashMap<String, UploadStats>,

    /// The in-memory upload statistics of the persistent cache tasks.
    persistent_cache_task_upload_stats: DashMap<String, UploadStats>,
}

impl<E: StorageEngineOwned> Metadata<E> {
    /// Prepares the metadata of the download task.
    #[instrument(level = "debug", skip_all)]
    pub fn prepare_download_task(&self, id: &str) -> Result<(Task, bool)> {
        let task = match self.db.get::<Task>(id.as_bytes())? {
            Some(mut task) => {
                // Reuse existing task if all conditions are met:
                // 1. Content length is defined.
                // 2. Piece length is defined.
                // 3. Task status is not failed.
                if task.content_length().is_some()
                    && task.piece_length().is_some()
                    && !task.is_failed()
                {
                    return Ok((task, true));
                } else {
                    // If reuse conditions are not met, update metadata and retry with HEAD request.
                    task.updated_at = Utc::now().naive_utc();
                    task.failed_at = None;
                    task
                }
            }
            None => {
                // If the task does not exist, create a new task.
                Task {
                    id: id.to_string(),
                    updated_at: Utc::now().naive_utc(),
                    created_at: Utc::now().naive_utc(),
                    ..Default::default()
                }
            }
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok((task, false))
    }

    /// Updates the metadata of the task when the task downloads started.
    #[instrument(level = "debug", skip_all)]
    pub fn download_task_started(
        &self,
        id: &str,
        piece_length: u64,
        content_length: u64,
        response_header: Option<HeaderMap>,
    ) -> Result<Task> {
        // Convert the response header to hashmap.
        let response_header = response_header
            .as_ref()
            .map(headermap_to_hashmap)
            .unwrap_or_default();

        let task = match self.db.get::<Task>(id.as_bytes())? {
            Some(mut task) => {
                // If the task exists, update the task metadata.
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = None;
                task.content_length = Some(content_length);
                task.piece_length = Some(piece_length);
                task.response_header = response_header;
                task
            }
            None => Task {
                id: id.to_string(),
                piece_length: Some(piece_length),
                content_length: Some(content_length),
                response_header,
                updated_at: Utc::now().naive_utc(),
                created_at: Utc::now().naive_utc(),
                ..Default::default()
            },
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the task when the task downloads finished.
    #[instrument(level = "debug", skip_all)]
    pub fn download_task_finished(&self, id: &str) -> Result<Task> {
        let task = match self.db.get::<Task>(id.as_bytes())? {
            Some(mut task) => {
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = None;
                task.finished_at = Some(Utc::now().naive_utc());
                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the task when the task downloads failed.
    #[instrument(level = "debug", skip_all)]
    pub fn download_task_failed(&self, id: &str) -> Result<Task> {
        let task = match self.db.get::<Task>(id.as_bytes())? {
            Some(mut task) => {
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = Some(Utc::now().naive_utc());
                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the task when the task prefetch started.
    #[instrument(level = "debug", skip_all)]
    pub fn prefetch_task_started(&self, id: &str) -> Result<Task> {
        let task = match self.db.get::<Task>(id.as_bytes())? {
            Some(mut task) => {
                // If the task is prefetched, return an error.
                if task.is_prefetched() {
                    return Err(Error::InvalidState("prefetched".to_string()));
                }

                task.updated_at = Utc::now().naive_utc();
                task.prefetched_at = Some(Utc::now().naive_utc());
                task.failed_at = None;
                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the task when the task prefetch failed.
    #[instrument(level = "debug", skip_all)]
    pub fn prefetch_task_failed(&self, id: &str) -> Result<Task> {
        let task = match self.db.get::<Task>(id.as_bytes())? {
            Some(mut task) => {
                task.updated_at = Utc::now().naive_utc();
                task.prefetched_at = None;
                task.failed_at = Some(Utc::now().naive_utc());
                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Marks the task as having an in-flight piece upload until the returned
    /// guard is dropped (normally held by the piece reader).
    #[instrument(level = "debug", skip_all)]
    pub fn track_task_upload(&self, id: &str) -> TaskUploadGuard {
        let mut stats = self.upload_stats.entry(id.to_string()).or_default();
        stats.uploading_count += 1;
        stats.last_upload_at = Some(Utc::now().naive_utc());

        TaskUploadGuard {
            task_id: id.to_string(),
            upload_stats: self.upload_stats.clone(),
            succeeded: false,
        }
    }

    /// Marks the task as having an in-flight piece download until the returned
    /// guard is dropped.
    pub fn track_task_download(&self, id: &str) -> TaskDownloadGuard {
        self.upload_stats
            .entry(id.to_string())
            .or_default()
            .downloading_count += 1;

        TaskDownloadGuard {
            task_id: id.to_string(),
            upload_stats: self.upload_stats.clone(),
        }
    }

    /// Fills the in-memory upload statistics of the task into the metadata.
    fn fill_upload_stats(&self, task: &mut Task) {
        if let Some(stats) = self.upload_stats.get(&task.id) {
            task.uploading_count = stats.uploading_count;
            task.uploaded_count += stats.uploaded_count;
            task.last_upload_at = stats.last_upload_at;
            task.downloading_count = stats.downloading_count;
        }
    }

    /// Gets the task metadata.
    #[instrument(level = "debug", skip_all)]
    pub fn get_task(&self, id: &str) -> Result<Option<Task>> {
        Ok(self.db.get::<Task>(id.as_bytes())?.map(|mut task| {
            self.fill_upload_stats(&mut task);
            task
        }))
    }

    /// Checks if the task exists.
    #[instrument(level = "debug", skip_all)]
    pub fn is_task_exists(&self, id: &str) -> Result<bool> {
        self.db.exists::<Task>(id.as_bytes())
    }

    /// Gets the task metadatas.
    #[instrument(level = "debug", skip_all)]
    pub fn get_tasks(&self) -> Result<Vec<Task>> {
        let tasks = self
            .db
            .iter_raw::<Task>()?
            .map(|ele| {
                let (_, value) = ele?;
                Ok(value)
            })
            .collect::<Result<Vec<Box<[u8]>>>>()?;

        tasks
            .iter()
            .map(|task| {
                let mut task = Task::deserialize_from(task)?;
                self.fill_upload_stats(&mut task);
                Ok(task)
            })
            .collect()
    }

    /// Deletes the task metadata.
    #[instrument(level = "debug", skip_all)]
    pub fn delete_task(&self, id: &str) -> Result<()> {
        info!("delete task metadata {}", id);
        self.upload_stats.remove(id);
        self.db.delete::<Task>(id.as_bytes())
    }

    /// Creates a new persistent task.
    #[instrument(level = "debug", skip_all)]
    pub fn create_persistent_task_started(
        &self,
        id: &str,
        ttl: Duration,
        piece_length: u64,
        content_length: u64,
    ) -> Result<PersistentTask> {
        let task = PersistentTask {
            id: id.to_string(),
            persistent: true,
            ttl,
            piece_length,
            content_length,
            updated_at: Utc::now().naive_utc(),
            created_at: Utc::now().naive_utc(),
            ..Default::default()
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the persistent task
    /// when the persistent task finished.
    #[instrument(level = "debug", skip_all)]
    pub fn create_persistent_task_finished(&self, id: &str) -> Result<PersistentTask> {
        let task = match self.db.get::<PersistentTask>(id.as_bytes())? {
            Some(mut task) => {
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = None;

                // If the persistent task is created by user, the finished_at has been set.
                if task.finished_at.is_none() {
                    task.finished_at = Some(Utc::now().naive_utc());
                }

                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the persistent task when
    /// the persistent task downloads started. If the persistent task downloaded by scheduler
    /// to create persistent task, the persistent should be set to true.
    #[instrument(level = "debug", skip_all)]
    pub fn download_persistent_task_started(
        &self,
        id: &str,
        ttl: Duration,
        persistent: bool,
        piece_length: u64,
        content_length: u64,
        created_at: NaiveDateTime,
    ) -> Result<PersistentTask> {
        let task = match self.db.get::<PersistentTask>(id.as_bytes())? {
            Some(mut task) => {
                // If the task exists, update the task metadata.
                task.ttl = ttl;
                task.persistent = persistent;
                task.piece_length = piece_length;
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = None;
                task
            }
            None => PersistentTask {
                id: id.to_string(),
                persistent,
                ttl,
                piece_length,
                content_length,
                updated_at: Utc::now().naive_utc(),
                created_at,
                ..Default::default()
            },
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the persistent task when the persistent task downloads finished.
    #[instrument(level = "debug", skip_all)]
    pub fn download_persistent_task_finished(&self, id: &str) -> Result<PersistentTask> {
        let task = match self.db.get::<PersistentTask>(id.as_bytes())? {
            Some(mut task) => {
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = None;

                // If the persistent task is created by user, the finished_at has been set.
                if task.finished_at.is_none() {
                    task.finished_at = Some(Utc::now().naive_utc());
                }

                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the persistent task when the persistent task downloads failed.
    #[instrument(level = "debug", skip_all)]
    pub fn download_persistent_task_failed(&self, id: &str) -> Result<PersistentTask> {
        let task = match self.db.get::<PersistentTask>(id.as_bytes())? {
            Some(mut task) => {
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = Some(Utc::now().naive_utc());
                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the in-memory upload statistics of the persistent task when persistent task uploads started.
    #[instrument(level = "debug", skip_all)]
    pub fn upload_persistent_task_started(&self, id: &str) {
        self.persistent_task_upload_stats
            .entry(id.to_string())
            .or_default()
            .uploading_count += 1;
    }

    /// Updates the in-memory upload statistics of the persistent task when persistent task uploads finished.
    #[instrument(level = "debug", skip_all)]
    pub fn upload_persistent_task_finished(&self, id: &str) {
        let mut stats = self
            .persistent_task_upload_stats
            .entry(id.to_string())
            .or_default();
        stats.uploading_count = stats.uploading_count.saturating_sub(1);
        stats.uploaded_count += 1;
    }

    /// Updates the in-memory upload statistics of the persistent task when the persistent task uploads failed.
    #[instrument(level = "debug", skip_all)]
    pub fn upload_persistent_task_failed(&self, id: &str) {
        let mut stats = self
            .persistent_task_upload_stats
            .entry(id.to_string())
            .or_default();
        stats.uploading_count = stats.uploading_count.saturating_sub(1);
    }

    /// Fills the in-memory upload statistics of the persistent task into the metadata.
    fn fill_persistent_task_upload_stats(&self, task: &mut PersistentTask) {
        if let Some(stats) = self.persistent_task_upload_stats.get(&task.id) {
            task.uploading_count = stats.uploading_count;
            task.uploaded_count += stats.uploaded_count;
        }
    }

    /// Persists the persistent task metadata.
    #[instrument(level = "debug", skip_all)]
    pub fn persist_persistent_task(&self, id: &str) -> Result<PersistentTask> {
        let task = match self.db.get::<PersistentTask>(id.as_bytes())? {
            Some(mut task) => {
                task.persistent = true;
                task.updated_at = Utc::now().naive_utc();
                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Gets the persistent task metadata.
    #[instrument(level = "debug", skip_all)]
    pub fn get_persistent_task(&self, id: &str) -> Result<Option<PersistentTask>> {
        Ok(self
            .db
            .get::<PersistentTask>(id.as_bytes())?
            .map(|mut task| {
                self.fill_persistent_task_upload_stats(&mut task);
                task
            }))
    }

    /// Checks if the persistent task exists.
    #[instrument(level = "debug", skip_all)]
    pub fn is_persistent_task_exists(&self, id: &str) -> Result<bool> {
        self.db.exists::<PersistentTask>(id.as_bytes())
    }

    /// Gets the persistent task metadatas.
    #[instrument(level = "debug", skip_all)]
    pub fn get_persistent_tasks(&self) -> Result<Vec<PersistentTask>> {
        let iter = self.db.iter::<PersistentTask>()?;
        iter.map(|ele| {
            ele.map(|(_, mut task)| {
                self.fill_persistent_task_upload_stats(&mut task);
                task
            })
        })
        .collect()
    }

    /// Deletes the persistent task metadata.
    #[instrument(level = "debug", skip_all)]
    pub fn delete_persistent_task(&self, id: &str) -> Result<()> {
        info!("delete persistent task metadata {}", id);
        self.persistent_task_upload_stats.remove(id);
        self.db.delete::<PersistentTask>(id.as_bytes())
    }

    /// Creates a new persistent cache task.
    #[instrument(level = "debug", skip_all)]
    pub fn create_persistent_cache_task_started(
        &self,
        id: &str,
        ttl: Duration,
        piece_length: u64,
        content_length: u64,
    ) -> Result<PersistentCacheTask> {
        let task = PersistentCacheTask {
            id: id.to_string(),
            persistent: true,
            ttl,
            piece_length,
            content_length,
            updated_at: Utc::now().naive_utc(),
            created_at: Utc::now().naive_utc(),
            ..Default::default()
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the persistent cache task
    /// when the persistent cache task finished.
    #[instrument(level = "debug", skip_all)]
    pub fn create_persistent_cache_task_finished(&self, id: &str) -> Result<PersistentCacheTask> {
        let task = match self.db.get::<PersistentCacheTask>(id.as_bytes())? {
            Some(mut task) => {
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = None;

                // If the persistent cache task is created by user, the finished_at has been set.
                if task.finished_at.is_none() {
                    task.finished_at = Some(Utc::now().naive_utc());
                }

                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the persistent cache task when
    /// the persistent cache task downloads started. If the persistent cache task downloaded by scheduler
    /// to create persistent cache task, the persistent should be set to true.
    #[instrument(level = "debug", skip_all)]
    pub fn download_persistent_cache_task_started(
        &self,
        id: &str,
        ttl: Duration,
        persistent: bool,
        piece_length: u64,
        content_length: u64,
        created_at: NaiveDateTime,
    ) -> Result<PersistentCacheTask> {
        let task = match self.db.get::<PersistentCacheTask>(id.as_bytes())? {
            Some(mut task) => {
                // If the task exists, update the task metadata.
                task.ttl = ttl;
                task.persistent = persistent;
                task.piece_length = piece_length;
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = None;
                task
            }
            None => PersistentCacheTask {
                id: id.to_string(),
                persistent,
                ttl,
                piece_length,
                content_length,
                updated_at: Utc::now().naive_utc(),
                created_at,
                ..Default::default()
            },
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the persistent cache task when the persistent cache task downloads finished.
    #[instrument(level = "debug", skip_all)]
    pub fn download_persistent_cache_task_finished(&self, id: &str) -> Result<PersistentCacheTask> {
        let task = match self.db.get::<PersistentCacheTask>(id.as_bytes())? {
            Some(mut task) => {
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = None;

                // If the persistent cache task is created by user, the finished_at has been set.
                if task.finished_at.is_none() {
                    task.finished_at = Some(Utc::now().naive_utc());
                }

                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the persistent cache task when the persistent cache task downloads failed.
    #[instrument(level = "debug", skip_all)]
    pub fn download_persistent_cache_task_failed(&self, id: &str) -> Result<PersistentCacheTask> {
        let task = match self.db.get::<PersistentCacheTask>(id.as_bytes())? {
            Some(mut task) => {
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = Some(Utc::now().naive_utc());
                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the in-memory upload statistics of the persistent cache task when persistent cache task uploads started.
    #[instrument(level = "debug", skip_all)]
    pub fn upload_persistent_cache_task_started(&self, id: &str) {
        self.persistent_cache_task_upload_stats
            .entry(id.to_string())
            .or_default()
            .uploading_count += 1;
    }

    /// Updates the in-memory upload statistics of the persistent cache task when persistent cache task uploads finished.
    #[instrument(level = "debug", skip_all)]
    pub fn upload_persistent_cache_task_finished(&self, id: &str) {
        let mut stats = self
            .persistent_cache_task_upload_stats
            .entry(id.to_string())
            .or_default();
        stats.uploading_count = stats.uploading_count.saturating_sub(1);
        stats.uploaded_count += 1;
    }

    /// Updates the in-memory upload statistics of the persistent cache task when the persistent cache task uploads failed.
    #[instrument(level = "debug", skip_all)]
    pub fn upload_persistent_cache_task_failed(&self, id: &str) {
        let mut stats = self
            .persistent_cache_task_upload_stats
            .entry(id.to_string())
            .or_default();
        stats.uploading_count = stats.uploading_count.saturating_sub(1);
    }

    /// Fills the in-memory upload statistics of the persistent cache task into the metadata.
    fn fill_persistent_cache_task_upload_stats(&self, task: &mut PersistentCacheTask) {
        if let Some(stats) = self.persistent_cache_task_upload_stats.get(&task.id) {
            task.uploading_count = stats.uploading_count;
            task.uploaded_count += stats.uploaded_count;
        }
    }

    /// Persists the persistent cache task metadata.
    #[instrument(level = "debug", skip_all)]
    pub fn persist_persistent_cache_task(&self, id: &str) -> Result<PersistentCacheTask> {
        let task = match self.db.get::<PersistentCacheTask>(id.as_bytes())? {
            Some(mut task) => {
                task.persistent = true;
                task.updated_at = Utc::now().naive_utc();
                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Gets the persistent cache task metadata.
    #[instrument(level = "debug", skip_all)]
    pub fn get_persistent_cache_task(&self, id: &str) -> Result<Option<PersistentCacheTask>> {
        Ok(self
            .db
            .get::<PersistentCacheTask>(id.as_bytes())?
            .map(|mut task| {
                self.fill_persistent_cache_task_upload_stats(&mut task);
                task
            }))
    }

    /// Checks if the persistent cache task exists.
    #[instrument(level = "debug", skip_all)]
    pub fn is_persistent_cache_task_exists(&self, id: &str) -> Result<bool> {
        self.db.exists::<PersistentCacheTask>(id.as_bytes())
    }

    /// Gets the persistent cache task metadatas.
    #[instrument(level = "debug", skip_all)]
    pub fn get_persistent_cache_tasks(&self) -> Result<Vec<PersistentCacheTask>> {
        let iter = self.db.iter::<PersistentCacheTask>()?;
        iter.map(|ele| {
            ele.map(|(_, mut task)| {
                self.fill_persistent_cache_task_upload_stats(&mut task);
                task
            })
        })
        .collect()
    }

    /// Deletes the persistent cache task metadata.
    #[instrument(level = "debug", skip_all)]
    pub fn delete_persistent_cache_task(&self, id: &str) -> Result<()> {
        info!("delete persistent cache task metadata {}", id);
        self.persistent_cache_task_upload_stats.remove(id);
        self.db.delete::<PersistentCacheTask>(id.as_bytes())
    }

    /// Updates the metadata of the cache task when the cache task downloads started.
    #[instrument(level = "debug", skip_all)]
    pub fn download_cache_task_started(
        &self,
        id: &str,
        piece_length: u64,
        content_length: u64,
        response_header: Option<HeaderMap>,
    ) -> Result<CacheTask> {
        // Convert the response header to hashmap.
        let response_header = response_header
            .as_ref()
            .map(headermap_to_hashmap)
            .unwrap_or_default();

        let task = match self.db.get::<CacheTask>(id.as_bytes())? {
            Some(mut task) => {
                // If the task exists, update the task metadata.
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = None;
                task.content_length = Some(content_length);
                task.piece_length = Some(piece_length);
                task.response_header = response_header;
                task
            }
            None => CacheTask {
                id: id.to_string(),
                piece_length: Some(piece_length),
                content_length: Some(content_length),
                response_header,
                updated_at: Utc::now().naive_utc(),
                created_at: Utc::now().naive_utc(),
                ..Default::default()
            },
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the cache task when the cache task downloads finished.
    #[instrument(level = "debug", skip_all)]
    pub fn download_cache_task_finished(&self, id: &str) -> Result<CacheTask> {
        let task = match self.db.get::<CacheTask>(id.as_bytes())? {
            Some(mut task) => {
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = None;
                task.finished_at = Some(Utc::now().naive_utc());
                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the cache task when the cache task downloads failed.
    #[instrument(level = "debug", skip_all)]
    pub fn download_cache_task_failed(&self, id: &str) -> Result<CacheTask> {
        let task = match self.db.get::<CacheTask>(id.as_bytes())? {
            Some(mut task) => {
                task.updated_at = Utc::now().naive_utc();
                task.failed_at = Some(Utc::now().naive_utc());
                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the cache task when the cache task uploads started.
    #[instrument(level = "debug", skip_all)]
    pub fn upload_cache_task_started(&self, id: &str) -> Result<CacheTask> {
        let task = match self.db.get::<CacheTask>(id.as_bytes())? {
            Some(mut task) => {
                task.uploading_count += 1;
                task.updated_at = Utc::now().naive_utc();
                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the cache task when the cache task uploads finished.
    #[instrument(level = "debug", skip_all)]
    pub fn upload_cache_task_finished(&self, id: &str) -> Result<CacheTask> {
        let task = match self.db.get::<CacheTask>(id.as_bytes())? {
            Some(mut task) => {
                task.uploading_count -= 1;
                task.uploaded_count += 1;
                task.updated_at = Utc::now().naive_utc();
                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Updates the metadata of the cache task when the cache task uploads failed.
    #[instrument(level = "debug", skip_all)]
    pub fn upload_cache_task_failed(&self, id: &str) -> Result<CacheTask> {
        let task = match self.db.get::<CacheTask>(id.as_bytes())? {
            Some(mut task) => {
                task.uploading_count -= 1;
                task.updated_at = Utc::now().naive_utc();
                task
            }
            None => return Err(Error::TaskNotFound(id.to_string())),
        };

        self.db.put(id.as_bytes(), &task)?;
        Ok(task)
    }

    /// Gets the cache task metadata.
    #[instrument(level = "debug", skip_all)]
    pub fn get_cache_task(&self, id: &str) -> Result<Option<CacheTask>> {
        self.db.get(id.as_bytes())
    }

    /// Checks if the cache task exists.
    #[instrument(level = "debug", skip_all)]
    pub fn is_cache_task_exists(&self, id: &str) -> Result<bool> {
        self.db.exists::<CacheTask>(id.as_bytes())
    }

    /// Gets the cache task metadatas.
    #[instrument(level = "debug", skip_all)]
    pub fn get_cache_tasks(&self) -> Result<Vec<CacheTask>> {
        let tasks = self
            .db
            .iter_raw::<CacheTask>()?
            .map(|ele| {
                let (_, value) = ele?;
                Ok(value)
            })
            .collect::<Result<Vec<Box<[u8]>>>>()?;

        tasks
            .iter()
            .map(|task| CacheTask::deserialize_from(task))
            .collect()
    }

    /// Deletes the cache task metadata.
    #[instrument(level = "debug", skip_all)]
    pub fn delete_cache_task(&self, id: &str) -> Result<()> {
        info!("delete cache task metadata {}", id);
        self.db.delete::<CacheTask>(id.as_bytes())
    }

    /// Creates the metadata of the task referenced by the platform of the image, along
    /// with its index by the task.
    #[instrument(level = "debug", skip_all)]
    pub fn create_task_by_image(
        &self,
        image_id: &str,
        platform: &str,
        task_id: &str,
        reference: &str,
    ) -> Result<TaskByImage> {
        let id = self.task_by_image_id(image_id, platform, task_id);
        let task = match self.db.get::<TaskByImage>(id.as_bytes())? {
            Some(mut task) => {
                task.updated_at = Utc::now().naive_utc();
                task
            }
            None => TaskByImage {
                image_id: image_id.to_string(),
                platform: platform.to_string(),
                task_id: task_id.to_string(),
                reference: reference.to_string(),
                updated_at: Utc::now().naive_utc(),
                created_at: Utc::now().naive_utc(),
            },
        };

        let image = ImageByTask {
            task_id: task_id.to_string(),
            image_id: image_id.to_string(),
            platform: platform.to_string(),
        };

        let mut batch = WriteBatch::default();
        batch.put(id.as_bytes(), &task)?;
        batch.put(
            self.image_by_task_id(task_id, image_id, platform)
                .as_bytes(),
            &image,
        )?;
        self.db.batch_write(batch)?;
        Ok(task)
    }

    /// Gets the metadatas of the tasks referenced by the platform of the image, and
    /// gets the ones of all the platforms if the platform is none.
    #[instrument(level = "debug", skip_all)]
    pub fn get_tasks_by_image(
        &self,
        image_id: &str,
        platform: Option<&str>,
    ) -> Result<Vec<TaskByImage>> {
        let prefix = match platform {
            Some(platform) => self.task_by_image_id(image_id, platform, ""),
            None => format!("{image_id}-"),
        };

        let tasks = self
            .db
            .prefix_iter::<TaskByImage>(prefix.as_bytes())?
            .map(|ele| {
                let (_, task) = ele?;
                Ok(task)
            })
            .collect::<Result<Vec<TaskByImage>>>();

        tasks
    }

    /// Gets the metadatas of the tasks referenced by all the images.
    #[instrument(level = "debug", skip_all)]
    pub fn get_all_tasks_by_image(&self) -> Result<Vec<TaskByImage>> {
        let tasks = self
            .db
            .iter::<TaskByImage>()?
            .map(|ele| {
                let (_, task) = ele?;
                Ok(task)
            })
            .collect::<Result<Vec<TaskByImage>>>();

        tasks
    }

    /// Gets the metadatas of the images referencing the task.
    #[instrument(level = "debug", skip_all)]
    pub fn get_images_by_task(&self, task_id: &str) -> Result<Vec<ImageByTask>> {
        let prefix = format!("{task_id}-");
        let images = self
            .db
            .prefix_iter::<ImageByTask>(prefix.as_bytes())?
            .map(|ele| {
                let (_, image) = ele?;
                Ok(image)
            })
            .collect::<Result<Vec<ImageByTask>>>();

        images
    }

    /// Deletes the metadata of the task referenced by the platform of the image, along
    /// with its index by the task.
    #[instrument(level = "debug", skip_all)]
    pub fn delete_task_by_image(
        &self,
        image_id: &str,
        platform: &str,
        task_id: &str,
    ) -> Result<()> {
        info!(
            "delete task by image metadata {} {} {}",
            image_id, platform, task_id
        );

        let mut batch = WriteBatch::default();
        batch.delete::<TaskByImage>(
            self.task_by_image_id(image_id, platform, task_id)
                .as_bytes(),
        );
        batch.delete::<ImageByTask>(
            self.image_by_task_id(task_id, image_id, platform)
                .as_bytes(),
        );
        self.db.batch_write(batch)
    }

    /// Deletes the metadatas of the images referencing the task, along with the
    /// metadatas of the task referenced by the images.
    #[instrument(level = "debug", skip_all)]
    pub fn delete_images_by_task(&self, task_id: &str) -> Result<()> {
        let images = self.get_images_by_task(task_id)?;
        if images.is_empty() {
            return Ok(());
        }

        let mut batch = WriteBatch::default();
        for image in images {
            info!(
                "delete task by image metadata {} {} {} in batch",
                image.image_id, image.platform, task_id
            );

            batch.delete::<TaskByImage>(
                self.task_by_image_id(&image.image_id, &image.platform, task_id)
                    .as_bytes(),
            );
            batch.delete::<ImageByTask>(
                self.image_by_task_id(task_id, &image.image_id, &image.platform)
                    .as_bytes(),
            );
        }

        self.db.batch_write(batch)
    }

    /// Creates a new persistent piece, which is imported by
    /// local.
    #[instrument(level = "debug", skip_all)]
    pub fn create_persistent_piece(
        &self,
        piece_id: &str,
        number: u32,
        offset: u64,
        length: u64,
        digest: &str,
    ) -> Result<Piece> {
        // Construct the piece metadata.
        let piece = Piece {
            number,
            offset,
            length,
            digest: digest.to_string(),
            // Persistent piece does not have parent id, because the piece content is
            // imported by local.
            parent_id: None,
            updated_at: Utc::now().naive_utc(),
            created_at: Utc::now().naive_utc(),
            finished_at: Some(Utc::now().naive_utc()),
            ..Default::default()
        };

        // Put the piece metadata.
        self.db.put(piece_id.as_bytes(), &piece)?;
        Ok(piece)
    }

    /// Creates a new persistent cache piece, which is imported by
    /// local.
    #[instrument(level = "debug", skip_all)]
    pub fn create_persistent_cache_piece(
        &self,
        piece_id: &str,
        number: u32,
        offset: u64,
        length: u64,
        digest: &str,
    ) -> Result<Piece> {
        // Construct the piece metadata.
        let piece = Piece {
            number,
            offset,
            length,
            digest: digest.to_string(),
            // Persistent cache piece does not have parent id, because the piece content is
            // imported by local.
            parent_id: None,
            updated_at: Utc::now().naive_utc(),
            created_at: Utc::now().naive_utc(),
            finished_at: Some(Utc::now().naive_utc()),
            ..Default::default()
        };

        // Put the piece metadata.
        self.db.put(piece_id.as_bytes(), &piece)?;
        Ok(piece)
    }

    /// Updates the metadata of the piece when the piece downloads started.
    #[instrument(level = "debug", skip_all)]
    pub fn download_piece_started(
        &self,
        piece_id: &str,
        number: u32,
        offset: u64,
        length: u64,
    ) -> Result<Piece> {
        // Construct the piece metadata.
        let piece = Piece {
            number,
            offset,
            length,
            updated_at: Utc::now().naive_utc(),
            created_at: Utc::now().naive_utc(),
            ..Default::default()
        };

        // Put the piece metadata.
        self.db.put(piece_id.as_bytes(), &piece)?;
        Ok(piece)
    }

    /// Updates the metadata of the piece when the piece downloads finished.
    #[instrument(level = "debug", skip_all)]
    pub fn download_piece_finished(
        &self,
        piece_id: &str,
        offset: u64,
        length: u64,
        digest: &str,
        parent_id: Option<String>,
    ) -> Result<Piece> {
        let piece = match self.db.get::<Piece>(piece_id.as_bytes())? {
            Some(mut piece) => {
                piece.offset = offset;
                piece.length = length;
                piece.digest = digest.to_string();
                piece.parent_id = parent_id;
                piece.updated_at = Utc::now().naive_utc();
                piece.finished_at = Some(Utc::now().naive_utc());
                piece
            }
            None => return Err(Error::PieceNotFound(piece_id.to_string())),
        };

        self.db.put(piece_id.as_bytes(), &piece)?;
        Ok(piece)
    }

    /// Updates the metadata of the piece when the piece downloads failed.
    #[instrument(level = "debug", skip_all)]
    pub fn download_piece_failed(&self, piece_id: &str) -> Result<()> {
        // A failed download must never erase a piece another download completed,
        // e.g. a duplicate downloader failing after the winner finished the piece.
        if let Some(piece) = self.get_piece(piece_id)? {
            if piece.is_finished() {
                return Ok(());
            }
        }

        self.delete_piece(piece_id)
    }

    /// Waits for the piece to be finished or failed.
    #[instrument(level = "debug", skip_all)]
    pub fn wait_for_piece_finished_failed(&self, piece_id: &str) -> Result<()> {
        // A timed-out or stale-detecting waiter must never erase a piece that
        // has just been finished by its downloader.
        if let Some(piece) = self.get_piece(piece_id)? {
            if piece.is_finished() {
                return Ok(());
            }
        }

        self.delete_piece(piece_id)
    }

    /// Gets the piece metadata.
    pub fn get_piece(&self, piece_id: &str) -> Result<Option<Piece>> {
        self.db.get(piece_id.as_bytes())
    }

    /// Gets the metadata of the pieces by the piece ids, returning the pieces
    /// in the order of the ids.
    pub fn get_pieces_by_ids(&self, piece_ids: &[&str]) -> Result<Vec<Option<Piece>>> {
        let keys: Vec<&[u8]> = piece_ids
            .iter()
            .map(|piece_id| piece_id.as_bytes())
            .collect();

        self.db.multi_get(&keys)
    }

    /// Checks if the piece exists.
    #[instrument(level = "debug", skip_all)]
    pub fn is_piece_exists(&self, piece_id: &str) -> Result<bool> {
        self.db.exists::<Piece>(piece_id.as_bytes())
    }

    /// Gets the piece metadatas.
    #[instrument(level = "debug", skip_all)]
    pub fn get_pieces(&self, task_id: &str) -> Result<Vec<Piece>> {
        let pieces = self
            .db
            .prefix_iter_raw::<Piece>(task_id.as_bytes())?
            .map(|ele| {
                let (_, value) = ele?;
                Ok(value)
            })
            .collect::<Result<Vec<Box<[u8]>>>>()?;

        pieces
            .iter()
            .map(|piece| Piece::deserialize_from(piece))
            .collect()
    }

    /// Deletes the piece metadata.
    #[instrument(level = "debug", skip_all)]
    pub fn delete_piece(&self, piece_id: &str) -> Result<()> {
        info!("delete piece metadata {}", piece_id);
        self.db.delete::<Piece>(piece_id.as_bytes())
    }

    /// Deletes the piece metadatas.
    #[instrument(level = "debug", skip_all)]
    pub fn delete_pieces(&self, task_id: &str) -> Result<()> {
        let piece_ids = self
            .db
            .prefix_iter_raw::<Piece>(task_id.as_bytes())?
            .map(|ele| {
                let (key, _) = ele?;
                Ok(key)
            })
            .collect::<Result<Vec<Box<[u8]>>>>()?;

        let piece_ids_refs = piece_ids
            .iter()
            .map(|id| {
                let id_ref = id.as_ref();
                info!(
                    "delete piece metadata {} in batch",
                    std::str::from_utf8(id_ref).unwrap_or_default(),
                );

                id_ref
            })
            .collect::<Vec<&[u8]>>();

        self.db.batch_delete::<Piece>(piece_ids_refs)?;
        Ok(())
    }

    /// Returns the piece id.
    #[inline]
    pub fn piece_id(&self, task_id: &str, number: u32) -> String {
        format!("{task_id}-{number}")
    }

    /// Returns the task by image id.
    #[inline]
    fn task_by_image_id(&self, image_id: &str, platform: &str, task_id: &str) -> String {
        format!("{image_id}-{platform}-{task_id}")
    }

    /// Returns the image by task id.
    #[inline]
    fn image_by_task_id(&self, task_id: &str, image_id: &str, platform: &str) -> String {
        format!("{task_id}-{image_id}-{platform}")
    }
}

/// Implements the metadata of the storage engine.
impl Metadata<RocksdbStorageEngine> {
    /// Creates a new metadata instance.
    #[instrument(level = "debug", skip_all)]
    pub fn new(
        config: Arc<Config>,
        dir: &Path,
        log_dir: &PathBuf,
    ) -> Result<Metadata<RocksdbStorageEngine>> {
        let db = RocksdbStorageEngine::open(
            dir,
            log_dir,
            &[
                Task::NAMESPACE,
                PersistentTask::NAMESPACE,
                PersistentCacheTask::NAMESPACE,
                CacheTask::NAMESPACE,
                TaskByImage::NAMESPACE,
                ImageByTask::NAMESPACE,
            ],
            &[Piece::NAMESPACE],
            config.storage.keep,
        )?;

        Ok(Metadata {
            db,
            upload_stats: Arc::new(DashMap::new()),
            persistent_task_upload_stats: DashMap::new(),
            persistent_cache_task_upload_stats: DashMap::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::type_complexity)]

    use super::*;
    use tempfile::tempdir;

    const TASK_ID: &str = "d3c4e940ad06c47fc36ac67801e6f8e36cb400e2391708620bc7e865b102062c";
    const OTHER_TASK_ID: &str = "a535b115f18d96870f0422ac891f91dd162f2f391e4778fb84279701fcd02dd1";

    fn metadata(dir: &Path) -> Metadata {
        Metadata::new(Arc::new(Config::default()), dir, &dir.join("log")).unwrap()
    }

    #[test]
    fn task_need_drop_page_cache_on_finished_idle_task() {
        let now = Utc::now().naive_utc();
        let idle_timeout = Duration::from_secs(2_400);

        let test_cases = vec![
            (Some(now), 0, NaiveDateTime::default(), true),
            (Some(now), 1, NaiveDateTime::default(), false),
            (Some(now), 0, now, false),
            (None, 0, NaiveDateTime::default(), false),
        ];

        for (finished_at, uploading_count, updated_at, expected) in test_cases {
            let task = Task {
                finished_at,
                uploading_count,
                updated_at,
                ..Default::default()
            };
            assert_eq!(task.need_drop_page_cache(idle_timeout), expected);
        }
    }

    #[test]
    fn task_need_evict_on_finished_failed_or_timed_out() {
        let now = Utc::now().naive_utc();

        let test_cases = vec![
            (now, None, None, false),
            (now, Some(now), None, true),
            (now, None, Some(now), true),
            (NaiveDateTime::default(), None, None, true),
        ];

        for (updated_at, failed_at, finished_at, expected) in test_cases {
            let task = Task {
                updated_at,
                failed_at,
                finished_at,
                ..Default::default()
            };
            assert_eq!(task.need_evict(), expected);
        }
    }

    #[test]
    fn task_need_evict_skips_active_tasks() {
        let now = Utc::now().naive_utc();
        let finished = Task {
            updated_at: now,
            finished_at: Some(now),
            ..Default::default()
        };
        assert!(finished.need_evict());
        assert!(!Task {
            uploading_count: 1,
            ..finished.clone()
        }
        .need_evict());
        assert!(!Task {
            downloading_count: 1,
            ..finished.clone()
        }
        .need_evict());

        // A failed task with an in-flight download (e.g. a concurrent retry or
        // prefetch) must not be evicted either.
        let failed = Task {
            updated_at: now,
            failed_at: Some(now),
            downloading_count: 1,
            ..Default::default()
        };
        assert!(!failed.need_evict());
    }

    #[test]
    fn upload_and_download_activity_update_task_liveness() {
        let dir = tempdir().unwrap();
        let metadata = metadata(dir.path());
        let old = Utc::now().naive_utc() - chrono::Duration::hours(2);
        let task_id = "active-task";
        metadata
            .download_task_started(task_id, 1024, 1024, None)
            .unwrap();
        metadata.download_task_finished(task_id).unwrap();

        // Simulate a task downloaded long ago by checking expiry with a short TTL.
        assert!(metadata
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .is_expired(Duration::ZERO));

        // An upload refreshes the in-memory activity time, so the task is no
        // longer expired and is treated as recently active.
        let upload_guard = metadata.track_task_upload(task_id);
        let task = metadata.get_task(task_id).unwrap().unwrap();
        assert!(task.is_uploading());
        assert!(!task.need_evict());
        assert!(task.last_upload_at.is_some());
        assert!(!task.is_expired(Duration::from_secs(60)));
        assert!(task.last_active_at() > old);

        drop(upload_guard);
        let task = metadata.get_task(task_id).unwrap().unwrap();
        assert!(!task.is_uploading());
        assert!(task.need_evict());
        assert!(!task.is_expired(Duration::from_secs(60)));

        // An in-flight download guard marks the task as downloading until dropped.
        let guard = metadata.track_task_download(task_id);
        let task = metadata.get_task(task_id).unwrap().unwrap();
        assert!(task.is_downloading());
        assert!(!task.need_evict());
        drop(guard);
        let task = metadata.get_task(task_id).unwrap().unwrap();
        assert!(!task.is_downloading());
        assert!(task.need_evict());
    }

    #[test]
    fn persistent_tasks_need_evict_unless_persistent() {
        let now = Utc::now().naive_utc();

        let test_cases = vec![
            (false, now, None, None, false),
            (false, now, Some(now), None, true),
            (false, now, None, Some(now), true),
            (false, NaiveDateTime::default(), None, None, true),
            (true, now, Some(now), Some(now), false),
            (true, NaiveDateTime::default(), None, None, false),
        ];

        for (persistent, updated_at, failed_at, finished_at, expected) in test_cases {
            let persistent_task = PersistentTask {
                persistent,
                updated_at,
                failed_at,
                finished_at,
                ..Default::default()
            };
            let persistent_cache_task = PersistentCacheTask {
                persistent,
                updated_at,
                failed_at,
                finished_at,
                ..Default::default()
            };
            assert_eq!(persistent_task.need_evict(), expected);
            assert_eq!(persistent_cache_task.need_evict(), expected);
        }
    }

    #[test]
    fn task_is_empty_and_piece_count_follow_the_lengths() {
        let test_cases = vec![
            (None, None, false, None),
            (Some(0), Some(1024), true, Some(0)),
            (Some(1024), Some(1024), false, Some(1)),
            (Some(1025), Some(1024), false, Some(2)),
            (Some(1024), None, false, None),
            (None, Some(1024), false, None),
        ];

        for (content_length, piece_length, expected_empty, expected_piece_count) in test_cases {
            let task = Task {
                content_length,
                piece_length,
                ..Default::default()
            };
            let cache_task = CacheTask {
                content_length,
                piece_length,
                ..Default::default()
            };
            assert_eq!(task.is_empty(), expected_empty);
            assert_eq!(task.piece_count(), expected_piece_count);
            assert_eq!(cache_task.is_empty(), expected_empty);
            assert_eq!(cache_task.piece_count(), expected_piece_count);
        }
    }

    #[test]
    fn piece_cost_is_none_unless_finished_after_created() {
        let created_at = Utc::now().naive_utc();

        let test_cases = vec![
            (None, None, None),
            (
                Some(created_at + Duration::from_secs(2)),
                Some(Duration::from_secs(2)),
                Some(prost_wkt_types::Duration {
                    seconds: 2,
                    nanos: 0,
                }),
            ),
            (Some(created_at - Duration::from_secs(2)), None, None),
        ];

        for (finished_at, expected_cost, expected_prost_cost) in test_cases {
            let piece = Piece {
                created_at,
                finished_at,
                ..Default::default()
            };
            assert_eq!(piece.cost(), expected_cost);
            assert_eq!(piece.prost_cost(), expected_prost_cost);
        }
    }

    #[test]
    fn calculate_digest_hashes_the_piece_metadata() {
        let test_cases = vec![
            (1, 0, 1024, "crc32:1929153120", "crc32:3299754941"),
            (2, 1024, 512, "crc32:1929153120", "crc32:3142703347"),
            (0, 0, 0, "", "crc32:265657229"),
        ];

        for (number, offset, length, digest, expected) in test_cases {
            let piece = Piece {
                number,
                offset,
                length,
                digest: digest.to_string(),
                ..Default::default()
            };
            assert_eq!(piece.calculate_digest(), expected);
        }
    }

    #[test]
    fn new_metadata_is_empty() {
        let dir = tempdir().unwrap();
        let metadata = metadata(dir.path());
        assert!(metadata.get_tasks().unwrap().is_empty());
        assert!(metadata.get_persistent_tasks().unwrap().is_empty());
        assert!(metadata.get_persistent_cache_tasks().unwrap().is_empty());
        assert!(metadata.get_cache_tasks().unwrap().is_empty());
        assert!(metadata.get_pieces(TASK_ID).unwrap().is_empty());
    }

    #[test]
    fn prepare_download_task_reuses_only_complete_unfailed_tasks() {
        let test_cases: Vec<(fn(&Metadata, &str), fn(&Task, bool))> = vec![
            (
                |_, _| {},
                |task, reused| {
                    assert!(!reused);
                    assert_eq!(task.content_length(), None);
                    assert_eq!(task.piece_length(), None);
                    assert!(!task.is_failed());
                },
            ),
            (
                |metadata, id| {
                    metadata
                        .download_task_started(id, 1024, 4096, None)
                        .unwrap();
                },
                |task, reused| {
                    assert!(reused);
                    assert_eq!(task.content_length(), Some(4096));
                    assert_eq!(task.piece_length(), Some(1024));
                },
            ),
            (
                |metadata, id| {
                    metadata
                        .download_task_started(id, 1024, 4096, None)
                        .unwrap();
                    metadata.download_task_failed(id).unwrap();
                },
                |task, reused| {
                    assert!(!reused);
                    assert!(!task.is_failed());
                    assert_eq!(task.content_length(), Some(4096));
                },
            ),
            (
                |metadata, id| {
                    metadata.prepare_download_task(id).unwrap();
                },
                |task, reused| {
                    assert!(!reused);
                    assert_eq!(task.content_length(), None);
                },
            ),
        ];

        for (prepare, expect) in test_cases {
            let dir = tempdir().unwrap();
            let metadata = metadata(dir.path());
            prepare(&metadata, TASK_ID);
            let (task, reused) = metadata.prepare_download_task(TASK_ID).unwrap();
            assert_eq!(task.id, TASK_ID);
            assert_eq!(metadata.get_task(TASK_ID).unwrap(), Some(task.clone()));
            expect(&task, reused);
        }
    }

    #[test]
    fn task_lifecycle_tracks_download_and_upload() {
        let dir = tempdir().unwrap();
        let metadata = metadata(dir.path());

        metadata
            .download_task_started(TASK_ID, 1024, 4096, None)
            .unwrap();
        let task = metadata.get_task(TASK_ID).unwrap().unwrap();
        assert_eq!(task.id, TASK_ID);
        assert_eq!(task.piece_length(), Some(1024));
        assert_eq!(task.content_length(), Some(4096));
        assert!(task.response_header.is_empty());
        assert_eq!(task.uploading_count, 0);
        assert_eq!(task.uploaded_count, 0);
        assert!(task.is_started());
        assert!(metadata.is_task_exists(TASK_ID).unwrap());

        let task = metadata.download_task_failed(TASK_ID).unwrap();
        assert!(task.is_failed());

        let mut response_header = HeaderMap::new();
        response_header.insert("content-type", "text/plain".parse().unwrap());
        let task = metadata
            .download_task_started(TASK_ID, 2048, 4096, Some(response_header))
            .unwrap();
        assert!(!task.is_failed());
        assert_eq!(task.piece_length(), Some(2048));
        assert_eq!(
            task.response_header.get("content-type").map(String::as_str),
            Some("text/plain")
        );

        metadata.download_task_finished(TASK_ID).unwrap();
        let task = metadata.get_task(TASK_ID).unwrap().unwrap();
        assert!(task.is_finished());
        assert!(!task.is_failed());

        let mut upload_guard = metadata.track_task_upload(TASK_ID);
        let task = metadata.get_task(TASK_ID).unwrap().unwrap();
        assert_eq!(task.uploading_count, 1);
        assert!(task.is_uploading());

        upload_guard.mark_succeeded();
        drop(upload_guard);
        let task = metadata.get_task(TASK_ID).unwrap().unwrap();
        assert_eq!(task.uploading_count, 0);
        assert_eq!(task.uploaded_count, 1);

        let upload_guard = metadata.track_task_upload(TASK_ID);
        let task = metadata.get_task(TASK_ID).unwrap().unwrap();
        assert_eq!(task.uploading_count, 1);

        drop(upload_guard);
        let task = metadata.get_task(TASK_ID).unwrap().unwrap();
        assert_eq!(task.uploading_count, 0);
        assert_eq!(task.uploaded_count, 1);

        metadata
            .download_task_started(OTHER_TASK_ID, 1024, 0, None)
            .unwrap();
        let tasks = metadata.get_tasks().unwrap();
        assert_eq!(tasks.len(), 2);

        let uploaded_task = tasks.iter().find(|task| task.id == TASK_ID).unwrap();
        assert_eq!(uploaded_task.uploaded_count, 1);

        metadata.delete_task(OTHER_TASK_ID).unwrap();
        assert_eq!(metadata.get_task(OTHER_TASK_ID).unwrap(), None);
        assert!(!metadata.is_task_exists(OTHER_TASK_ID).unwrap());
    }

    #[test]
    fn prefetch_task_starts_once_and_resets_on_failure() {
        let dir = tempdir().unwrap();
        let metadata = metadata(dir.path());
        metadata
            .download_task_started(TASK_ID, 1024, 4096, None)
            .unwrap();

        let task = metadata.prefetch_task_started(TASK_ID).unwrap();
        assert!(task.is_prefetched());
        assert!(!task.is_failed());

        let result = metadata.prefetch_task_started(TASK_ID);
        assert!(matches!(result, Err(Error::InvalidState(ref state)) if state == "prefetched"));

        let task = metadata.prefetch_task_failed(TASK_ID).unwrap();
        assert!(!task.is_prefetched());
        assert!(task.is_failed());

        let task = metadata.prefetch_task_started(TASK_ID).unwrap();
        assert!(task.is_prefetched());
        assert!(!task.is_failed());
    }

    #[test]
    fn transitions_on_a_missing_task_fail_with_task_not_found() {
        let dir = tempdir().unwrap();
        let metadata = metadata(dir.path());

        let test_cases: Vec<fn(&Metadata, &str) -> Result<()>> = vec![
            |metadata, id| metadata.download_task_finished(id).map(|_| ()),
            |metadata, id| metadata.download_task_failed(id).map(|_| ()),
            |metadata, id| metadata.prefetch_task_started(id).map(|_| ()),
            |metadata, id| metadata.prefetch_task_failed(id).map(|_| ()),
            |metadata, id| metadata.create_persistent_task_finished(id).map(|_| ()),
            |metadata, id| metadata.download_persistent_task_finished(id).map(|_| ()),
            |metadata, id| metadata.download_persistent_task_failed(id).map(|_| ()),
            |metadata, id| metadata.persist_persistent_task(id).map(|_| ()),
            |metadata, id| {
                metadata
                    .create_persistent_cache_task_finished(id)
                    .map(|_| ())
            },
            |metadata, id| {
                metadata
                    .download_persistent_cache_task_finished(id)
                    .map(|_| ())
            },
            |metadata, id| {
                metadata
                    .download_persistent_cache_task_failed(id)
                    .map(|_| ())
            },
            |metadata, id| metadata.persist_persistent_cache_task(id).map(|_| ()),
            |metadata, id| metadata.download_cache_task_finished(id).map(|_| ()),
            |metadata, id| metadata.download_cache_task_failed(id).map(|_| ()),
            |metadata, id| metadata.upload_cache_task_started(id).map(|_| ()),
            |metadata, id| metadata.upload_cache_task_finished(id).map(|_| ()),
            |metadata, id| metadata.upload_cache_task_failed(id).map(|_| ()),
        ];

        for run in test_cases {
            let result = run(&metadata, TASK_ID);
            assert!(matches!(result, Err(Error::TaskNotFound(ref id)) if id == TASK_ID));
        }
    }

    #[test]
    fn persistent_task_transitions_update_the_stored_task() {
        let test_cases: Vec<(
            fn(&Metadata, &str) -> Result<PersistentTask>,
            fn(&PersistentTask),
        )> = vec![
            (
                |metadata, id| metadata.create_persistent_task_finished(id),
                |task| {
                    assert!(task.is_finished());
                    assert!(!task.is_failed());
                },
            ),
            (
                |metadata, id| metadata.download_persistent_task_finished(id),
                |task| {
                    assert!(task.is_finished());
                    assert!(!task.is_failed());
                },
            ),
            (
                |metadata, id| metadata.download_persistent_task_failed(id),
                |task| {
                    assert!(task.is_failed());
                    assert!(task.is_started());
                },
            ),
            (
                |metadata, id| {
                    metadata.download_persistent_task_failed(id)?;
                    metadata.download_persistent_task_started(
                        id,
                        Duration::from_secs(7_200),
                        true,
                        2048,
                        4096,
                        NaiveDateTime::default(),
                    )
                },
                |task| {
                    assert!(!task.is_failed());
                    assert!(task.is_persistent());
                    assert_eq!(task.ttl, Duration::from_secs(7_200));
                    assert_eq!(task.piece_length(), 2048);
                    assert_eq!(task.content_length(), 4096);
                },
            ),
            (
                |metadata, id| metadata.persist_persistent_task(id),
                |task| {
                    assert!(task.is_persistent());
                    assert!(task.is_started());
                },
            ),
        ];

        for (run, expect) in test_cases {
            let dir = tempdir().unwrap();
            let metadata = metadata(dir.path());
            let created_at = Utc::now().naive_utc();
            let started = metadata
                .download_persistent_task_started(
                    TASK_ID,
                    Duration::from_secs(3_600),
                    false,
                    1024,
                    4096,
                    created_at,
                )
                .unwrap();
            assert!(started.is_started());
            assert!(!started.is_persistent());

            let task = run(&metadata, TASK_ID).unwrap();
            assert_eq!(task.id, TASK_ID);
            assert_eq!(task.created_at, created_at);
            assert_eq!(
                metadata.get_persistent_task(TASK_ID).unwrap(),
                Some(task.clone())
            );
            expect(&task);
        }
    }

    #[test]
    fn persistent_task_lifecycle_tracks_creation_and_upload() {
        let dir = tempdir().unwrap();
        let metadata = metadata(dir.path());

        let task = metadata
            .create_persistent_task_started(TASK_ID, Duration::from_secs(3_600), 1024, 4096)
            .unwrap();
        assert_eq!(task.id, TASK_ID);
        assert!(task.is_persistent());
        assert!(task.is_started());
        assert_eq!(task.ttl, Duration::from_secs(3_600));
        assert_eq!(task.piece_length(), 1024);
        assert_eq!(task.content_length(), 4096);
        assert_eq!(task.piece_count(), 4);
        assert!(!task.is_empty());
        assert!(metadata.is_persistent_task_exists(TASK_ID).unwrap());

        let task = metadata.create_persistent_task_finished(TASK_ID).unwrap();
        assert!(task.is_finished());

        let finished_at = task.finished_at;
        let task = metadata.create_persistent_task_finished(TASK_ID).unwrap();
        assert_eq!(task.finished_at, finished_at);

        metadata.upload_persistent_task_started(TASK_ID);
        let task = metadata.get_persistent_task(TASK_ID).unwrap().unwrap();
        assert_eq!(task.uploading_count, 1);
        assert!(task.is_uploading());

        metadata.upload_persistent_task_finished(TASK_ID);
        let task = metadata.get_persistent_task(TASK_ID).unwrap().unwrap();
        assert_eq!(task.uploading_count, 0);
        assert_eq!(task.uploaded_count, 1);

        metadata.upload_persistent_task_started(TASK_ID);
        metadata.upload_persistent_task_failed(TASK_ID);
        let task = metadata.get_persistent_task(TASK_ID).unwrap().unwrap();
        assert_eq!(task.uploading_count, 0);
        assert_eq!(task.uploaded_count, 1);

        metadata
            .create_persistent_task_started(OTHER_TASK_ID, Duration::from_secs(3_600), 1024, 0)
            .unwrap();
        let tasks = metadata.get_persistent_tasks().unwrap();
        assert_eq!(tasks.len(), 2);

        let uploaded_task = tasks.iter().find(|task| task.id == TASK_ID).unwrap();
        assert_eq!(uploaded_task.uploaded_count, 1);

        metadata.delete_persistent_task(TASK_ID).unwrap();
        assert_eq!(metadata.get_persistent_task(TASK_ID).unwrap(), None);
        assert!(!metadata.is_persistent_task_exists(TASK_ID).unwrap());
    }

    #[test]
    fn persistent_cache_task_transitions_update_the_stored_task() {
        let test_cases: Vec<(
            fn(&Metadata, &str) -> Result<PersistentCacheTask>,
            fn(&PersistentCacheTask),
        )> = vec![
            (
                |metadata, id| metadata.create_persistent_cache_task_finished(id),
                |task| {
                    assert!(task.is_finished());
                    assert!(!task.is_failed());
                },
            ),
            (
                |metadata, id| metadata.download_persistent_cache_task_finished(id),
                |task| {
                    assert!(task.is_finished());
                    assert!(!task.is_failed());
                },
            ),
            (
                |metadata, id| metadata.download_persistent_cache_task_failed(id),
                |task| {
                    assert!(task.is_failed());
                    assert!(task.is_started());
                },
            ),
            (
                |metadata, id| {
                    metadata.download_persistent_cache_task_failed(id)?;
                    metadata.download_persistent_cache_task_started(
                        id,
                        Duration::from_secs(7_200),
                        true,
                        2048,
                        4096,
                        NaiveDateTime::default(),
                    )
                },
                |task| {
                    assert!(!task.is_failed());
                    assert!(task.is_persistent());
                    assert_eq!(task.ttl, Duration::from_secs(7_200));
                    assert_eq!(task.piece_length(), 2048);
                    assert_eq!(task.content_length(), 4096);
                },
            ),
            (
                |metadata, id| metadata.persist_persistent_cache_task(id),
                |task| {
                    assert!(task.is_persistent());
                    assert!(task.is_started());
                },
            ),
        ];

        for (run, expect) in test_cases {
            let dir = tempdir().unwrap();
            let metadata = metadata(dir.path());
            let created_at = Utc::now().naive_utc();
            let started = metadata
                .download_persistent_cache_task_started(
                    TASK_ID,
                    Duration::from_secs(3_600),
                    false,
                    1024,
                    4096,
                    created_at,
                )
                .unwrap();
            assert!(started.is_started());
            assert!(!started.is_persistent());

            let task = run(&metadata, TASK_ID).unwrap();
            assert_eq!(task.id, TASK_ID);
            assert_eq!(task.created_at, created_at);
            assert_eq!(
                metadata.get_persistent_cache_task(TASK_ID).unwrap(),
                Some(task.clone())
            );
            expect(&task);
        }
    }

    #[test]
    fn persistent_cache_task_lifecycle_tracks_creation_and_upload() {
        let dir = tempdir().unwrap();
        let metadata = metadata(dir.path());

        let task = metadata
            .create_persistent_cache_task_started(TASK_ID, Duration::from_secs(3_600), 1024, 4096)
            .unwrap();
        assert_eq!(task.id, TASK_ID);
        assert!(task.is_persistent());
        assert!(task.is_started());
        assert_eq!(task.ttl, Duration::from_secs(3_600));
        assert_eq!(task.piece_length(), 1024);
        assert_eq!(task.content_length(), 4096);
        assert_eq!(task.piece_count(), 4);
        assert!(!task.is_empty());
        assert!(metadata.is_persistent_cache_task_exists(TASK_ID).unwrap());

        let task = metadata
            .create_persistent_cache_task_finished(TASK_ID)
            .unwrap();
        assert!(task.is_finished());

        let finished_at = task.finished_at;
        let task = metadata
            .create_persistent_cache_task_finished(TASK_ID)
            .unwrap();
        assert_eq!(task.finished_at, finished_at);

        metadata.upload_persistent_cache_task_started(TASK_ID);
        let task = metadata
            .get_persistent_cache_task(TASK_ID)
            .unwrap()
            .unwrap();
        assert_eq!(task.uploading_count, 1);
        assert!(task.is_uploading());

        metadata.upload_persistent_cache_task_finished(TASK_ID);
        let task = metadata
            .get_persistent_cache_task(TASK_ID)
            .unwrap()
            .unwrap();
        assert_eq!(task.uploading_count, 0);
        assert_eq!(task.uploaded_count, 1);

        metadata.upload_persistent_cache_task_started(TASK_ID);
        metadata.upload_persistent_cache_task_failed(TASK_ID);
        let task = metadata
            .get_persistent_cache_task(TASK_ID)
            .unwrap()
            .unwrap();
        assert_eq!(task.uploading_count, 0);
        assert_eq!(task.uploaded_count, 1);

        metadata
            .create_persistent_cache_task_started(
                OTHER_TASK_ID,
                Duration::from_secs(3_600),
                1024,
                0,
            )
            .unwrap();
        let tasks = metadata.get_persistent_cache_tasks().unwrap();
        assert_eq!(tasks.len(), 2);

        let uploaded_task = tasks.iter().find(|task| task.id == TASK_ID).unwrap();
        assert_eq!(uploaded_task.uploaded_count, 1);

        metadata.delete_persistent_cache_task(TASK_ID).unwrap();
        assert_eq!(metadata.get_persistent_cache_task(TASK_ID).unwrap(), None);
        assert!(!metadata.is_persistent_cache_task_exists(TASK_ID).unwrap());
    }

    #[test]
    fn cache_task_lifecycle_tracks_download_and_upload() {
        let dir = tempdir().unwrap();
        let metadata = metadata(dir.path());

        metadata
            .download_cache_task_started(TASK_ID, 1024, 4096, None)
            .unwrap();
        let task = metadata.get_cache_task(TASK_ID).unwrap().unwrap();
        assert_eq!(task.id, TASK_ID);
        assert_eq!(task.piece_length(), Some(1024));
        assert_eq!(task.content_length(), Some(4096));
        assert!(task.response_header.is_empty());
        assert_eq!(task.uploading_count, 0);
        assert_eq!(task.uploaded_count, 0);
        assert!(task.is_started());
        assert!(metadata.is_cache_task_exists(TASK_ID).unwrap());

        let task = metadata.download_cache_task_failed(TASK_ID).unwrap();
        assert!(task.is_failed());

        let mut response_header = HeaderMap::new();
        response_header.insert("content-type", "text/plain".parse().unwrap());
        let task = metadata
            .download_cache_task_started(TASK_ID, 2048, 4096, Some(response_header))
            .unwrap();
        assert!(!task.is_failed());
        assert_eq!(task.piece_length(), Some(2048));
        assert_eq!(
            task.response_header.get("content-type").map(String::as_str),
            Some("text/plain")
        );

        metadata.download_cache_task_finished(TASK_ID).unwrap();
        let task = metadata.get_cache_task(TASK_ID).unwrap().unwrap();
        assert!(task.is_finished());
        assert!(!task.is_failed());

        metadata.upload_cache_task_started(TASK_ID).unwrap();
        let task = metadata.get_cache_task(TASK_ID).unwrap().unwrap();
        assert_eq!(task.uploading_count, 1);
        assert!(task.is_uploading());

        metadata.upload_cache_task_finished(TASK_ID).unwrap();
        let task = metadata.get_cache_task(TASK_ID).unwrap().unwrap();
        assert_eq!(task.uploading_count, 0);
        assert_eq!(task.uploaded_count, 1);

        let task = metadata.upload_cache_task_started(TASK_ID).unwrap();
        assert_eq!(task.uploading_count, 1);

        let task = metadata.upload_cache_task_failed(TASK_ID).unwrap();
        assert_eq!(task.uploading_count, 0);
        assert_eq!(task.uploaded_count, 1);
        assert_eq!(metadata.get_cache_task(TASK_ID).unwrap(), Some(task));

        metadata
            .download_cache_task_started(OTHER_TASK_ID, 1024, 0, None)
            .unwrap();
        assert_eq!(metadata.get_cache_tasks().unwrap().len(), 2);

        metadata.delete_cache_task(OTHER_TASK_ID).unwrap();
        assert_eq!(metadata.get_cache_task(OTHER_TASK_ID).unwrap(), None);
        assert!(!metadata.is_cache_task_exists(OTHER_TASK_ID).unwrap());
    }

    #[test]
    fn piece_lifecycle_tracks_download_and_deletion() {
        let dir = tempdir().unwrap();
        let metadata = metadata(dir.path());
        let piece_id = metadata.piece_id(TASK_ID, 1);
        assert_eq!(piece_id, format!("{TASK_ID}-1"));

        let result = metadata.download_piece_finished(&piece_id, 0, 1024, "crc32:1", None);
        assert!(matches!(result, Err(Error::PieceNotFound(ref id)) if id == &piece_id));

        let piece = metadata
            .download_piece_started(&piece_id, 1, 1024, 1024)
            .unwrap();
        assert_eq!(piece.number, 1);
        assert_eq!(piece.offset, 1024);
        assert_eq!(piece.length, 1024);
        assert!(piece.is_started());
        assert!(metadata.is_piece_exists(&piece_id).unwrap());

        let piece = metadata
            .download_piece_finished(&piece_id, 0, 1024, "crc32:1", Some("parent-1".to_string()))
            .unwrap();
        assert!(piece.is_finished());
        assert_eq!(piece.offset, 0);
        assert_eq!(piece.length, 1024);
        assert_eq!(piece.digest, "crc32:1");
        assert_eq!(piece.parent_id.as_deref(), Some("parent-1"));
        assert_eq!(metadata.get_piece(&piece_id).unwrap(), Some(piece.clone()));

        let second_piece_id = metadata.piece_id(TASK_ID, 2);
        metadata
            .download_piece_started(&second_piece_id, 2, 2048, 1024)
            .unwrap();
        metadata
            .download_piece_started(&metadata.piece_id(TASK_ID, 3), 3, 3072, 1024)
            .unwrap();
        assert_eq!(metadata.get_pieces(TASK_ID).unwrap().len(), 3);
        assert!(metadata.get_pieces(OTHER_TASK_ID).unwrap().is_empty());

        let pieces = metadata
            .get_pieces_by_ids(&[second_piece_id.as_str(), "missing", piece_id.as_str()])
            .unwrap();
        assert_eq!(pieces[0].as_ref().map(|piece| piece.number), Some(2));
        assert_eq!(pieces[1], None);
        assert_eq!(pieces[2].as_ref(), Some(&piece));

        metadata.delete_piece(&second_piece_id).unwrap();
        assert_eq!(metadata.get_piece(&second_piece_id).unwrap(), None);
        assert_eq!(metadata.get_pieces(TASK_ID).unwrap().len(), 2);

        metadata.delete_pieces(TASK_ID).unwrap();
        assert!(metadata.get_pieces(TASK_ID).unwrap().is_empty());
    }

    #[test]
    fn piece_failures_delete_only_unfinished_pieces() {
        let test_cases: Vec<(
            fn(&Metadata, &str) -> Result<Piece>,
            fn(&Metadata, &str) -> Result<()>,
            fn(Piece, Option<Piece>),
        )> = vec![
            (
                |metadata, id| metadata.download_piece_started(id, 1, 0, 1024),
                Metadata::download_piece_failed,
                |piece, stored| {
                    assert!(!piece.is_finished());
                    assert_eq!(stored, None);
                },
            ),
            (
                |metadata, id| {
                    metadata.download_piece_started(id, 1, 0, 1024)?;
                    metadata.download_piece_finished(id, 0, 1024, "crc32:1", None)
                },
                Metadata::download_piece_failed,
                |piece, stored| {
                    assert!(piece.is_finished());
                    assert_eq!(stored, Some(piece));
                },
            ),
            (
                |metadata, id| metadata.create_persistent_piece(id, 1, 0, 1024, "crc32:1"),
                Metadata::download_piece_failed,
                |piece, stored| {
                    assert!(piece.is_finished());
                    assert_eq!(stored, Some(piece));
                },
            ),
            (
                |metadata, id| metadata.create_persistent_cache_piece(id, 1, 0, 1024, "crc32:1"),
                Metadata::download_piece_failed,
                |piece, stored| {
                    assert!(piece.is_finished());
                    assert_eq!(stored, Some(piece));
                },
            ),
            (
                |metadata, id| metadata.download_piece_started(id, 1, 0, 1024),
                Metadata::wait_for_piece_finished_failed,
                |piece, stored| {
                    assert!(!piece.is_finished());
                    assert_eq!(stored, None);
                },
            ),
            (
                |metadata, id| {
                    metadata.download_piece_started(id, 1, 0, 1024)?;
                    metadata.download_piece_finished(id, 0, 1024, "crc32:1", None)
                },
                Metadata::wait_for_piece_finished_failed,
                |piece, stored| {
                    assert!(piece.is_finished());
                    assert_eq!(stored, Some(piece));
                },
            ),
            (
                |metadata, id| metadata.create_persistent_piece(id, 1, 0, 1024, "crc32:1"),
                Metadata::wait_for_piece_finished_failed,
                |piece, stored| {
                    assert!(piece.is_finished());
                    assert_eq!(stored, Some(piece));
                },
            ),
            (
                |metadata, id| metadata.create_persistent_cache_piece(id, 1, 0, 1024, "crc32:1"),
                Metadata::wait_for_piece_finished_failed,
                |piece, stored| {
                    assert!(piece.is_finished());
                    assert_eq!(stored, Some(piece));
                },
            ),
        ];

        for (setup, fail, expect) in test_cases {
            let dir = tempdir().unwrap();
            let metadata = metadata(dir.path());
            let piece_id = metadata.piece_id(TASK_ID, 1);
            let piece = setup(&metadata, &piece_id).unwrap();
            let result = fail(&metadata, &piece_id);
            assert!(result.is_ok());
            expect(piece, metadata.get_piece(&piece_id).unwrap());
        }
    }

    #[test]
    fn task_by_image_lifecycle_tracks_creation_and_deletion() {
        let dir = tempdir().unwrap();
        let metadata = metadata(dir.path());
        let image_id = "a".repeat(64);
        let other_image_id = "b".repeat(64);

        let task = metadata
            .create_task_by_image(
                &image_id,
                "linux/amd64",
                TASK_ID,
                "docker.io/library/nginx:latest",
            )
            .unwrap();
        assert_eq!(task.image_id, image_id);
        assert_eq!(task.platform, "linux/amd64");
        assert_eq!(task.task_id, TASK_ID);
        assert_eq!(task.reference, "docker.io/library/nginx:latest");
        assert_eq!(
            metadata.get_tasks_by_image(&image_id, None).unwrap(),
            vec![task.clone()]
        );

        let updated_task = metadata
            .create_task_by_image(
                &image_id,
                "linux/amd64",
                TASK_ID,
                "docker.io/library/nginx:latest",
            )
            .unwrap();
        assert_eq!(updated_task.created_at, task.created_at);
        assert!(task.is_expired(Duration::ZERO));
        assert!(!task.is_expired(Duration::from_secs(3600)));

        // The task id of the sha512 digest starts with the task id of the sha256 digest.
        let long_task_id = format!("{TASK_ID}{TASK_ID}");
        for (image_id, platform, task_id) in [
            (&image_id, "linux/arm", TASK_ID),
            (&image_id, "linux/arm64", OTHER_TASK_ID),
            (&other_image_id, "linux/amd64", TASK_ID),
            (&other_image_id, "linux/amd64", long_task_id.as_str()),
        ] {
            metadata
                .create_task_by_image(
                    image_id,
                    platform,
                    task_id,
                    "docker.io/library/nginx:latest",
                )
                .unwrap();
        }
        assert_eq!(
            metadata.get_tasks_by_image(&image_id, None).unwrap().len(),
            3
        );
        assert_eq!(
            metadata
                .get_tasks_by_image(&image_id, Some("linux/arm"))
                .unwrap()
                .len(),
            1
        );
        assert!(metadata
            .get_tasks_by_image(&image_id, Some("linux/s390x"))
            .unwrap()
            .is_empty());
        assert_eq!(metadata.get_images_by_task(TASK_ID).unwrap().len(), 3);
        assert_eq!(metadata.get_images_by_task(&long_task_id).unwrap().len(), 1);
        assert_eq!(metadata.get_all_tasks_by_image().unwrap().len(), 5);

        metadata
            .delete_task_by_image(&image_id, "linux/amd64", TASK_ID)
            .unwrap();
        assert_eq!(
            metadata.get_tasks_by_image(&image_id, None).unwrap().len(),
            2
        );
        assert_eq!(metadata.get_images_by_task(TASK_ID).unwrap().len(), 2);

        metadata.delete_images_by_task(TASK_ID).unwrap();
        assert!(metadata.get_images_by_task(TASK_ID).unwrap().is_empty());
        assert_eq!(
            metadata.get_tasks_by_image(&image_id, None).unwrap().len(),
            1
        );
        assert_eq!(
            metadata
                .get_tasks_by_image(&other_image_id, None)
                .unwrap()
                .len(),
            1
        );
    }
}
