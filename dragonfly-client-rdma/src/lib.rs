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

//! Libfabric verbs transport for Dragonfly peers.
//!
//! [`Session`] owns the native connection. [`SessionWorker`] runs it on a dedicated
//! thread for async callers. Applications define control messages and verify data.

pub mod capability;
pub mod error;
pub mod limits;
pub mod resource;
pub mod session;
#[doc(hidden)]
pub mod timing;
pub mod worker;

#[cfg(all(target_os = "linux", feature = "rdma"))]
mod ffi;

pub use capability::{
    probe, ProbeOptions, ProbeResult, RdmaCapability, ReadCapabilities, UnavailableReason,
};
pub use error::{FabricError, ProbeError, ResourceError, SessionError};
pub use limits::{Limits, ResourceBudget, ResourceUsage};
pub const MAX_TRANSFER_SIZE: usize = 64 * 1024 * 1024;
pub use resource::{CompletionQueue, CqOptions, Domain, Fabric, RdmaResources, ResourceOptions};
pub use session::{
    CompletedRead, ExportBuffer, ExportId, ExportedRegion, Listener, ReadOptions, RemoteRegion,
    Session, SessionOptions,
};
pub use worker::SessionWorker;
