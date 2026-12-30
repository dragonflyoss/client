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

#[cfg(not(all(target_os = "linux", feature = "rdma")))]
use super::unavailable;
#[cfg(all(target_os = "linux", feature = "rdma"))]
use super::{
    handle::{self, Handle},
    CqOptions, Domain,
};
use crate::ResourceError;
#[cfg(all(target_os = "linux", feature = "rdma"))]
use std::sync::Arc;

#[cfg(all(target_os = "linux", feature = "rdma"))]
pub(crate) mod operation {
    use crate::error::check_diagnostic;
    use crate::ffi::raw::*;
    use crate::resource::memory::RegisteredBuffer;
    use crate::{CompletionQueue, SessionError};
    use std::ffi::c_void;
    use std::ptr::NonNull;

    #[derive(Clone, Copy)]
    pub(crate) enum Kind {
        Send = 0,
        Receive = 1,
        Read = 2,
    }

    impl Kind {
        pub(crate) fn name(self) -> &'static str {
            match self {
                Self::Send => "send",
                Self::Receive => "receive",
                Self::Read => "read",
            }
        }
    }

    // The provider may write to fi_context. Allocate it in C for the correct
    // layout and retain it through completion or endpoint close.
    pub(crate) struct Context(NonNull<c_void>);
    impl Context {
        pub(crate) fn new() -> Result<Self, SessionError> {
            NonNull::new(unsafe { d7y_rdma_context_alloc() })
                .map(Self)
                .ok_or_else(|| {
                    crate::ResourceError::Allocation {
                        resource: "operation context",
                    }
                    .into()
                })
        }
        pub(crate) fn pointer(&self) -> *mut c_void {
            self.0.as_ptr()
        }
    }
    impl Drop for Context {
        fn drop(&mut self) {
            // SAFETY: this owns the shim allocation. Pending I/O keeps the
            // context alive until the provider no longer uses it.
            unsafe { d7y_rdma_context_free(self.0.as_ptr()) };
        }
    }

    pub(crate) struct PendingOperation {
        pub(crate) buffer: RegisteredBuffer,
        pub(crate) context: Context,
        pub(crate) kind: Kind,
    }

    pub(crate) use crate::ffi::raw::RawCompletion as Completion;
    pub(crate) const CQ_BATCH_SIZE: usize = 16;

    impl CompletionQueue {
        pub(crate) fn poll_many(&self, entries: &mut [Completion]) -> Result<usize, SessionError> {
            if entries.is_empty() || entries.len() > 32 {
                return Err(SessionError::InvalidOptions(
                    "CQ batch must contain 1..=32 entries",
                ));
            }
            let mut provider_error = 0;
            let mut diagnostic = [0; 512];
            // SAFETY: entries is caller-owned writable C-layout storage. The
            // shim copies provider diagnostics before another queue read.
            let code = unsafe {
                d7y_rdma_cq_poll_many(
                    self.inner.as_ptr()?,
                    entries.as_mut_ptr(),
                    entries.len(),
                    &mut provider_error,
                    diagnostic.as_mut_ptr(),
                    diagnostic.len(),
                )
            };
            check_diagnostic("fi_cq_read/readerr", code, provider_error, &diagnostic)?;
            let count = code as usize;
            if count > entries.len() {
                return Err(SessionError::Protocol("CQ batch exceeds capacity"));
            }
            Ok(count)
        }
        pub(crate) fn poll(&self) -> Result<Option<Completion>, SessionError> {
            let mut entry = Completion::default();
            let count = self.poll_many(std::slice::from_mut(&mut entry))?;
            Ok((count == 1).then_some(entry))
        }
    }
}

/// An owned completion queue. Native polling remains private to the transport.
pub struct CompletionQueue {
    #[cfg(all(target_os = "linux", feature = "rdma"))]
    pub(crate) inner: handle::OwnedHandle,
    #[cfg(not(all(target_os = "linux", feature = "rdma")))]
    _not_send_sync: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl CompletionQueue {
    /// Reports native close failures and retains ownership for retry.
    pub fn try_close(&mut self) -> Result<(), ResourceError> {
        #[cfg(all(target_os = "linux", feature = "rdma"))]
        {
            handle::try_close(&mut self.inner)
        }
        #[cfg(not(all(target_os = "linux", feature = "rdma")))]
        {
            Err(unavailable())
        }
    }
}

#[cfg(all(target_os = "linux", feature = "rdma"))]
pub(super) fn open_cq(
    domain: &Domain,
    options: CqOptions,
) -> Result<CompletionQueue, ResourceError> {
    let raw = domain.inner.as_ptr()?;
    let api = domain.inner.api;
    let inner = Handle::create(
        Some(Arc::clone(&domain.inner)),
        None,
        api,
        "CQ",
        "fi_cq_open",
        |result| {
            // SAFETY: domain is live and retained by the resulting completion queue.
            unsafe { (api.cq_open)(raw, options.size, result) }
        },
    )?;
    Ok(CompletionQueue { inner })
}
