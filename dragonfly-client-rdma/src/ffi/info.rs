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

use super::raw::*;
use crate::{
    ProbeError, ProbeOptions, ProbeResult, RdmaCapability, ReadCapabilities, ResourceError,
    UnavailableReason,
};
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::ptr;

/// Owns the entire fi_info list, including when conversion exits early.
struct InfoList(*mut c_void);

impl Drop for InfoList {
    fn drop(&mut self) {
        // SAFETY: the shim returned this list and accepts NULL; only this guard frees it.
        unsafe { d7y_rdma_free_info(self.0) };
    }
}

fn libfabric_error(operation: &'static str, code: c_int) -> ProbeError {
    crate::error::fabric_error(operation, code).into()
}

pub(crate) fn error_message(code: c_int) -> String {
    // SAFETY: fi_strerror returns a library-owned NUL-terminated static string.
    unsafe {
        let message = d7y_rdma_error_string(code);
        if message.is_null() {
            "unknown libfabric error".to_owned()
        } else {
            CStr::from_ptr(message).to_string_lossy().into_owned()
        }
    }
}

/// Copies a nullable string from the shim.
///
/// # Safety
/// A non-null pointer must reference a readable NUL-terminated string for the
/// duration of this call.
unsafe fn copy_string(value: *const c_char) -> Option<String> {
    if value.is_null() {
        None
    } else {
        // SAFETY: caller guarantees a live NUL-terminated string from the shim.
        Some(
            unsafe { CStr::from_ptr(value) }
                .to_string_lossy()
                .into_owned(),
        )
    }
}

fn query(options: &ProbeOptions) -> Result<InfoList, ProbeError> {
    let to_c_string = |field, value: &str| {
        CString::new(value).map_err(|_| ProbeError::InvalidOptions {
            field,
            reason: "must contain no NUL",
        })
    };
    let provider = to_c_string("provider", &options.provider)?;
    let domain = options
        .domain
        .as_deref()
        .map(|domain| to_c_string("domain", domain))
        .transpose()?;
    let mut head = ptr::null_mut();
    // SAFETY: strings and the output pointer remain valid throughout the synchronous call.
    let code = unsafe {
        d7y_rdma_probe(
            provider.as_ptr(),
            domain
                .as_ref()
                .map_or(ptr::null(), |domain| domain.as_ptr()),
            &mut head,
        )
    };
    let list = InfoList(head);
    if code != 0 {
        return Err(libfabric_error("fi_getinfo", code));
    }

    Ok(list)
}

fn visit_candidates(
    options: &ProbeOptions,
    mut visit: impl FnMut(*const c_void, RdmaCapability) -> Result<(), ProbeError>,
) -> Result<(), ProbeError> {
    let list = query(options)?;
    let mut cursor = list.0;
    while !cursor.is_null() {
        let mut raw = RawInfo::default();
        // SAFETY: cursor points into the live list; raw matches the shim's C layout.
        let code = unsafe { d7y_rdma_get_info(cursor, &mut raw) };
        if code != 0 {
            return Err(libfabric_error("decode fi_info", code));
        }
        let entry = cursor;
        // SAFETY: cursor points into the list owned by the guard.
        cursor = unsafe { d7y_rdma_next_info(cursor) };

        // SAFETY: non-null fields point to NUL-terminated strings in the live list.
        let (provider, domain, device) = unsafe {
            (
                copy_string(raw.provider),
                copy_string(raw.domain),
                copy_string(raw.device),
            )
        };
        let provider = provider
            .filter(|value| !value.is_empty())
            .ok_or(ProbeError::InvalidResult("missing provider name"))?;
        let domain = domain
            .filter(|value| !value.is_empty())
            .ok_or(ProbeError::InvalidResult("missing domain name"))?;
        // Providers may return extra interfaces despite domain hints. Enforce selection here.
        if !provider.split(';').any(|name| name == options.provider)
            || options
                .domain
                .as_deref()
                .is_some_and(|requested| domain != requested)
        {
            continue;
        }
        let capabilities = ReadCapabilities {
            messaging: raw.messaging != 0,
            rma: raw.rma != 0,
            read: raw.read != 0,
            remote_read: raw.remote_read != 0,
            remote_communication: raw.remote_communication != 0,
        };
        if !capabilities.is_supported() {
            return Err(ProbeError::InvalidResult(
                "provider returned an interface without all requested capabilities",
            ));
        }

        visit(
            entry,
            RdmaCapability {
                provider,
                domain,
                device: device.filter(|value| !value.is_empty()),
                capabilities,
                raw_capabilities: raw.capabilities,
                mode: raw.mode,
                mr_mode: raw.mr_mode,
                protocol: raw.protocol,
                protocol_version: raw.protocol_version,
                threading: raw.threading,
                control_progress: raw.control_progress,
                data_progress: raw.data_progress,
            },
        )?;
    }
    Ok(())
}

pub(crate) fn probe(options: &ProbeOptions) -> Result<ProbeResult, ProbeError> {
    let mut candidates = Vec::new();
    visit_candidates(options, |_, candidate| {
        candidates.push(candidate);
        Ok(())
    })?;
    if candidates.is_empty() {
        Ok(ProbeResult::Unavailable(
            UnavailableReason::NoMatchingInterface,
        ))
    } else {
        Ok(ProbeResult::Available(candidates))
    }
}

/// Owns native query or connection-request info, including addresses and CM handles.
pub(crate) struct SelectedInfo {
    list: InfoList,
}

impl SelectedInfo {
    pub(crate) fn duplicate(&self) -> Result<Self, ResourceError> {
        // SAFETY: self keeps the input live for the duplication call.
        let raw = unsafe { d7y_rdma_dup_info(self.as_ptr()) };
        if raw.is_null() {
            return Err(ResourceError::Allocation {
                resource: "fi_info",
            });
        }
        Ok(unsafe { Self::from_raw(raw) })
    }
    /// # Safety
    /// `raw` must be a non-null, uniquely owned `fi_info` allocation that can
    /// be freed with `fi_freeinfo`. Do not pass a borrowed entry from a live list.
    pub(crate) unsafe fn from_raw(raw: *mut c_void) -> Self {
        Self {
            list: InfoList(raw),
        }
    }
    pub(crate) fn as_ptr(&self) -> *const c_void {
        self.list.0
    }
}

pub(crate) fn select_candidate(candidate: &RdmaCapability) -> Result<SelectedInfo, ResourceError> {
    let options = ProbeOptions {
        provider: candidate.provider.clone(),
        domain: Some(candidate.domain.clone()),
    };
    let mut selected = None;
    visit_candidates(&options, |entry, actual| {
        if selected.is_none() && actual == *candidate {
            // SAFETY: entry belongs to the live query list. fi_dupinfo deep-copies one entry.
            let copy = unsafe { d7y_rdma_dup_info(entry) };
            if copy.is_null() {
                return Err(ProbeError::InvalidResult(
                    "fi_dupinfo failed to allocate candidate",
                ));
            }
            selected = Some(SelectedInfo {
                list: InfoList(copy),
            });
        }
        Ok(())
    })?;
    selected.ok_or(ResourceError::CandidateUnavailable)
}

pub(crate) fn query_session(
    options: &crate::SessionOptions,
    source: bool,
) -> Result<SelectedInfo, crate::SessionError> {
    let provider = CString::new(options.provider.as_str())
        .map_err(|_| crate::SessionError::InvalidOptions("NUL in provider"))?;
    let domain = options
        .domain
        .as_deref()
        .map(CString::new)
        .transpose()
        .map_err(|_| crate::SessionError::InvalidOptions("NUL in domain"))?;
    let node = CString::new(options.node.as_str())
        .map_err(|_| crate::SessionError::InvalidOptions("NUL in node"))?;
    let service = CString::new(options.port.to_string())
        .map_err(|_| crate::SessionError::InvalidOptions("invalid port encoding"))?;
    let mut result = ptr::null_mut();
    // SAFETY: inputs and output storage live for the synchronous query.
    let code = unsafe {
        d7y_rdma_session_query(
            provider.as_ptr(),
            domain.as_ref().map_or(ptr::null(), |v| v.as_ptr()),
            node.as_ptr(),
            service.as_ptr(),
            i32::from(source),
            &mut result,
        )
    };
    // Adopt even a partial native result so failures cannot leak query memory.
    let info = (!result.is_null()).then(|| unsafe { SelectedInfo::from_raw(result) });
    crate::error::check("fi_getinfo(session)", code)?;
    info.ok_or(crate::SessionError::Protocol(
        "query returned no connection info",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn software_provider_query_copies_metadata_before_freeing_the_list() {
        let ProbeResult::Available(candidates) = probe(&ProbeOptions {
            provider: "tcp".to_owned(),
            domain: None,
        })
        .unwrap() else {
            panic!("libfabric TCP provider is required for the hardware-independent FFI test");
        };
        assert!(!candidates.is_empty());
        for candidate in candidates {
            assert_eq!(candidate.provider, "tcp");
            assert!(!candidate.domain.is_empty());
            assert!(candidate.capabilities.is_supported());
        }
    }

    #[test]
    fn missing_provider_is_an_unavailable_result() {
        assert_eq!(
            probe(&ProbeOptions {
                provider: "dragonfly-nonexistent-provider".to_owned(),
                domain: None,
            })
            .unwrap(),
            ProbeResult::Unavailable(UnavailableReason::NoMatchingInterface)
        );
    }

    #[test]
    fn domain_selection_is_enforced_when_the_provider_ignores_hints() {
        assert_eq!(
            probe(&ProbeOptions {
                provider: "tcp".to_owned(),
                domain: Some("dragonfly-nonexistent-rdma-domain".to_owned()),
            })
            .unwrap(),
            ProbeResult::Unavailable(UnavailableReason::NoMatchingInterface)
        );
    }
}
