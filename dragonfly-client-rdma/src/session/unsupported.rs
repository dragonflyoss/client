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
use std::marker::PhantomData;
use std::rc::Rc;

pub struct Listener {
    _not_send_sync: PhantomData<Rc<()>>,
}
pub struct Session {
    _not_send_sync: PhantomData<Rc<()>>,
}
fn unavailable() -> SessionError {
    crate::ResourceError::Unavailable(if cfg!(target_os = "linux") {
        crate::UnavailableReason::FeatureDisabled
    } else {
        crate::UnavailableReason::UnsupportedPlatform
    })
    .into()
}
impl Listener {
    pub fn bind(options: &SessionOptions) -> Result<Self, SessionError> {
        options.validate()?;
        Err(unavailable())
    }
    pub fn bind_with_budget(
        options: &SessionOptions,
        _: crate::ResourceBudget,
    ) -> Result<Self, SessionError> {
        Self::bind(options)
    }
    pub fn accept_with_timeout(&mut self, _: std::time::Duration) -> Result<Session, SessionError> {
        Err(unavailable())
    }
    pub fn accept(&mut self) -> Result<Session, SessionError> {
        Err(unavailable())
    }
    pub fn accept_and_spawn(
        &mut self,
        _: Duration,
        _: impl FnOnce(Session) + Send + 'static,
    ) -> Result<std::thread::JoinHandle<()>, SessionError> {
        Err(unavailable())
    }
    pub fn accept_and_spawn_receiving(
        &mut self,
        timeout: Duration,
        serve: impl FnOnce(Session) + Send + 'static,
    ) -> Result<std::thread::JoinHandle<()>, SessionError> {
        self.accept_and_spawn(timeout, serve)
    }
    pub fn try_close(&mut self) -> Result<(), SessionError> {
        Err(unavailable())
    }
}
impl Session {
    pub fn connect(options: &SessionOptions) -> Result<Self, SessionError> {
        options.validate()?;
        Err(unavailable())
    }
    pub fn connect_with_budget(
        options: &SessionOptions,
        _: crate::ResourceBudget,
    ) -> Result<Self, SessionError> {
        Self::connect(options)
    }
    pub(crate) fn connect_until(
        options: &SessionOptions,
        budget: crate::ResourceBudget,
        _: std::time::Instant,
    ) -> Result<Self, SessionError> {
        Self::connect_with_budget(options, budget)
    }
    pub fn transaction<T>(
        &mut self,
        _: impl FnOnce(&mut Self) -> Result<T, SessionError>,
    ) -> Result<T, SessionError> {
        Err(unavailable())
    }
    pub(crate) fn transaction_until<T>(
        &mut self,
        _: std::time::Instant,
        _: impl FnOnce(&mut Self) -> Result<T, SessionError>,
    ) -> Result<T, SessionError> {
        Err(unavailable())
    }
    pub fn send(&mut self, _: &[u8]) -> Result<(), SessionError> {
        Err(unavailable())
    }
    pub fn exchange(&mut self, _: &[u8]) -> Result<Vec<u8>, SessionError> {
        Err(unavailable())
    }
    pub fn receive(&mut self) -> Result<Vec<u8>, SessionError> {
        Err(unavailable())
    }
    pub fn receive_idle(
        &mut self,
        _: Duration,
        _: impl Fn() -> bool,
    ) -> Result<Vec<u8>, SessionError> {
        Err(unavailable())
    }
    pub fn export(&mut self, _: Vec<u8>) -> Result<RemoteRegion, SessionError> {
        Err(unavailable())
    }
    pub fn reserve_export(&mut self, _: usize) -> Result<ExportBuffer, SessionError> {
        Err(unavailable())
    }
    pub fn export_buffer(&mut self, _: ExportBuffer) -> Result<ExportedRegion, SessionError> {
        Err(unavailable())
    }
    pub fn export_tracked(&mut self, _: Vec<u8>) -> Result<ExportedRegion, SessionError> {
        Err(unavailable())
    }
    pub fn resource_usage(&self) -> Result<crate::ResourceUsage, SessionError> {
        Err(unavailable())
    }
    pub fn read(&mut self, _: RemoteRegion) -> Result<Vec<u8>, SessionError> {
        Err(unavailable())
    }
    pub fn read_with<T>(
        &mut self,
        _: RemoteRegion,
        _: impl FnOnce(&[u8]) -> Result<T, SessionError>,
    ) -> Result<T, SessionError> {
        Err(unavailable())
    }
    pub fn read_lease(&mut self, _: RemoteRegion) -> Result<CompletedRead, SessionError> {
        Err(unavailable())
    }
    pub fn read_lease_segmented(
        &mut self,
        _: RemoteRegion,
        _: std::num::NonZeroUsize,
    ) -> Result<CompletedRead, SessionError> {
        Err(unavailable())
    }
    pub fn clear_read_pool(&mut self) -> Result<(), SessionError> {
        Err(unavailable())
    }
    pub fn read_many_with(
        &mut self,
        _: &[RemoteRegion],
        _: ReadOptions,
        _: impl FnMut(usize, CompletedRead) -> Result<(), SessionError>,
    ) -> Result<(), SessionError> {
        Err(unavailable())
    }
    pub fn try_close(&mut self) -> Result<(), SessionError> {
        Err(unavailable())
    }
}
