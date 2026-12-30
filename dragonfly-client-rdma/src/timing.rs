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

//! Opt-in wall-clock timings for RDMA diagnosis across async/native boundaries.

use std::time::Instant;
use tracing::Span;

/// Records a completed or interrupted phase on its originating span.
pub struct Stage {
    name: &'static str,
    started: Option<(Instant, Span)>,
    outcome: &'static str,
}

impl Stage {
    pub fn new(name: &'static str) -> Self {
        Self {
            name,
            started: tracing::enabled!(target: "dragonfly_rdma_perf", tracing::Level::DEBUG)
                .then(|| (Instant::now(), Span::current())),
            outcome: "interrupted",
        }
    }

    pub fn finish<T, E>(mut self, result: Result<T, E>) -> Result<T, E> {
        self.outcome = if result.is_ok() { "ok" } else { "error" };
        result
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        if let Some((started, span)) = &self.started {
            tracing::debug!(target: "dragonfly_rdma_perf", parent: span,
                phase = self.name, elapsed_us = started.elapsed().as_micros() as u64,
                outcome = self.outcome);
        }
    }
}
