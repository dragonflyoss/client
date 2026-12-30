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

use dragonfly_client_config::{NAME, SERVICE_NAME};
use dragonfly_client_rdma::ResourceBudget;
use prometheus::{
    core::{Collector, Desc},
    proto::MetricFamily,
    Histogram, HistogramOpts, HistogramVec, IntGaugeVec, Opts,
};

use std::{sync::LazyLock, time::Duration};

static DOWNLOAD_PHASE: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "rdma_download_phase_seconds",
            "RDMA download stage duration.",
        )
        .namespace(SERVICE_NAME)
        .subsystem(NAME)
        .buckets(vec![
            0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 2.5, 5.0,
        ]),
        &["phase", "outcome"],
    )
    .expect("RDMA phase metric is valid")
});

static READ_OPERATIONS: LazyLock<Histogram> = LazyLock::new(|| {
    Histogram::with_opts(
        HistogramOpts::new(
            "rdma_read_operations",
            "Completed native Reads per successful logical Read.",
        )
        .namespace(SERVICE_NAME)
        .subsystem(NAME)
        .buckets(vec![1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 256.0]),
    )
    .expect("RDMA Read metric is valid")
});

#[derive(Clone, Copy)]
pub enum RdmaPhase {
    Admission,
    Checkout,
    Connect,
    Transfer,
}

#[derive(Clone, Copy)]
pub enum RdmaOutcome {
    Success,
    Failure,
    Timeout,
    Cancelled,
}

pub fn observe_rdma_phase(phase: RdmaPhase, outcome: RdmaOutcome, elapsed: Duration) {
    let phase = match phase {
        RdmaPhase::Admission => "admission",
        RdmaPhase::Checkout => "checkout",
        RdmaPhase::Connect => "connect",
        RdmaPhase::Transfer => "transfer",
    };
    let outcome = match outcome {
        RdmaOutcome::Success => "success",
        RdmaOutcome::Failure => "failure",
        RdmaOutcome::Timeout => "timeout",
        RdmaOutcome::Cancelled => "cancelled",
    };
    DOWNLOAD_PHASE
        .with_label_values(&[phase, outcome])
        .observe(elapsed.as_secs_f64());
}

pub fn observe_rdma_read_operations(count: u64) {
    READ_OPERATIONS.observe(count as f64);
}

struct RdmaResources {
    budgets: Vec<(&'static str, ResourceBudget)>,
    gauges: [IntGaugeVec; 5],
}

impl Collector for RdmaResources {
    fn desc(&self) -> Vec<&Desc> {
        self.gauges.iter().flat_map(Collector::desc).collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        for (direction, budget) in &self.budgets {
            let usage = budget.usage();
            let values = [
                usage.sessions,
                usage.registered_bytes,
                usage.registered_regions,
                usage.cached_export_bytes,
                usage.cleanup_failures,
            ];
            for (gauge, value) in self.gauges.iter().zip(values) {
                gauge.with_label_values(&[direction]).set(value as i64);
            }
        }
        self.gauges.iter().flat_map(Collector::collect).collect()
    }
}

/// Registers RDMA resource usage snapshots for collection during Prometheus scrapes.
pub fn register_rdma_resources(
    download: Option<ResourceBudget>,
    upload: Option<ResourceBudget>,
) -> prometheus::Result<()> {
    let budgets: Vec<_> = [("download", download), ("upload", upload)]
        .into_iter()
        .filter_map(|(direction, budget)| budget.map(|budget| (direction, budget)))
        .collect();
    if budgets.is_empty() {
        return Ok(());
    }
    super::REGISTRY.register(Box::new(DOWNLOAD_PHASE.clone()))?;
    super::REGISTRY.register(Box::new(READ_OPERATIONS.clone()))?;

    let gauge = |name, description| {
        IntGaugeVec::new(
            Opts::new(name, description)
                .namespace(SERVICE_NAME)
                .subsystem(NAME),
            &["direction"],
        )
    };
    super::REGISTRY.register(Box::new(RdmaResources {
        budgets,
        gauges: [
            gauge("rdma_sessions", "Live RDMA sessions.")?,
            gauge(
                "rdma_registered_bytes",
                "Bytes reserved for RDMA or held by registered buffers.",
            )?,
            gauge(
                "rdma_registered_regions",
                "RDMA memory regions under the resource budget.",
            )?,
            gauge(
                "rdma_cached_export_bytes",
                "Bytes in the deregistered RDMA export cache.",
            )?,
            gauge(
                "rdma_cleanup_failures",
                "Unrecoverable RDMA cleanup failures since startup.",
            )?,
        ],
    }))
}
