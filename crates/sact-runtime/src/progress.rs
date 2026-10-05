//! Optional, best-effort progress.
//!
//! Progress is informational. It never decides whether an operation succeeded,
//! it never blocks the work that produced it, and it is safe to drop. Audit is
//! the opposite: authorization decisions and final outcomes are mandatory and
//! belong to a different port.
//!
//! Two things bound what a caller can see. The caller asks for a
//! [`ProgressDetail`]; the deployment configuration sets a ceiling. The
//! effective detail is the lesser of the two, so a caller can never talk a
//! deployment into emitting more than its operator allowed.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use uuid::Uuid;

use crate::{request::RequestId, service::ServiceIdentity};

pub const PROGRESS_SCHEMA_VERSION: u32 = 1;

/// How much a caller may be told about an operation in flight.
///
/// Ordering is meaningful: `Disabled < Lifecycle < Detailed`, which is what
/// makes the configured ceiling a simple `min`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProgressDetail {
    /// Nothing is emitted. This is the default everywhere.
    #[default]
    Disabled,
    /// Coarse stage transitions, no counters.
    Lifecycle,
    /// Stage transitions plus bounded byte or row counters.
    Detailed,
}

impl ProgressDetail {
    /// The detail a request actually gets: what it asked for, capped by what
    /// the deployment permits.
    pub fn clamp_to(self, ceiling: Self) -> Self {
        self.min(ceiling)
    }

    pub fn permits_counters(self) -> bool {
        self == Self::Detailed
    }
}

/// The `progress` block of a service configuration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProgressSettings {
    #[serde(default)]
    pub maximum_detail: ProgressDetail,
}

/// Coarse stages shared by readers and writers. A service uses the subset that
/// applies to it; a consumer such as Snoop or Vux can render all of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProgressStage {
    Accepted,
    Preparing,
    Uploading,
    Reading,
    Verifying,
    Writing,
    Materializing,
    Committing,
    Retrying,
    Complete,
    Aborted,
    Failed,
}

impl ProgressStage {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Complete | Self::Aborted | Self::Failed)
    }
}

/// How far along an operation is. Counters only ever reach a caller when the
/// effective detail is `Detailed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProgressCounters {
    pub completed_units: u64,
    pub total_units: Option<u64>,
    pub unit: ProgressUnit,
}

impl ProgressCounters {
    pub fn bytes(completed_units: u64, total_units: Option<u64>) -> Self {
        Self {
            completed_units,
            total_units,
            unit: ProgressUnit::Bytes,
        }
    }

    pub fn rows(completed_units: u64, total_units: Option<u64>) -> Self {
        Self {
            completed_units,
            total_units,
            unit: ProgressUnit::Rows,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProgressUnit {
    Bytes,
    Rows,
    Parts,
    Operations,
}

/// One progress observation.
///
/// It carries identifiers and counters only. Filenames, object keys, document
/// contents, URLs, and credentials are deliberately absent: this event may be
/// fanned out to consumers with weaker authorization than the original caller.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProgressEvent {
    pub schema_version: u32,
    pub event_id: Uuid,
    pub operation_id: Uuid,
    pub request_id: RequestId,
    pub deployment_id: Uuid,
    pub service_id: String,
    pub stage: ProgressStage,
    /// Stable, public error code only; never a backend error or source value.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_units: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_units: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unit: Option<ProgressUnit>,
    pub occurred_at: DateTime<Utc>,
}

impl ProgressEvent {
    /// Drops the counters, turning a detailed event into a lifecycle one.
    fn into_lifecycle(mut self) -> Self {
        self.completed_units = None;
        self.total_units = None;
        self.unit = None;
        self
    }
}

/// Where progress events go. Implementations must not block for long and must
/// never return an error that could be mistaken for the operation failing.
#[async_trait]
pub trait ProgressSink: Send + Sync + std::fmt::Debug {
    async fn report(&self, event: ProgressEvent);
}

/// The default sink. Progress is disabled until a deployment says otherwise.
#[derive(Debug, Default)]
pub struct NoopProgressSink;

#[async_trait]
impl ProgressSink for NoopProgressSink {
    async fn report(&self, _event: ProgressEvent) {}
}

/// A sink that records everything, for tests and local inspection.
#[derive(Debug, Default)]
pub struct RecordingProgressSink {
    events: AsyncMutex<Vec<ProgressEvent>>,
}

impl RecordingProgressSink {
    pub async fn events(&self) -> Vec<ProgressEvent> {
        self.events.lock().await.clone()
    }
}

#[async_trait]
impl ProgressSink for RecordingProgressSink {
    async fn report(&self, event: ProgressEvent) {
        self.events.lock().await.push(event);
    }
}

/// How many events may be queued before new ones are dropped.
const QUEUE_CAPACITY: usize = 1024;
/// Shortest gap between two non-terminal detailed events for one operation.
const MINIMUM_COUNTER_INTERVAL: Duration = Duration::from_millis(250);
/// Ceiling on the per-operation rate-limit table before it is cleared wholesale.
const RATE_LIMIT_TABLE_CAPACITY: usize = 4096;

/// Publishes progress without ever being able to fail the work that produced it.
///
/// Emission is a non-blocking `try_send` onto a bounded queue drained by a
/// background task. A full queue drops the event and bumps a counter; a slow or
/// broken sink therefore costs throughput in the reporter, never correctness in
/// the caller.
#[derive(Debug)]
pub struct ProgressReporter {
    identity: ServiceIdentity,
    ceiling: ProgressDetail,
    /// Taken during `flush` so the queue closes and the worker drains.
    sender: Mutex<Option<mpsc::Sender<ProgressEvent>>>,
    dropped: Arc<AtomicU64>,
    last_counter_emit: Mutex<HashMap<Uuid, tokio::time::Instant>>,
    worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl ProgressReporter {
    /// Builds a reporter whose ceiling is the deployment's configured maximum.
    ///
    /// A ceiling of `Disabled` skips the queue and background task entirely.
    pub fn new(
        identity: ServiceIdentity,
        ceiling: ProgressDetail,
        sink: Arc<dyn ProgressSink>,
    ) -> Self {
        if ceiling == ProgressDetail::Disabled {
            return Self::disabled(identity);
        }

        let (sender, mut receiver) = mpsc::channel(QUEUE_CAPACITY);
        let worker = tokio::spawn(async move {
            while let Some(event) = receiver.recv().await {
                sink.report(event).await;
            }
        });

        Self {
            identity,
            ceiling,
            sender: Mutex::new(Some(sender)),
            dropped: Arc::new(AtomicU64::new(0)),
            last_counter_emit: Mutex::new(HashMap::new()),
            worker: Mutex::new(Some(worker)),
        }
    }

    pub fn disabled(identity: ServiceIdentity) -> Self {
        Self {
            identity,
            ceiling: ProgressDetail::Disabled,
            sender: Mutex::new(None),
            dropped: Arc::new(AtomicU64::new(0)),
            last_counter_emit: Mutex::new(HashMap::new()),
            worker: Mutex::new(None),
        }
    }

    pub fn ceiling(&self) -> ProgressDetail {
        self.ceiling
    }

    /// What a caller asking for `requested` will actually receive.
    pub fn effective_detail(&self, requested: ProgressDetail) -> ProgressDetail {
        requested.clamp_to(self.ceiling)
    }

    /// Events discarded because the queue was full or the rate limit applied.
    pub fn dropped_events(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Emits a stage transition.
    pub fn lifecycle(
        &self,
        detail: ProgressDetail,
        request_id: RequestId,
        operation_id: Uuid,
        stage: ProgressStage,
    ) {
        self.emit(detail, request_id, operation_id, stage, None, None);
    }

    /// Emits a stage transition with counters. The counters are stripped, not
    /// the event, when the effective detail is only `Lifecycle`.
    pub fn detailed(
        &self,
        detail: ProgressDetail,
        request_id: RequestId,
        operation_id: Uuid,
        stage: ProgressStage,
        counters: ProgressCounters,
    ) {
        self.emit(
            detail,
            request_id,
            operation_id,
            stage,
            Some(counters),
            None,
        );
    }

    /// Reports a terminal failure with a safe, stable public code.
    pub fn failed(
        &self,
        detail: ProgressDetail,
        request_id: RequestId,
        operation_id: Uuid,
        code: &str,
    ) {
        self.emit(
            detail,
            request_id,
            operation_id,
            ProgressStage::Failed,
            None,
            Some(code),
        );
    }

    fn emit(
        &self,
        detail: ProgressDetail,
        request_id: RequestId,
        operation_id: Uuid,
        stage: ProgressStage,
        counters: Option<ProgressCounters>,
        code: Option<&str>,
    ) {
        let effective = self.effective_detail(detail);
        if effective == ProgressDetail::Disabled {
            return;
        }
        let sender = {
            let guard = self.sender.lock().expect("progress queue mutex poisoned");
            match guard.as_ref() {
                Some(sender) => sender.clone(),
                None => return,
            }
        };

        let counters = counters.filter(|_| effective.permits_counters());
        if counters.is_some() && !self.allow_counter_event(operation_id, stage) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if stage.is_terminal() {
            self.last_counter_emit
                .lock()
                .expect("progress rate-limit mutex poisoned")
                .remove(&operation_id);
        }

        let event = ProgressEvent {
            schema_version: PROGRESS_SCHEMA_VERSION,
            event_id: Uuid::now_v7(),
            operation_id,
            request_id,
            deployment_id: self.identity.deployment_id,
            service_id: self.identity.service_id.clone(),
            stage,
            code: code.map(str::to_owned),
            completed_units: counters.map(|counters| counters.completed_units),
            total_units: counters.and_then(|counters| counters.total_units),
            unit: counters.map(|counters| counters.unit),
            occurred_at: Utc::now(),
        };
        let event = if effective.permits_counters() {
            event
        } else {
            event.into_lifecycle()
        };

        // Never await capacity: a saturated queue must cost an event, not the
        // latency of the operation being reported on.
        if sender.try_send(event).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Rate-limits mid-flight counter events per operation. Terminal stages are
    /// always allowed through so a final state is not lost to the limiter.
    fn allow_counter_event(&self, operation_id: Uuid, stage: ProgressStage) -> bool {
        if stage.is_terminal() {
            return true;
        }
        let now = tokio::time::Instant::now();
        let mut table = self
            .last_counter_emit
            .lock()
            .expect("progress rate-limit mutex poisoned");
        if table.len() > RATE_LIMIT_TABLE_CAPACITY {
            table.clear();
        }
        match table.get(&operation_id) {
            Some(last) if now.duration_since(*last) < MINIMUM_COUNTER_INTERVAL => false,
            _ => {
                table.insert(operation_id, now);
                true
            }
        }
    }

    /// Drains queued events during shutdown, giving up at `deadline`.
    ///
    /// Returns false when the deadline was reached first. Progress is best
    /// effort, so an undrained queue is logged and then abandoned.
    pub async fn flush(&self, deadline: Duration) -> bool {
        // Dropping the only sender closes the queue so the worker finishes its
        // backlog and exits. Emissions after this point are silently ignored,
        // which is the correct behavior for a service that is shutting down.
        let worker = {
            let mut sender = self.sender.lock().expect("progress queue mutex poisoned");
            let mut worker = self.worker.lock().expect("progress worker mutex poisoned");
            sender.take();
            worker.take()
        };
        let Some(worker) = worker else {
            return true;
        };
        match tokio::time::timeout(deadline, worker).await {
            Ok(_) => true,
            Err(_) => {
                worker_abandoned();
                false
            }
        }
    }
}

fn worker_abandoned() {
    tracing::warn!("progress queue did not drain before its flush deadline; events were dropped");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity() -> ServiceIdentity {
        ServiceIdentity {
            deployment_id: Uuid::nil(),
            service_id: "vwriter".into(),
        }
    }

    #[test]
    fn a_caller_cannot_exceed_the_configured_ceiling() {
        assert_eq!(
            ProgressDetail::Detailed.clamp_to(ProgressDetail::Lifecycle),
            ProgressDetail::Lifecycle
        );
        assert_eq!(
            ProgressDetail::Detailed.clamp_to(ProgressDetail::Disabled),
            ProgressDetail::Disabled
        );
        assert_eq!(
            ProgressDetail::Lifecycle.clamp_to(ProgressDetail::Detailed),
            ProgressDetail::Lifecycle
        );
    }

    #[test]
    fn progress_defaults_to_disabled() {
        assert_eq!(ProgressDetail::default(), ProgressDetail::Disabled);
        assert_eq!(
            ProgressSettings::default().maximum_detail,
            ProgressDetail::Disabled
        );
        let settings: ProgressSettings = serde_json::from_str("{}").unwrap();
        assert_eq!(settings.maximum_detail, ProgressDetail::Disabled);
    }

    #[tokio::test]
    async fn a_disabled_deployment_emits_nothing() {
        let sink = Arc::new(RecordingProgressSink::default());
        let reporter = ProgressReporter::new(identity(), ProgressDetail::Disabled, sink.clone());

        reporter.lifecycle(
            ProgressDetail::Detailed,
            RequestId::new(),
            Uuid::now_v7(),
            ProgressStage::Accepted,
        );

        assert!(reporter.flush(Duration::from_secs(1)).await);
        assert!(sink.events().await.is_empty());
    }

    #[tokio::test]
    async fn a_lifecycle_ceiling_strips_counters_but_keeps_the_stage() {
        let sink = Arc::new(RecordingProgressSink::default());
        let reporter = ProgressReporter::new(identity(), ProgressDetail::Lifecycle, sink.clone());

        reporter.detailed(
            ProgressDetail::Detailed,
            RequestId::new(),
            Uuid::now_v7(),
            ProgressStage::Uploading,
            ProgressCounters::bytes(50_331_648, Some(104_857_600)),
        );

        assert!(reporter.flush(Duration::from_secs(5)).await);
        let events = sink.events().await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].stage, ProgressStage::Uploading);
        assert!(events[0].completed_units.is_none());
        assert!(events[0].unit.is_none());
    }

    #[tokio::test]
    async fn counter_events_are_rate_limited_but_terminal_stages_are_not() {
        let sink = Arc::new(RecordingProgressSink::default());
        let reporter = ProgressReporter::new(identity(), ProgressDetail::Detailed, sink.clone());
        let operation_id = Uuid::now_v7();
        let request_id = RequestId::new();

        for completed in 0..20_u64 {
            reporter.detailed(
                ProgressDetail::Detailed,
                request_id,
                operation_id,
                ProgressStage::Uploading,
                ProgressCounters::bytes(completed, Some(20)),
            );
        }
        reporter.detailed(
            ProgressDetail::Detailed,
            request_id,
            operation_id,
            ProgressStage::Complete,
            ProgressCounters::bytes(20, Some(20)),
        );

        assert!(reporter.flush(Duration::from_secs(5)).await);
        let events = sink.events().await;
        assert!(
            events.len() < 20,
            "expected rate limiting, got {}",
            events.len()
        );
        assert!(reporter.dropped_events() > 0);
        assert_eq!(events.last().unwrap().stage, ProgressStage::Complete);
    }

    #[tokio::test]
    async fn a_hostile_sink_cannot_fail_or_stall_the_caller() {
        #[derive(Debug)]
        struct WedgedSink;

        #[async_trait]
        impl ProgressSink for WedgedSink {
            async fn report(&self, _event: ProgressEvent) {
                tokio::time::sleep(Duration::from_secs(3600)).await;
            }
        }

        let reporter =
            ProgressReporter::new(identity(), ProgressDetail::Lifecycle, Arc::new(WedgedSink));

        // Far more events than the queue can hold: emission must still return
        // promptly and report success to the caller.
        let emit = async {
            for _ in 0..(QUEUE_CAPACITY * 4) {
                tokio::task::yield_now().await;
                reporter.lifecycle(
                    ProgressDetail::Lifecycle,
                    RequestId::new(),
                    Uuid::now_v7(),
                    ProgressStage::Accepted,
                );
            }
        };
        tokio::time::timeout(Duration::from_secs(10), emit)
            .await
            .expect("emitting progress must never block the caller");

        assert!(reporter.dropped_events() > 0);
        assert!(
            !reporter.flush(Duration::from_millis(200)).await,
            "a wedged sink must lose its backlog to the flush deadline"
        );
    }

    #[test]
    fn events_carry_no_caller_content() {
        let event = ProgressEvent {
            schema_version: PROGRESS_SCHEMA_VERSION,
            event_id: Uuid::nil(),
            operation_id: Uuid::nil(),
            request_id: RequestId::from(Uuid::nil()),
            deployment_id: Uuid::nil(),
            service_id: "vwriter".into(),
            stage: ProgressStage::Uploading,
            code: None,
            completed_units: Some(1),
            total_units: Some(2),
            unit: Some(ProgressUnit::Bytes),
            occurred_at: Utc::now(),
        };
        let json = serde_json::to_string(&event).unwrap();
        for forbidden in ["filename", "object_key", "url", "bucket", "prefix"] {
            assert!(!json.contains(forbidden), "{forbidden} leaked into {json}");
        }
    }
}
