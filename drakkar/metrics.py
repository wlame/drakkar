"""Prometheus metrics for Drakkar framework."""

from __future__ import annotations

import math
from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING, Any

from prometheus_client import Counter, Gauge, Histogram, Info, start_http_server
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.metrics import MetricWrapperBase
from prometheus_client.registry import REGISTRY, Collector

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from drakkar.config import MetricsConfig

# --- Worker identity ---

worker_info = Info(
    'drakkar_worker',
    'Worker instance identity and version',
)

# --- Messages ---

messages_consumed = Counter(
    'drakkar_messages_consumed_total',
    'Total messages consumed from source topic',
    ['partition'],
)

message_parse_failures = Counter(
    'drakkar_message_parse_failures_total',
    'Total source messages whose value failed input_model deserialization',
    ['partition'],
)

suppressed_zombie_deliveries = Counter(
    'drakkar_suppressed_zombie_deliveries_total',
    (
        'Sink deliveries suppressed because the task completed after its '
        'partition was revoked and the drain timed out. The new partition '
        'owner re-processes these messages, so delivering here would '
        'double-write. A rising rate means executor.drain_timeout is too '
        'small for the workload.'
    ),
    ['partition'],
)

messages_unassigned_dropped = Counter(
    'drakkar_messages_unassigned_dropped_total',
    (
        'Messages received from Kafka for a partition with no registered '
        'processor (revoke raced the poll). The new partition owner '
        'redelivers them; this counter only signals the race happened.'
    ),
    ['partition'],
)

cache_flush_failures = Counter(
    'drakkar_cache_flush_failures_total',
    (
        'Cache write-behind flush cycles that raised. Consecutive failures '
        'mean dirty entries accumulate in memory and are lost on shutdown '
        'if the final drain also fails. ALERT on a rising rate.'
    ),
)

# The offset of a lost message is committed; alert on this.
dlq_dropped_payloads = Counter(
    'drakkar_dlq_dropped_payloads_total',
    'Source messages lost because no DLQ record could be written and dlq.on_send_failure is drop',
    ['partition'],
)

dlq_unconfigured_drops = Counter(
    'drakkar_dlq_unconfigured_drops_total',
    'Payloads (sink path) or source messages (task path) dropped because no DLQ topic is configured',
)

delivery_stalled_offsets = Counter(
    'drakkar_delivery_stalled_offsets_total',
    (
        'Total offsets left uncommitted because sink delivery (including the '
        'DLQ fallback) could not be confirmed. A non-zero value means the '
        'partition watermark is stalled and messages will be redelivered '
        'after a restart or rebalance. ALERT on this.'
    ),
    ['partition'],
)

# --- Executor ---

executor_tasks = Counter(
    'drakkar_executor_tasks_total',
    'Total executor tasks by status',
    ['status'],
)

# Sub-second buckets down to 10ms: production tasks commonly run 20-700ms,
# and a coarser floor collapses p50 into one bucket, making
# histogram_quantile useless exactly where most tasks live.
executor_duration = Histogram(
    'drakkar_executor_duration_seconds',
    'Task subprocess run time in seconds, from spawn to exit, measured off the event loop',
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300),
)

# The exit watcher (drakkar/procwatch.py) reads the clock when the kernel
# reports a task subprocess exit. The gap between that and the moment the
# worker's event loop handled the exit is a direct read of loop stalls: a
# healthy loop handles an exit within a few milliseconds. Not observed for a
# timeout, or when a descendant held the output pipes (that gap is the
# descendant's lifetime, not a stall).
executor_exit_notice = Histogram(
    'drakkar_executor_exit_notice_seconds',
    'Time from a task subprocess exit to the moment the worker handled it; grows when the event loop is busy',
    buckets=(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5),
)

# reason: exited_before_watch (the child exited and was reaped before the
# watch started — a busy loop), unavailable (the host cannot watch: no backend
# for the platform, the kernel refused the watch, or the watcher stopped), or
# descendant_held_pipes (the child exited but a descendant kept its output
# pipes open, so the run ended when the pipes closed).
executor_exit_watch_fallbacks = Counter(
    'drakkar_executor_exit_watch_fallbacks_total',
    'Task runs timed on the event loop instead of by the exit watcher, by reason',
    ['reason'],
)

# Numeric task-label distributions (metrics.task_label_histograms). One
# histogram time series per configured label key — the operator names the
# keys, so cardinality stays under their control. Buckets are log-spaced and
# unitless because a label can hold anything numeric: bytes, line counts,
# ratios.
task_label_value = Histogram(
    'drakkar_task_label_value',
    'Numeric task-label values observed at task completion, by label key',
    ['label'],
    buckets=(0.001, 0.01, 0.1, 1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9),
)

# Set once at startup from MetricsConfig; empty tuple = feature off, and the
# per-task observe loop below is then a no-op.
_task_label_histogram_keys: tuple[str, ...] = ()


def configure_task_label_histograms(keys: Sequence[str]) -> None:
    """Choose which task-label keys feed ``drakkar_task_label_value``."""
    global _task_label_histogram_keys
    _task_label_histogram_keys = tuple(keys)


def observe_task_labels(labels: Mapping[str, str]) -> None:
    """Observe the configured labels of one finished task.

    Values that do not parse as finite numbers are skipped silently — labels
    are free-form user data, and a task whose ``file_size`` label reads
    "unknown" must not poison the histogram with zeros or NaN.
    """
    for key in _task_label_histogram_keys:
        raw = labels.get(key)
        if raw is None:
            continue
        try:
            value = float(raw)
        except ValueError:
            continue
        if math.isfinite(value):
            task_label_value.labels(label=key).observe(value)


# Millisecond-scale buckets: spawn cost is normally single-digit ms, and the
# interesting signal is it drifting toward the task duration itself — the
# parent process (fork/exec on the event loop) becoming the bottleneck.
executor_spawn_duration = Histogram(
    'drakkar_executor_spawn_seconds',
    (
        'Time to start the task subprocess: fork/exec plus event-loop '
        'scheduling delay around it. Compare against '
        'drakkar_executor_duration_seconds — spawn approaching duration '
        'means the worker process, not the task binary, is the bottleneck.'
    ),
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)

# Long tail up to a minute: a saturated pool can queue tasks for many
# windows. Read together with pool_active: long waits + busy pool = the pool
# (or the CPUs behind it) is the bottleneck; long waits + idle pool = the
# worker process itself is too slow to start work.
executor_queue_wait = Histogram(
    'drakkar_executor_queue_wait_seconds',
    'Time a task waited for a free executor slot before its subprocess could start',
    buckets=(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 15, 60),
)

executor_pool_active = Gauge(
    'drakkar_executor_pool_active',
    'Currently active executor tasks',
)

executor_pool_waiting = Gauge(
    'drakkar_executor_pool_waiting',
    (
        'Tasks waiting for a free executor slot. Sustained non-zero values '
        'mean executor.max_executors is the limit of the worker.'
    ),
)

executor_pool_max = Gauge(
    'drakkar_executor_pool_max',
    'Configured executor pool size (executor.max_executors)',
)

# Read once at startup (drakkar.hostinfo): the affinity mask capped by the
# cgroup CPU quota. Together with executor_pool_max this makes
# oversubscription a first-class, alertable signal — pool_max > this value
# means subprocesses time-share cores and task wall times stretch.
host_effective_cpus = Gauge(
    'drakkar_host_effective_cpus',
    'CPUs this worker process can actually use (affinity mask capped by cgroup quota)',
)

executor_timeouts = Counter(
    'drakkar_executor_timeouts_total',
    'Total executor tasks that timed out',
)

output_truncated = Counter(
    'drakkar_executor_output_truncated_total',
    (
        'Total executor task output streams truncated to '
        'executor.max_stdout / executor.max_stderr, labeled by '
        'stream (stdout|stderr).'
    ),
    ['stream'],
)

task_retries = Counter(
    'drakkar_task_retries_total',
    'Total executor tasks retried after failure',
)

tasks_precomputed = Counter(
    'drakkar_tasks_precomputed_total',
    (
        'Total tasks whose result was supplied by the handler via '
        'ExecutorTask.precomputed, skipping subprocess execution. '
        'The framework is agnostic to the reason (cache hit, lookup, etc.).'
    ),
)

executor_priority_fn_errors = Counter(
    'drakkar_executor_priority_fn_errors_total',
    (
        'Total times the user-supplied ``handler.task_priority(task)`` callable '
        'raised an exception while computing a priority for an executor-pool '
        'wait-queue entry. The framework falls back to the default priority '
        '(min(source_offsets)) and the task is still scheduled — the counter '
        'lets operators alert on a rate of >0 (almost always a handler bug).'
    ),
)

# --- Windows/batches ---

batch_duration = Histogram(
    'drakkar_batch_duration_seconds',
    'Window/batch processing duration in seconds',
    buckets=(0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600),
)

# --- Partition state ---

partition_queue_size = Gauge(
    'drakkar_partition_queue_size',
    'Number of messages waiting in partition queue',
    ['partition'],
)

offset_lag = Gauge(
    'drakkar_offset_lag',
    'Number of pending (uncommitted) offsets of this worker per partition',
    ['partition'],
)

# Broker lag: the high watermark minus the offset this worker committed, the
# value of the Dashboard lag tile. Set every 10 s from cached watermarks, so
# it costs no broker request; a partition without a cached watermark or a
# commit has no sample, and a revoked partition's sample is removed. A paused
# partition fetches nothing, so its watermark is queried from the broker.
consumer_lag = Gauge(
    'drakkar_consumer_lag',
    'Broker lag per partition: high watermark minus the offset this worker committed; '
    'paused partitions are queried from the broker',
    ['partition'],
)

# A partition loop that dies takes its partition out of the pipeline
# silently: Kafka keeps assigning it, the consumer keeps enqueuing, and
# the queue grows without anything draining it. ``outcome`` distinguishes
# a loop that came back (``restarted``) from one that has given up
# (``dead``) — any ``dead`` sample means that partition is stalled until
# the worker is replaced, and the worker fails ``/readyz`` accordingly.
# Alert on any non-zero rate of either.
partition_processor_deaths = Counter(
    'drakkar_partition_processor_deaths_total',
    'Partition processing loops that exited on an unexpected error',
    ['partition', 'outcome'],
)

backpressure_active = Gauge(
    'drakkar_backpressure_active',
    'Whether Kafka fetching is paused because queued messages reached sources.kafka.max_queued_messages '
    '(1=paused, 0=flowing)',
)

# --- Pending work: window admission in tasks and bytes ---

pending_tasks = Gauge(
    'drakkar_pending_tasks',
    'Tasks created and not yet settled: waiting for an executor slot, running, or in on_task_complete and its delivery',
)

pending_bytes = Gauge(
    'drakkar_pending_bytes',
    'Bytes held for pending tasks and their results: task stdin plus stdout and stderr '
    'of results in hooks and delivery or kept for on_group_complete, on_message_complete and on_window_complete',
)

window_admission_wait = Counter(
    'drakkar_window_admission_wait_seconds_total',
    'Seconds partition loops waited for room under executor.max_pending_tasks or '
    'executor.max_pending_bytes before taking a window',
    ['limit'],
)

window_messages = Histogram(
    'drakkar_window_messages',
    'Messages taken into one arrange() window',
    buckets=(1, 2, 5, 10, 20, 50, 100, 200, 500, 1000),
)

stream_group_tasks = Histogram(
    'drakkar_stream_group_tasks',
    'Tasks in one group yielded by arrange_stream',
    buckets=(1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000),
)

queued_messages_dropped_at_stop = Counter(
    'drakkar_queued_messages_dropped_at_stop_total',
    'Polled messages left unarranged at stop or revoke; the next owner reads them again',
)

consume_pause_active = Gauge(
    'drakkar_consume_pause_active',
    'Whether consuming is paused by an operator debug pause (1=paused, 0=flowing)',
)

# --- Detach: a worker leaves its consumer group for a bounded time ---

detached = Gauge(
    'drakkar_detached',
    '1 while this worker is detached from its consumer group',
)

# ``outcome`` is ``detached`` or the refusal reason of the request.
detach_requests = Counter(
    'drakkar_detach_requests_total',
    'Detach requests by origin and outcome',
    ['origin', 'outcome'],
)

attach_total = Counter(
    'drakkar_attach_total',
    'Returns to the consumer group after a detach, by cause',
    ['cause'],
)

# --- Split: messages cut into parts that run on many workers ---
# These series carry values only for a worker with ``split.enabled``; the ``outcome``
# and ``reason`` values are listed in the agent registry.

split_jobs_open = Gauge(
    'drakkar_split_jobs_open',
    'Split jobs this worker owns that are not closed',
)

split_oldest_job_age = Gauge(
    'drakkar_split_oldest_job_age_seconds',
    'Age in seconds of the oldest open split job this worker owns, 0 when there is none',
)

split_parts_expected = Gauge(
    'drakkar_split_parts_expected',
    'Parts of the open split jobs this worker owns whose split has finished',
)

split_parts_received = Gauge(
    'drakkar_split_parts_received',
    'Parts with a result in the open split jobs this worker owns whose split has finished',
)

split_restoring_partitions = Gauge(
    'drakkar_split_restoring_partitions',
    'Source partitions that wait for the restore of their split jobs',
)

split_jobs = Counter(
    'drakkar_split_jobs_total',
    'Split jobs ended, by outcome',
    ['outcome'],
)

split_job_duration = Histogram(
    'drakkar_split_job_duration_seconds',
    'Seconds from the open record of a split job to its end',
    buckets=(1, 5, 15, 60, 300, 900, 3600, 14400, 43200, 86400),
)

split_parts_published = Counter(
    'drakkar_split_parts_published_total',
    'Parts published to the parts topic',
)

split_parts_processed = Counter(
    'drakkar_split_parts_processed_total',
    'Parts this worker ran, by outcome',
    ['outcome'],
)

split_results_received = Counter(
    'drakkar_split_results_received_total',
    'Part results counted by the job tracker',
)

split_results_ignored = Counter(
    'drakkar_split_results_ignored_total',
    'Records of the split topics this worker ignored, by reason',
    ['reason'],
)

split_result_write_failures = Counter(
    'drakkar_split_result_write_failures_total',
    'Failed attempts to write a part result',
)

split_restore_duration = Histogram(
    'drakkar_split_restore_duration_seconds',
    'Seconds to restore the split jobs of one source partition',
    buckets=(0.05, 0.25, 1, 5, 15, 60, 300),
)

split_http_jobs = Gauge(
    'drakkar_split_http_jobs',
    'HTTP split jobs in the status map by state',
    ['state'],
)

split_http_jobs_accepted = Counter(
    'drakkar_split_http_jobs_accepted_total',
    'HTTP requests stored as split jobs',
)

split_http_status_reads = Counter(
    'drakkar_split_http_status_reads_total',
    'Status reads of HTTP split jobs by answered status',
    ['status'],
)

split_http_status_write_failures = Counter(
    'drakkar_split_http_status_write_failures_total',
    'Status records of HTTP split jobs that could not be written',
)

total_queued = Gauge(
    'drakkar_total_queued',
    'Total messages buffered in partition queues plus in-flight tasks',
)

assigned_partitions = Gauge(
    'drakkar_assigned_partitions',
    'Number of partitions currently assigned to this worker',
)

executor_idle_waste = Counter(
    'drakkar_executor_idle_slot_seconds_total',
    'Accumulated slot-seconds of executor idle time while messages are waiting in queues. '
    'If 2 slots are idle for 3 seconds while messages are queued, this increments by 6.',
)

consumer_idle = Counter(
    'drakkar_consumer_idle_seconds_total',
    'Accumulated seconds with no messages available from Kafka and nothing in queues. '
    'Measures time the worker has genuinely nothing to do (consumer lag is zero). '
    'Does not count time when the consumer is paused due to backpressure.',
)

# --- Consumer errors ---

consumer_errors = Counter(
    'drakkar_consumer_errors_total',
    'Total Kafka consumer poll errors',
)

# --- Offset commits ---

offsets_committed = Counter(
    'drakkar_offsets_committed_total',
    'Total offset commit operations',
    ['partition'],
)

# --- Rebalancing ---

rebalance_events = Counter(
    'drakkar_rebalance_events_total',
    'Total Kafka rebalance events',
    ['type'],
)

# --- Sinks ---

sink_deliver_duration = Histogram(
    'drakkar_sink_deliver_duration_seconds',
    'Duration of sink delivery operations',
    ['sink_type', 'sink_name'],
    buckets=(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5),
)

sink_deliver_errors = Counter(
    'drakkar_sink_deliver_errors_total',
    'Total sink delivery failures',
    ['sink_type', 'sink_name'],
)

sink_payloads_delivered = Counter(
    'drakkar_sink_payloads_delivered_total',
    'Total payloads delivered to sinks',
    ['sink_type', 'sink_name'],
)

# A batched statement that failed and was re-run one payload at a time. The
# fallback is correct (the failed batch wrote nothing) but far slower, and
# without this counter it is invisible: delivery keeps succeeding, so a run
# can silently degrade from one statement to hundreds with nothing in the
# log or on a dashboard.
sink_batch_fallbacks = Counter(
    'drakkar_sink_batch_fallbacks_total',
    'Batched sink statements that failed and were retried one payload at a time',
    ['sink_type', 'sink_name'],
)

sink_delivery_retries = Counter(
    'drakkar_sink_delivery_retries_total',
    'Total sink delivery retry attempts',
    ['sink_type', 'sink_name'],
)

sink_deliveries_skipped = Counter(
    'drakkar_sink_deliveries_skipped_total',
    'Sink deliveries skipped: by the handler, by the declared policy, on an open circuit, '
    'or for a window result that cannot reach the DLQ',
    ['sink_type', 'sink_name'],
)

sink_dlq_messages = Counter(
    'drakkar_sink_dlq_messages_total',
    'DLQ records written, one per source message, all stages',
)

dlq_records = Counter(
    'drakkar_dlq_records_total',
    'DLQ records written by the stage that failed',
    ['stage'],
)

# A result's delivery to a sink that never started: the message was already
# on the DLQ, or a dependency in depends_on failed.
sink_deliveries_not_started = Counter(
    'drakkar_sink_deliveries_not_started_total',
    'Sink deliveries not started, by reason',
    ['sink_type', 'sink_name', 'reason'],
)

dlq_send_failures = Counter(
    'drakkar_dlq_send_failures_total',
    'Total failed attempts to send messages to the dead letter queue',
)

# Per-sink circuit breaker observability. The gauge maps to
# three discrete circuit states so a single time-series makes the state
# transitions visible on any Grafana line chart:
#   0.0 — closed   (normal operation)
#   0.5 — half_open (one probe delivery in flight; success closes, failure
#                    reopens)
#   1.0 — open     (cooldown in progress; all deliveries route to DLQ
#                    without attempting the sink)
# The trip counter ticks once per closed→open transition so operators can
# compute trip frequency and alert on ``rate(..._total[5m]) > threshold``.
sink_circuit_open = Gauge(
    'drakkar_sink_circuit_open',
    ('Sink circuit breaker state: 0.0=closed (normal), 0.5=half_open (probing), 1.0=open (tripped — routing to DLQ)'),
    ['sink_type', 'sink_name'],
)

# 1 from the first RETRY of a sink with unlimited retries until a delivery to
# it succeeds (or nobody is left to retry). While it is 1 the worker takes no
# new work, so this gauge is what an alert on "the pipeline waits for a sink"
# reads. A sink with a number of retries has no series.
sink_outage = Gauge(
    'drakkar_sink_outage',
    '1 while a sink with unlimited retries is marked down: one delivery retries, '
    'the other deliveries of the sink wait and the worker takes no new work',
    ['sink_type', 'sink_name'],
)

sink_circuit_trips = Counter(
    'drakkar_sink_circuit_trips_total',
    # Ticks on ANY transition into the open state — the initial closed→open
    # trip at the failure threshold AND half_open→open reopenings after a
    # failed probe. That way a flapping circuit shows up as a rate on this
    # counter, not as a single trip plus silent reopens.
    'Total transitions into the open state (initial trips + failed-probe reopens) per sink',
    ['sink_type', 'sink_name'],
)

# --- Handler hooks ---

handler_duration = Histogram(
    'drakkar_handler_duration_seconds',
    'Duration of user handler hook execution',
    ['hook'],
    buckets=(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 30),
)

# A user hook raised instead of returning. The framework contains the
# failure and keeps the partition flowing, which means nothing else would
# tell an operator their handler is broken — the pipeline just quietly
# takes the fallback path for every message. Alert on any non-zero rate.
handler_hook_errors = Counter(
    'drakkar_handler_hook_errors_total',
    'User handler hooks that raised instead of returning',
    ['hook'],
)


# --- Cache ---
#
# The cache metrics suite covers the full lifecycle of a cached entry —
# read (hits/misses), write (sets/deletes/evictions), DB persistence
# (flush entries), cross-worker replication (sync fetched/upserted/errors),
# and space reclaim (cleanup). Memory gauges track the live in-memory state
# and are maintained as running sums (never walked on scrape).

# Read-path counters. Every call into ``Cache.get`` lands in exactly one of
# ``hits{source=...}`` or ``misses`` — operators can compute hit rate as
# ``sum(hits) / (sum(hits) + misses)`` and inspect which source (memory
# fast-path vs SQLite fallback) is dominant for a given workload.
#
# The ``source`` label on hits distinguishes:
#   source='memory' — the value was served from the in-memory ``_memory`` dict
#   source='db'     — memory miss fell through to the reader SQLite connection
#                    and the row was revived + warmed back into memory
#
# Separate label values (rather than two counters) keeps the `hit rate` math
# a straightforward sum and matches the Prometheus convention for partition
# labels on a shared semantic.
cache_hits = Counter(
    'drakkar_cache_hits_total',
    'Total cache reads served without reaching the DB fallback miss branch',
    ['source'],
)
cache_misses = Counter(
    'drakkar_cache_misses_total',
    'Total cache reads that returned None (key absent / expired in both memory and DB)',
)

# Write-path counters. ``writes{scope}`` ticks on every ``Cache.set`` (one
# counter per ``CacheScope`` value). ``deletes`` ticks on every
# ``Cache.delete`` call regardless of whether the key was present — the
# counter measures user intent, not row-affected count, matching the
# "throughput not state transitions" convention used by flush / sync.
cache_writes = Counter(
    'drakkar_cache_writes_total',
    'Total cache writes (Cache.set) labelled by entry scope',
    ['scope'],
)
cache_deletes = Counter(
    'drakkar_cache_deletes_total',
    'Total cache deletes (Cache.delete calls)',
)

# LRU eviction counter. Increments once per entry popped from memory when
# ``max_memory_entries`` is exceeded — operators watch this to spot
# cap-undersizing or hot-key churn.
cache_evictions = Counter(
    'drakkar_cache_evictions_total',
    'Total entries evicted from the in-memory cache dict due to the LRU cap',
)

# Memory gauges — "live" view of what's sitting in the Cache's in-memory
# dict right now. Both are maintained as **running sums**: set/delete/evict
# each adjusts the counter by one (or by size_bytes for the bytes gauge).
# We never walk the dict on scrape — doing so would turn a zero-cost
# scrape into an O(N) scan, which defeats the whole point of
# ``bytes_in_memory`` as a cheap observability signal.
cache_entries_in_memory = Gauge(
    'drakkar_cache_entries_in_memory',
    'Current number of entries held in the in-memory cache dict',
)
cache_bytes_in_memory = Gauge(
    'drakkar_cache_bytes_in_memory',
    'Sum of size_bytes across entries held in the in-memory cache dict',
)

# Flush-loop counter reporting op-by-op activity (UPSERTs and deletes) drained
# from the dirty map per flush.
#
# Labels:
#   op='set'     — rows UPSERTed via ``LWW_UPSERT_SQL``
#   op='delete'  — rows removed via local-only DELETE
#
# The counter measures the number of op intents drained from ``_dirty``
# per flush, not the number of rows actually changed — a SET whose LWW
# lost to a newer row still counts, because the flush "did the work" of
# attempting the UPSERT. Treat the counter as "flush throughput per op
# type", not "rows successfully modified".
cache_flush_entries = Counter(
    'drakkar_cache_flush_entries_total',
    'Total cache entries drained from the dirty map to SQLite per op type',
    ['op'],
)

# Cleanup-loop counter. The cleanup loop deletes every row whose
# ``expires_at_ms < now_ms``; this counter advances by the number of rows
# actually removed per cycle. Operators use it to spot TTL mis-sizing —
# a sudden spike means many entries are expiring together.
cache_cleanup_removed = Counter(
    'drakkar_cache_cleanup_removed_total',
    'Total cache entries removed from SQLite by the cleanup loop',
)

# Peer-sync counters for the UPSERT apply step. Both are labelled by peer
# worker name so operators can spot uneven sync throughput or a single
# misbehaving peer.
#
#   fetched  — rows read from the peer's cache DB via the scoped SELECT.
#   upserted — rows the engine *attempted* to UPSERT into the local DB.
#
# Under our conventions ``upserted`` increments once per fetched row
# regardless of whether the LWW guard accepted it — the counter measures
# pipeline throughput, not DB state transitions, matching
# ``cache_flush_entries``. This way operators can see sync cost even on
# idle clusters where LWW rejects most rows.
cache_sync_entries_fetched = Counter(
    'drakkar_cache_sync_entries_fetched_total',
    'Total cache entries pulled from a peer by the cache exchange',
    ['peer'],
)
cache_sync_entries_upserted = Counter(
    'drakkar_cache_sync_entries_upserted_total',
    'Total cache entries the sync loop attempted to UPSERT into the local DB',
    ['peer'],
)

# Peer-sync error counter. Labelled by peer so operators can alert on a
# specific misbehaving worker (corrupt DB, missing file, read timeout, etc.)
# without parsing logs. One increment per failed per-peer cycle; the sync
# loop itself keeps running so one bad peer cannot break the whole worker.
cache_sync_errors = Counter(
    'drakkar_cache_sync_errors_total',
    'Total per-peer failures of the cache exchange: failed requests, failed applies and rejected rows',
    ['peer'],
)

# Per-cycle deadline counter. Complements the per-peer
# ``cache_sync_errors`` counter: that one ticks on a single peer failing,
# this one ticks when the whole cycle (all peers combined) blew past the
# wall-clock cap. Unlabelled — the deadline is a worker-level property so
# per-peer labels would add cardinality without analytical value. Any
# nonzero rate means the worker has more peers than ``cache.exchange.interval``
# can comfortably accommodate, or one peer's DB is pathologically slow.
cache_peer_sync_timeouts = Counter(
    'drakkar_cache_peer_sync_timeouts_total',
    (
        'Peer-sync cycles that hit the per-cycle deadline before completing. '
        'Any nonzero rate indicates a slow peer or large peer count relative '
        'to cache.exchange.interval.'
    ),
)

# DB-size gauges refreshed by the cleanup loop. Counting DB rows on every
# ``set``/``get`` would defeat the running-sum design used for the in-memory
# gauges, so the DB view is updated at cleanup cadence (default 60s). Since
# cleanup is where rows leave the DB, this is a natural point to refresh.
cache_entries_in_db = Gauge(
    'drakkar_cache_entries_in_db',
    'Current number of entries persisted in the local cache SQLite DB',
)
cache_bytes_in_db = Gauge(
    'drakkar_cache_bytes_in_db',
    'Sum of size_bytes across entries persisted in the local cache SQLite DB',
)


# --- Fleet registry ---
# One provider call is one operation (start, publish, list, withdraw, stop)
# with its retries, each attempt under autodiscover.resilience.timeout;
# a timeout counts as an error, an operation skipped without a call does not.
# A loop iteration that raises counts under its operation. The snapshot
# age grows while refreshes fail, so an alert can tell a stale workers list
# from an empty one.
FLEET_REGISTRY_DURATION_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)

fleet_peers = Gauge(
    'drakkar_fleet_peers',
    'Peers in the last registry snapshot by liveness state (this worker not counted).',
    ['state'],
)
fleet_registry_errors = Counter(
    'drakkar_fleet_registry_errors_total',
    'Registry operations that failed or timed out, and loop iterations that raised.',
    ['op'],
)
fleet_registry_duration = Histogram(
    'drakkar_fleet_registry_duration_seconds',
    'Duration of registry provider calls in seconds.',
    ['op'],
    buckets=FLEET_REGISTRY_DURATION_BUCKETS,
)
fleet_registry_snapshot_age = Gauge(
    'drakkar_fleet_registry_snapshot_age_seconds',
    'Seconds since the last successful registry refresh; 0 right after one.',
)
fleet_duplicate_worker_name = Counter(
    'drakkar_fleet_duplicate_worker_name_total',
    "Other live instances seen publishing this worker's name.",
)

# --- Requests to peer workers ---
# One request is one page of the cache exchange (endpoint=cache_changes).
# outcome: ok, http_error (any status other than 200), timeout,
# transport_error (refused, DNS, reset) or bad_body (not the answer shape).
fleet_peer_requests = Counter(
    'drakkar_fleet_peer_requests_total',
    'Requests this worker sent to peer workers, by endpoint and outcome.',
    ['endpoint', 'outcome'],
)
fleet_peer_request_duration = Histogram(
    'drakkar_fleet_peer_request_duration_seconds',
    'Time of one request this worker sent to a peer worker, by endpoint.',
    ['endpoint'],
    buckets=FLEET_REGISTRY_DURATION_BUCKETS,
)

# --- Provider operations ---
# One operation is one logical call of a feature (publish, list, acquire, ...)
# with its retries. outcome: ok, error (a non-transient error, or a transient
# error other than a timeout on the last attempt), timeout (the last attempt
# timed out, or no time was left to make one), skipped_open (the circuit
# breaker was open, nothing was called) or not_started (the provider is not
# started yet).
# A retried operation can last several attempt timeouts, so the top buckets
# reach past the single-call range.
PROVIDER_CALL_DURATION_BUCKETS = (*FLEET_REGISTRY_DURATION_BUCKETS, 30)
provider_calls = Counter(
    'drakkar_provider_calls_total',
    'Provider operations by feature, provider, operation and outcome.',
    ['feature', 'provider', 'op', 'outcome'],
)
provider_call_duration = Histogram(
    'drakkar_provider_call_duration_seconds',
    'Duration of one provider operation, retries included.',
    ['feature', 'provider', 'op'],
    buckets=PROVIDER_CALL_DURATION_BUCKETS,
)
provider_breaker_open = Gauge(
    'drakkar_provider_breaker_open',
    "1 while the provider's circuit breaker is open.",
    ['feature', 'provider'],
)


def cache_gauge_snapshot() -> dict[str, int]:
    """Return the current integer values of all four cache gauges.

    Provides a stable, library-internals-free interface for callers that
    need to read gauge values (notably the debug server's
    ``/api/v1/debug/cache/stats`` endpoint). Iterates the gauge's sample
    collection via prometheus_client's public ``collect()`` API rather
    than reaching into ``_value``, so a prometheus_client upgrade that
    changes the private representation will not silently break callers.

    The four gauges are maintained by the cache engine:
      - ``entries_in_memory`` / ``bytes_in_memory`` — live mutations
        on set/delete/evict/cleanup.
      - ``entries_in_db`` / ``bytes_in_db`` — refreshed once per cleanup
        cycle via ``SELECT COUNT(*), SUM(size_bytes)``.

    Returns a dict with integer-valued keys; int-casting matches the
    historical shape of the stats endpoint.
    """

    def _value_of(gauge: Gauge) -> int:
        # A Gauge with no labels has exactly one sample per collect()
        # iteration; read the first sample's value. This is the public
        # prometheus_client contract, not an internal detail.
        for metric in gauge.collect():
            for sample in metric.samples:
                return int(sample.value)
        return 0

    return {
        'entries_in_memory': _value_of(cache_entries_in_memory),
        'bytes_in_memory': _value_of(cache_bytes_in_memory),
        'entries_in_db': _value_of(cache_entries_in_db),
        'bytes_in_db': _value_of(cache_bytes_in_db),
    }


# --- Recorder ---
#
# Observability for the flight recorder's in-memory flush buffer. The
# recorder buffers events in a ``deque(maxlen=N)`` and flushes them to
# SQLite periodically. Under contention (slow disk, high event volume)
# the buffer can fill and start silently evicting the oldest entries —
# these three metrics surface that pathway so operators can alert on it.
#
#   recorder_buffer_size          Current depth of the flush buffer.
#                                 Stable near zero under healthy flushing.
#   recorder_dropped_events_total Events silently dropped on overflow.
#                                 Any nonzero value is a data-loss signal.
#   recorder_flush_duration_seconds Wall-clock time spent in one flush
#                                   (executemany + commit). The histogram
#                                   buckets are tuned for sub-second flushes
#                                   with outliers up to 5s.
recorder_buffer_size = Gauge(
    'drakkar_recorder_buffer_size',
    (
        'Current number of events waiting in the recorder flush buffer. '
        'Stabilizes near zero under healthy flushing; grows during contention.'
    ),
)

# The byte side of the file queue: the characters of the large fields (stdout,
# stderr, metadata, args) of the rows waiting for the recorder file, bounded by
# ``recorder.sqlite.max_queue``.
recorder_file_queue_bytes = Gauge(
    'drakkar_recorder_file_queue_bytes',
    'Characters of the large fields of the rows waiting to be written to the recorder file',
)

recorder_dropped_events = Counter(
    'drakkar_recorder_dropped_events_total',
    (
        'Total events silently dropped when the recorder buffer overflowed '
        'due to flush stalls. Any nonzero value indicates the recorder is '
        'losing observability data.'
    ),
)

# Live-stream drops, which are a DIFFERENT failure from the buffer overflow
# above: the DB write path is keeping up, but one WebSocket client is not
# draining its queue fast enough (a throttled background tab, a slow link, a
# page rendering more than it can). Only that client loses events; the
# recorder and every other client are unaffected.
#
# Nonzero is not automatically a problem — it is the designed back-pressure
# relief. It becomes one when it is sustained, which means live views are
# persistently behind. The affected client is told its own drop count on the
# next frame and resyncs from the DB, so the UI self-heals; this counter is
# the operator-side view of how often that happens.
recorder_ws_dropped_events = Counter(
    'drakkar_recorder_ws_dropped_events_total',
    (
        'Total events dropped for a live WebSocket subscriber whose queue was '
        'full. Affects only that subscriber, which is signalled to resync. '
        'Sustained growth means live views cannot keep up with event volume.'
    ),
)

recorder_flush_duration = Histogram(
    'drakkar_recorder_flush_duration_seconds',
    'Duration of the recorder flush body (executemany + commit) in seconds',
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

# The recorder memory store (an in-memory SQLite database of the recent
# events). The gauges are set after each eviction pass; the byte gauges come
# from the page counts, so they need no table scan.
recorder_memory_rows = Gauge(
    'drakkar_recorder_memory_rows',
    'Rows in the events table of the recorder memory store',
)

recorder_memory_bytes = Gauge(
    'drakkar_recorder_memory_bytes',
    'Bytes of data in the recorder memory store: pages in use times the page size',
)

recorder_memory_allocated_bytes = Gauge(
    'drakkar_recorder_memory_allocated_bytes',
    'Database size of the recorder memory store, free pages included; the memory it holds is at least this',
)

recorder_memory_oldest_age_seconds = Gauge(
    'drakkar_recorder_memory_oldest_age_seconds',
    'Age in seconds of the oldest event in the recorder memory store, 0 when it is empty',
)

recorder_memory_evicted_rows = Counter(
    'drakkar_recorder_memory_evicted_rows_total',
    'Rows removed from the recorder memory store, by reason',
    ['reason'],
)

recorder_memory_write_failures = Counter(
    'drakkar_recorder_memory_write_failures_total',
    'Event chunks that could not be written to the recorder memory store',
)

# The recorder Postgres table (persistence ``postgres``): the P queue, the
# rows stage P wrote, the rows that never got there, and the dropped partitions.
recorder_postgres_queue_rows = Gauge(
    'drakkar_recorder_postgres_queue_rows',
    'Rows waiting to be written to the recorder Postgres table',
)

recorder_postgres_queue_bytes = Gauge(
    'drakkar_recorder_postgres_queue_bytes',
    'Characters of text of the rows in the recorder Postgres queue, bounded by recorder.postgres.max_queue',
)

recorder_postgres_rows_written = Counter(
    'drakkar_recorder_postgres_rows_written_total',
    'Rows written to the recorder Postgres table',
)

recorder_postgres_dropped_rows = Counter(
    'drakkar_recorder_postgres_dropped_rows_total',
    'Rows that never reached the recorder Postgres table, by reason',
    ['reason'],
)

# Partitions the upkeep dropped: ``retention`` for an hour past the stored
# retention, ``size`` for the oldest hours while the table is above
# ``recorder.postgres.max_size``.
recorder_postgres_partitions_dropped = Counter(
    'drakkar_recorder_postgres_partitions_dropped_total',
    'Recorder Postgres partitions dropped, by reason',
    ['reason'],
)

# Recorder flush retry observability.
#
# The file write (stage F) catches ``sqlite3.Error`` (disk full, WAL
# contention, DB locked, etc.), re-queues the drained batch at the FRONT of
# the file queue, and retries on the next tick. These two counters surface
# the retry path:
#
#   recorder_flush_retries_total          — ticks once per failed attempt
#                                            that gets re-queued. Any
#                                            nonzero rate is a DB-health
#                                            signal (disk pressure, WAL
#                                            corruption, lock contention).
#   recorder_flush_batches_dropped_total  — ticks once per batch that
#                                            exceeded ``max_flush_retries``
#                                            and was finally dropped.
#                                            Every increment here is a
#                                            data-loss event.
#   recorder_requeue_overflow_total       — ticks by N when a requeue-on-
#                                            retry evicts N rows from the
#                                            buffer tail (concurrent
#                                            ``_record`` appends filled the
#                                            deque during flush). Data loss.
#
# Alert suggestion:
#   rate(drakkar_recorder_flush_retries_total[5m]) > 0.1    — warn
#   rate(drakkar_recorder_flush_batches_dropped_total[5m]) > 0  — page
#   rate(drakkar_recorder_requeue_overflow_total[5m]) > 0   — warn
recorder_flush_retries = Counter(
    'drakkar_recorder_flush_retries_total',
    (
        'Total recorder flush attempts that raised OperationalError and '
        'had their batch re-queued for retry. Nonzero rate indicates '
        'transient DB health issues (lock contention, disk pressure).'
    ),
)

recorder_flush_batches_dropped = Counter(
    'drakkar_recorder_flush_batches_dropped_total',
    (
        'Total recorder batches dropped after exhausting max_flush_retries '
        'consecutive OperationalError failures. Any increment is a '
        'data-loss event.'
    ),
)

# Requeue-overflow observability — surfaces a data-loss path that would
# otherwise stay silent.
#
# When a recorder write fails it re-queues the failed batch at the FRONT of
# its bounded ``deque(maxlen=max_buffer_rows)`` (the intake or the file queue)
# via ``extendleft``. If appends filled the queue while the write was in
# flight, ``extendleft`` would silently evict rows from the TAIL of the
# deque (newest events) to honour ``maxlen``. Those drops are NOT counted
# by ``recorder_dropped_events`` — that counter only ticks when a queue is
# full at append time. This metric
# closes the observability gap so operators can alert on data loss along
# the requeue path.
#
# Alert suggestion:
#   rate(drakkar_recorder_requeue_overflow_total[5m]) > 0  — warn
recorder_requeue_overflow = Counter(
    'drakkar_recorder_requeue_overflow_total',
    (
        'Total events dropped from the tail of a full recorder queue (the intake '
        'or the file queue, max_buffer_rows) while a chunk was put back at its front '
        'after a failed or cancelled write. Any nonzero value indicates data loss.'
    ),
)

# Archive footprint — the only recorder growth an operator cannot see coming.
#
# Rotation is bounded (raw files are merged away), the buffer is bounded
# (maxlen), and the live database is bounded by the archive window. Archives
# are the exception: they accumulate until ``recorder.archive.retention`` expires
# them, and with that set to 0 nothing ever does. Both gauges are refreshed on
# every archive pass — including the ticks that archive nothing, which is
# exactly when someone is asking why a volume is full.
#
# Alert suggestion:
#   drakkar_recorder_archive_bytes > <your volume budget>  — warn
recorder_archive_bytes = Gauge(
    'drakkar_recorder_archive_bytes',
    (
        'Total size on disk of the compressed recorder archives of this cluster, and of this '
        'worker when it archives its own files, in its history folder. recorder.archive.retention '
        'bounds the archives of the current scope and worker name, and nothing while it is 0.'
    ),
)

recorder_archive_files = Gauge(
    'drakkar_recorder_archive_files',
    (
        'Number of compressed recorder archives of this cluster, and of this worker when it '
        'archives its own files, in its history folder. '
        'Read together with drakkar_recorder_archive_bytes to tell a slow '
        'accumulation of small windows from a few very large ones.'
    ),
)

# Sealing and archiving failures. A file the recorder could not seal (or
# publish into the history folder) stays in storage.dir and is retried on
# every rotation tick; a nonzero gauge that does not return to zero means
# the history folder is unwritable or another process holds the file.
#
# Alert suggestion:
#   drakkar_recorder_unsealed_files > 0 for 2 rotation intervals  — warn
recorder_unsealed_files = Gauge(
    'drakkar_recorder_unsealed_files',
    'Own recorder files closed but not yet sealed into the history folder.',
)

recorder_seal_failures = Counter(
    'drakkar_recorder_seal_failures_total',
    'Recorder files whose sealing failed; they stay in the backlog and are retried.',
)

recorder_orphan_failures = Counter(
    'drakkar_recorder_orphan_failures_total',
    'Orphan worker folders the leftover pass could not look at, move or seal; each is tried again at the next pass.',
)

recorder_archive_failures = Counter(
    'drakkar_recorder_archive_failures_total',
    'Archive passes that did not finish cleanly.',
)


# --- Handler annotations ---
#
# Annotations are diagnostic records a handler attaches to a window, a source
# message, or a task from inside a hook (see ``drakkar.annotations``). They are
# best-effort by design: an oversize or unencodable payload is DROPPED whole
# rather than truncated, because a truncated structured document parses, looks
# complete, and misleads whoever reads it.
#
# The dropped counter is the ONLY reliable signal that this happened. The
# accompanying warning log suppresses itself after a handful of drops within
# one hook invocation to protect the log pipeline, but this counter keeps
# ticking, so alerting belongs here and not on log volume.
#
# Alert suggestion:
#   rate(drakkar_recorder_annotations_dropped_total[5m]) > 0  — warn
annotations_recorded = Counter(
    'drakkar_recorder_annotations_total',
    'Total handler annotations accepted and written to the flight recorder.',
)

annotations_dropped = Counter(
    'drakkar_recorder_annotations_dropped_total',
    (
        'Total handler annotations discarded before reaching the flight '
        'recorder, labeled by reason: oversize (payload exceeds '
        'recorder.annotations.max_size), budget_exhausted (hook invocation reached '
        'recorder.annotations.max_size_per_call), no_context (called outside a '
        'framework-invoked hook), unserializable (payload failed JSON '
        'encoding). Payloads are never truncated to fit — they are dropped.'
    ),
    ['reason'],
)


# --- Shutdown ---
#
# Operational visibility for the drain phase: when a worker stops, what
# state was it in? These three metrics let operators answer "what was lost
# or delayed when this pod stopped?" without parsing logs.
#
# All three are emitted from ``AppLifecycle._shutdown`` (see
# ``drakkar.lifecycle``):
#
#   drakkar_uncommitted_offsets_at_stop
#       Snapshot of offsets that had been registered as in-flight but were
#       not yet committed at the moment shutdown began. Set ONCE per
#       shutdown, before drain runs. Even a value of ``0`` is meaningful —
#       it confirms the drain phase started clean. Sums offset_tracker
#       pending counts across every partition this worker owned.
#
#   drakkar_inflight_at_stop
#       Snapshot of the executor pool's ``active_count`` — how many
#       subprocesses were still running user code when shutdown began.
#       Set ONCE per shutdown, before drain runs.
#
#   drakkar_drain_timeout_hit_total
#       Increments each time an input source's drain exceeds its
#       ``executor.drain_timeout`` budget without finishing — the Kafka
#       source's partition processors or the HTTP source's in-flight
#       requests. A nonzero rate means workers are being killed
#       mid-flight — investigate whether the timeout is too tight or
#       whether handlers are stuck.
#
# The two gauges are deliberately ``set`` (not ``inc``) so a re-scrape
# after restart does not accumulate state from prior runs; the counter
# uses ``inc`` so multiple drains across pod restarts add up cleanly
# at the Prometheus aggregation layer.

uncommitted_offsets_at_stop = Gauge(
    'drakkar_uncommitted_offsets_at_stop',
    (
        'Count of Kafka offsets that were registered in-flight but not yet '
        'committed when shutdown began. Snapshot taken once at the start of '
        '_shutdown, summed across all assigned partitions.'
    ),
)

inflight_at_stop = Gauge(
    'drakkar_inflight_at_stop',
    (
        'Count of in-flight executor tasks (active subprocesses) when '
        'shutdown began. Snapshot taken once at the start of _shutdown.'
    ),
)

drain_timeout_hit = Counter(
    'drakkar_drain_timeout_hit_total',
    (
        'Incremented each time an input source drain timed out before its '
        'in-flight work finished: Kafka partition processors or HTTP '
        'requests. Nonzero rate signals workers being killed mid-flight.'
    ),
)

# OOM / SIGKILL detection — increments when the previous run's watchdog
# file is present at startup but lacks the ``CLEAN_EXIT`` marker. That
# signature means the process died before ``AppLifecycle._shutdown``
# could call ``WatchdogFile.mark_clean`` — typically an OOM-killer SIGKILL,
# a kubelet pod-pressure eviction, or a kernel panic. Operators can alert
# on ``rate(...[5m]) > 0`` to correlate pod restarts with memory incidents.
# See ``drakkar.watchdog`` for the file-format contract.
suspected_oom_kills = Counter(
    'drakkar_suspected_oom_kills_total',
    (
        'Incremented at startup when the previous run left a watchdog file '
        'without the CLEAN_EXIT marker — signature of SIGKILL / OOM-killer '
        'termination that prevented the normal shutdown path from running.'
    ),
)


# --- Webapp ---
#
# Observability for the synchronous-HTTP pipeline (the optional
# ``sources.http.enabled`` feature). Cardinality is bounded by:
#   * the configured client list (operator-controlled, typically <10 entries)
#   * a single fixed sentinel ``client='unauthenticated'`` for requests that
#     never matched a configured client (auth_failed / pre-auth gate hits).
# Status labels are drawn from a closed set:
#   ``ok | timeout | error | rate_limited | auth_failed | shutdown |
#   not_ready | capacity``.
#
# Why no separate ``webapp_rate_limited_total`` counter? Because
# ``webapp_requests_total{status='rate_limited',client=...}`` already
# answers "how many rate-limit hits per client" with no extra cardinality.
# Adding a parallel counter would just duplicate the data.

webapp_requests = Counter(
    'drakkar_webapp_requests_total',
    'Total webapp requests by client and outcome status',
    ['client', 'status'],
)

# Histogram buckets cover the documented webapp request budget
# (``request_timeout`` default 30s) plus a long-tail bucket so
# timeouts are visible without losing precision in the sub-second range.
# Mirrors the shape of ``sink_deliver_duration`` for sub-second work
# while extending out to 30s for full-pipeline executions.
webapp_request_duration = Histogram(
    'drakkar_webapp_request_duration_seconds',
    'Webapp request duration in seconds, labelled by client and outcome status',
    ['client', 'status'],
    buckets=(0.005, 0.01, 0.05, 0.1, 0.5, 1, 2, 5, 10, 30),
)

# In-flight gauge — incremented on runner entry, decremented in finally.
# Operators alert on ``drakkar_webapp_inflight > max_concurrent`` to spot
# semaphore-leak bugs (a permit accidentally held past response).
webapp_inflight = Gauge(
    'drakkar_webapp_inflight',
    'Number of webapp requests currently being processed by the runner on T1',
)

# Counter for requests whose result was discarded after T2's
# ``request_timeout`` budget elapsed. The runner increments this
# at each cancellation gate (post-execute and pre-on_http_request_complete)
# so a high rate indicates either a too-tight timeout or a slow
# subprocess pipeline.
webapp_dropped_after_timeout = Counter(
    'drakkar_webapp_dropped_after_timeout_total',
    'Webapp requests whose pipeline result was dropped after T2 already 504d to the client',
    ['client'],
)

# Configured rpm cap per client — informational gauge set once at
# WebApp startup. Lets operators see the deployed limits via the same
# Prometheus scrape they use for everything else, without having to
# read the YAML config file.
webapp_rpm_limit = Gauge(
    'drakkar_webapp_rpm_limit',
    'Configured rpm limit per webapp client (informational; set once at startup)',
    ['client'],
)


# --- Periodic tasks ---

periodic_task_runs = Counter(
    'drakkar_periodic_task_runs_total',
    'Total periodic task executions by name and outcome',
    ['name', 'status'],
)

periodic_task_duration = Histogram(
    'drakkar_periodic_task_duration_seconds',
    'Duration of periodic task executions',
    ['name'],
    buckets=(0.001, 0.01, 0.1, 0.5, 1, 5, 10, 30, 60),
)

# Outcomes: won, held_elsewhere, late, election_failed. A won slot also counts in the two metrics above.
periodic_cluster_slots = Counter(
    'drakkar_periodic_cluster_slots_total',
    'Cluster periodic task slots by name and outcome',
    ['name', 'outcome'],
)

periodic_cluster_mismatch_peers = Gauge(
    'drakkar_periodic_cluster_mismatch_peers',
    "Online peers of this worker's cluster whose cluster periodic task definitions differ",
)


class UnknownUntilSetGauge(Collector):
    """An unlabelled gauge that exports no sample until its value is known.

    A plain ``Gauge`` reads 0 from import, and a false 0 looks like a real
    reading (no free disk, no threads, no lag). This one exports its family
    with no sample until ``set`` or ``set_function`` gives it a value, and
    again when the function answers ``None``. It is registered on the default
    registry like any other metric.
    """

    def __init__(self, name: str, documentation: str) -> None:
        self._name = name
        self._documentation = documentation
        self._read: Callable[[], float | None] = lambda: None
        REGISTRY.register(self)

    def set(self, value: float) -> None:
        """Export ``value`` from now on."""
        self._read = lambda: value

    def set_function(self, read: Callable[[], float | None]) -> None:
        """Export what ``read`` answers at each scrape; ``None`` exports no sample."""
        self._read = read

    def describe(self) -> list[GaugeMetricFamily]:
        """The family with no sample, so the registry learns the name without reading the value."""
        return [GaugeMetricFamily(self._name, self._documentation)]

    def collect(self) -> Iterator[GaugeMetricFamily]:
        """The family, with one sample when the value is known."""
        family = GaugeMetricFamily(self._name, self._documentation)
        value = self._read()
        if value is not None:
            family.add_metric([], value)
        yield family


# --- Runtime health ---

loop_lag_seconds = Histogram(
    'drakkar_loop_lag_seconds',
    (
        'Event-loop lag per heartbeat tick: how late the runtime woke the '
        'monitor. Sustained values near runtime_health.warn_lag '
        'mean synchronous work is starving coroutines.'
    ),
    buckets=(0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)

runtime_health_state = Gauge(
    'drakkar_runtime_health_state',
    'Current runtime health state: 0=healthy, 1=degraded, 2=stalled',
)

# No sample with runtime_health.enabled false: the monitor never ran.
runtime_heartbeat_age_seconds = UnknownUntilSetGauge(
    'drakkar_runtime_heartbeat_age_seconds',
    (
        'Seconds since the last heartbeat of the runtime health monitor. '
        'A value at or above runtime_health.stall means the event loop is stalled now.'
    ),
)

loop_lag_peak_seconds = UnknownUntilSetGauge(
    'drakkar_loop_lag_peak_seconds',
    (
        'The largest event-loop lag of one heartbeat tick in the last 60 seconds. '
        'Compare it with runtime_health.warn_lag and runtime_health.stall.'
    ),
)

runtime_lag_episodes = Counter(
    'drakkar_runtime_lag_episodes_total',
    (
        'Lag episodes that ended, by verdict (blocked, cpu_bound, starved, inconclusive). '
        'An episode longer than runtime_health.max_episode counts once per part.'
    ),
    ['verdict'],
)


# --- Host and process (set at each resource_sample) ---

host_load = Gauge(
    'drakkar_host_load',
    'Host load average over the period (1m or 5m): runnable and uninterruptible tasks of the whole host',
    ['period'],
)

host_pressure_percent = Gauge(
    'drakkar_host_pressure_percent',
    (
        'Kernel pressure stall information, 10-second average: percent of time in which some '
        'or all non-idle tasks waited for the resource (cpu, io, memory)'
    ),
    ['resource', 'kind'],
)

cgroup_cpu_throttled_periods = Counter(
    'drakkar_cgroup_cpu_throttled_periods_total',
    'Enforcement periods in which the cgroup CPU quota descheduled this container',
)

cgroup_cpu_throttled_seconds = Counter(
    'drakkar_cgroup_cpu_throttled_seconds_total',
    'Time the cgroup CPU quota kept this container descheduled',
)

nfs_operations = Counter(
    'drakkar_nfs_operations_total',
    'NFS operations completed on the mount, by every process of the host that uses it',
    ['mount'],
)

nfs_rtt_seconds = Counter(
    'drakkar_nfs_rtt_seconds_total',
    (
        'Total server round-trip time of the NFS operations on the mount. '
        'rate of this metric over rate of drakkar_nfs_operations_total is the average round trip.'
    ),
    ['mount'],
)

nfs_retransmits = Counter(
    'drakkar_nfs_retransmits_total',
    'NFS requests sent again on the mount because the server did not answer in time',
    ['mount'],
)

# No sample until a host sample read it (Linux only; the sampler runs with the recorder on).
process_threads = UnknownUntilSetGauge(
    'drakkar_process_threads',
    'Threads of the worker process',
)

children_cpu_seconds = Counter(
    'drakkar_children_cpu_seconds_total',
    'CPU time (user and system) of the task subprocesses that ended and were reaped',
)

# No sample until a host sample read it: a false 0 would fire low-disk alerts.
storage_free_bytes = UnknownUntilSetGauge(
    'drakkar_storage_free_bytes',
    'Bytes free for this worker on the filesystem that holds storage.dir',
)

runtime_stalls = Counter(
    'drakkar_runtime_stalls_total',
    (
        'Stalls detected: the event loop went silent for longer than '
        'runtime_health.stall. Each one carries captured stacks '
        'in its runtime_stall flight-recorder event.'
    ),
)


# --- Offload pool ---
#
# BaseDrakkarHandler.offload() moves CPU-bound hook work onto a small
# thread pool so the event loop stays responsive. These three cover the
# operator questions: is offload being used right now (running), is the
# pool too small (queued > 0 for sustained periods), and how long do the
# computations take (duration, labeled by the hook that offloaded).

offload_running = Gauge(
    'drakkar_offload_running',
    'Offloaded computations currently executing on the offload thread pool',
)

offload_queued = Gauge(
    'drakkar_offload_queued',
    (
        'Offloaded computations waiting for a free offload-pool thread. '
        'Sustained non-zero values mean threads.offload is too small '
        'for how often hooks offload concurrently.'
    ),
)

offload_duration = Histogram(
    'drakkar_offload_duration_seconds',
    'Execution time of offloaded computations (queue wait excluded)',
    ['hook'],
    # Offloaded work is expected to be seconds-scale (that is why it was
    # offloaded); buckets reach further than handler_duration's.
    buckets=(0.01, 0.05, 0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120),
)


def start_metrics_server(config: MetricsConfig) -> None:
    """Start the Prometheus metrics HTTP server if enabled."""
    # Configured even with the server off: the histogram still feeds the
    # debug UI's metrics tab through the in-process registry.
    configure_task_label_histograms(config.task_label_histograms)
    if config.enabled:
        start_http_server(config.port)


# --- Framework metric names (for classifying framework vs user) ---

FRAMEWORK_PREFIXES = ('drakkar_',)


def discover_handler_metrics(handler: object) -> dict[str, MetricWrapperBase]:
    """Discover prometheus metrics declared as class attributes on a handler.

    Scans the handler's class hierarchy (MRO) for attributes that are
    instances of prometheus_client MetricWrapperBase (Counter, Gauge,
    Histogram, Summary, Info). Returns a dict of attribute_name → metric.
    """
    metrics: dict[str, MetricWrapperBase] = {}
    for cls in type(handler).__mro__:
        for attr_name, attr_value in vars(cls).items():
            if attr_name.startswith('_'):
                continue
            if isinstance(attr_value, MetricWrapperBase) and attr_name not in metrics:
                metrics[attr_name] = attr_value
    return metrics


def collect_all_metrics() -> list[dict[str, Any]]:
    """Collect a snapshot of all registered Prometheus metrics.

    Returns a list of dicts with name, type, help, source (framework/user),
    and current samples (label sets + values). Histograms are summarized
    as count+sum instead of listing every bucket.
    """
    result: list[dict[str, Any]] = []
    for metric_family in REGISTRY.collect():
        # skip internal python/process/gc metrics
        if metric_family.name.startswith(('python_', 'process_', 'gc_')):
            continue

        is_framework = any(metric_family.name.startswith(p) for p in FRAMEWORK_PREFIXES)
        source = 'framework' if is_framework else 'user'

        samples: list[dict[str, Any]] = []
        for sample in metric_family.samples:
            # skip _created and _bucket samples for compactness
            if sample.name.endswith('_created'):
                continue
            if sample.name.endswith('_bucket'):
                continue
            samples.append(
                {
                    'name': sample.name,
                    'labels': dict(sample.labels) if sample.labels else {},
                    'value': sample.value,
                }
            )

        result.append(
            {
                'name': metric_family.name,
                'type': metric_family.type,
                'help': metric_family.documentation,
                'source': source,
                'samples': samples,
            }
        )

    result.sort(key=lambda m: (0 if m['source'] == 'framework' else 1, m['name']))
    return result
