# Changelog

All notable changes to this project are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [3.7.3] - 2026-12-06

### Added

- Sinks: `max_retries` accepts the text `unlimited`, on a sink and in `sinks.defaults`. Such a sink has no retry budget: `on_delivery_error` is called after every failed attempt, and every `RETRY` runs another attempt, at least 1 second after the failure (the time the hook takes counts). The first `RETRY` marks the sink down. While it is down, one delivery retries, the other deliveries of the sink wait in line with no attempt, and the worker takes no new work; the first delivery that succeeds ends this. The circuit breaker of such a sink is not used. The loop also ends when the hook returns `DLQ` or `SKIP`, when a stop, a revoke or a request timeout cancels the delivery, and when every source message of the result has reached the DLQ meanwhile. For such a sink `DeliveryError.retries_left` is always `sys.maxsize`, and the log line `sink_delivery_retry` goes out at most once per sink per minute. A delivery that waited in line does not start when its message reached the DLQ meanwhile. New gauge `drakkar_sink_outage{sink_type, sink_name}`: 1 while such a sink is marked down. New log events: `sink_outage_started` and `sink_outage_ended`, each at most once per sink per minute.
- The pending budget can be held (`PendingBudget.hold`, `unhold`): while a hold is open no partition loop and no stream takes new work, whatever room there is. The wait is counted under `limit="tasks"` of `drakkar_window_admission_wait_seconds_total`.
- `DeliveryError.can_retry`: true when `RETRY` runs another attempt.

### Changed

- The load message of a bad sink `max_retries` is now `<path>.max_retries must be a whole number from 0 to 10, or unlimited`. A text that is not `unlimited` gets this message too.

## [3.7.2] - 2026-11-29

### Fixed

- Split: the reader of part results skips a result whose part number is above the limit of 16 777 216 parts, also when the job announced a larger part count. Before, such a record could make the worker try to allocate a very large buffer.
- Split: a `split-done` record whose part count is above the limit of 16 777 216 parts is ignored as malformed. Before, it was accepted, and `job.missing_parts()` could then run without end.
- Split: a `closed` record whose outcome is a list or an object is ignored as malformed. Before, the job table raised an error for it.
- Split jobs over HTTP: a status record whose `state` is not text, whose `duration_seconds` is an integer too large for a float, or whose result holds a number beyond the float range is ignored as invalid. A lone surrogate in a result is read as U+FFFD. Before, such records raised an error in the status follower, gave an answer that was not JSON, or answered 503. A lone surrogate in a handler result is written as U+FFFD, so the job ends normally. Before, the job failed with `response_failed`.
- Split: a topic whose `retention.ms` is below -1 gives the warning that its retention could not be read. Before, the start failed.
- A drain of a partition counts an offset that it does not wait for only once, also when the offset is out of the drain for two reasons (for example a split job that is open and whose end gave up). Before, such an offset was counted twice and a drain could end while other work was still running.
- Split: when the restore of a partition fails after its results partition was followed, the worker stops following that results partition.
- Split: `drakkar_message_parse_failures_total` counts a part that cannot be parsed under the partition number the worker shows for parts (`1000000 + n`), as the other metrics of a part do. Before, it used the partition of the parts topic, which has the same numbers as a source partition.
- Split jobs over HTTP: a request with another method on the job path answers 405 with `Allow: GET, POST`. Before, the header named only `POST`.
- Split jobs over HTTP: `updated_at` of a status record and of a status answer is written with the rounding of every other epoch time in JSON (the seconds times 1 000 000, rounded half to even). Before, about one time in eight could differ by one microsecond.
- Split: when the DLQ record or the `closed` record of a failed split cannot be written because of an error (not a refusal of the broker), the offset of the job is held: it never completes and no drain waits for it. Before, the offset stayed pending, and each later drain of that partition ran to its timeout.
- Docs: the counts of split hooks, metric families, topics and DLQ stages are right, and the agent page lists the state part `split` and the rules `split-job-near-timeout` and `split-partition-restoring`.

## [3.7.1] - 2026-11-25

### Added

- `logging.service_name` (default `drakkar`) sets the name of the service on every log line: the field `service_name` of the `json` and `console` formats, and `service.name` of the `ecs` format. It was always `drakkar` before. The name is 1 to 255 characters with no control character and no space at its start or end.

## [3.7.0] - 2026-11-25

### Added

- Split: the optional handler hook `part_key(message, part, index)` gives a part an affinity key. Parts with the same key go to one partition of the parts topic, the CRC-32 of the key modulo the partition count; `None` or an empty key keeps the even spread, and a raise or another type fails the job with stage `split` (docs page Split a Message Across the Fleet, section Keeping the parts of one entity on one worker).

### Changed

- `logging.ecs_namespace` takes free text: 1 to 255 characters with no space or control character, where it took only a lower-case identifier of at most 64 characters. Capital letters, hyphens and dots are allowed, for example `A.bcd.myteam_name`. A name with dots is written as one key. No part between dots may be empty, and the part before the first dot cannot be an ECS field name. Every name that was valid before is still valid and gives the same log lines. The load message for a refused name has a new text.

## [3.6.0] - 2026-11-23

### Added

- Split: HTTP jobs. A client can start a split job over HTTP and read its status and result later; the job survives a restart of any worker. The feature is off by default (docs page Split a Message Across the Fleet, section HTTP jobs).
  - The config block `split.http`: `enabled`, `status_topic`, `result_retention` (`24h`) and `max_response` (`64KiB`), with its load checks; env `DK_SPLIT__HTTP__<KEY>`. It needs `split.enabled`, but not `sources.http.enabled`. The config summary shows `split=http`. Every worker of the consumer group must set the block alike, and every worker must run a release with the feature before it is switched on.
  - With the feature on, a `POST` on `sources.http.path` checks the body with the input model of the handler, writes it to the source topic under the request id (headers `dk-origin`, `dk-request-id`, `dk-http-client`, `dk-deliver-sinks`; no header of the client), and answers `202`. A known id answers `200` with its status for the same client and `409` for another client. A `GET` with `?request_id=<id>` answers the status (`accepted`, `running`, `done` with the result, or `failed` with an outcome), only to the client that created the job; it is not rate limited. `arrange_http_request` and `on_http_request_complete` are not used then.
  - The status topic, which the operator creates with `cleanup.policy=delete`. Every worker with the feature on follows it into a map in memory; a missing topic fails the start, and a short retention or compaction logs a warning. The owner writes `running` records with the part counters, at most one every 5 seconds per job, and the end state; the source offset of an HTTP job completes only after its end state is acknowledged. A second message with the same id is a duplicate: no hook runs, and its job ends as `failed` with the outcome `duplicate` before its offset completes; when the status topic has no record of the first job yet, its `accepted` record is written and acknowledged first.
  - The handler hook `http_job_result(job)` builds the result of a job that ended normally; a failure gives `failed` with the outcome `response_failed`. `SourceMessage.http_job` (an `HttpJob`, exported by `drakkar`) and `SplitPart.deliver_sinks` tell the handler about the job. With `sources.http.deliver_to_sinks: false` (the default) the job writes to no sink; the DLQ still gets its records. The part header `dk-split-sinks` carries the switch.
  - The metrics `drakkar_split_http_jobs_accepted_total`, `drakkar_split_http_status_reads_total{status}`, `drakkar_split_http_jobs{state}` and `drakkar_split_http_status_write_failures_total`, the new `status` values `accepted`, `duplicate`, `conflict`, `unavailable`, `status_read` and `not_found` of `drakkar_webapp_requests_total`, the `hook` value `http_job_result`, and log events such as `split_http_enabled`, `split_http_status_restored`, `split_http_job_accepted`, `split_http_duplicate`, `split_http_message_unhandled` and `http_job_result_failed`.

### Changed

- Split: the split producer now treats a record batch that the broker refuses as too large as a final error; it was tried again before.

### Fixed

- Split: a record that the client delivered while the split producer closed could be reported as not delivered. On newer Python 3.13 releases a wait for a thread can end with no turn of the event loop, and the close failed the delivery reports that were still queued. A part whose result was delivered at a stop then ran again after a restart. The close now runs the queued reports first.

## [3.5.0] - 2026-11-22

### Added

- Split: a handler can cut one large source message into parts that every worker of the consumer group processes. The worker that owns the message calls one hook when every part has a result, delivers its answer, and only then commits the offset. Finished parts survive a restart of any worker. The feature is off by default; a worker with `split.enabled: false` does not change (docs page Split a Message Across the Fleet).
  - The root config section `split`, after `sources`: `enabled`, `connection`, `parts_topic`, `results_topic`, `parts_group`, `results_group`, `aggregate_sinks`, `job_timeout` (`24h`), `idle_timeout` (`0`), `max_attempts` (3) and `max_part_data` (`64KiB`), with their load checks; env `DK_SPLIT__<KEY>`. With `split.enabled: false` the load checks only the values of the section itself (the ranges, the two timeouts, the form of the `aggregate_sinks` entries); the checks that read other keys (the Kafka source, the connection, the configured sinks, four different topic names, the sink stages) run only with the feature on. The config summary line has the token `split=on` or `split=off` after `sources=[...]`. A change of `split.enabled` in `on_startup` is ignored and reported.
  - The handler hooks `split` (an async generator: one part per `yield`, a pydantic model or `bytes`), `part_data`, `aggregate` and `on_job_timeout`, the class attribute `part_data_model`, and their startup checks. With `split.enabled: true` the start fails for a handler that defines `part_data`, `aggregate`, `on_job_timeout` or `part_data_model` without `split`, and for a `split` method that is not an async generator. With `split.enabled: false` no split hook is checked, so a handler that has members with these names for its own use starts as before; a handler with a `split` method then logs `split_disabled` once. `drakkar` exports `JobAction`, `SplitJob`, `SplitPart`, `PartResult`, `PartDLQ`, `SinkCounts`, `SplitResultsUnavailable` and `SplitResultsExpired`. `SourceMessage` has a new field `split`, `None` for an ordinary message. `job.results()` reads the part results back from the results topic; a read that fails calls the hook again after 30 seconds, at most 20 times. A job that passes `split.job_timeout` or `split.idle_timeout` calls `on_job_timeout`, which by default sends the original message to the DLQ.
  - A split that yields nothing makes a local message: it runs on its worker, writes to no topic, and ends with one call of `aggregate`. A split that yields parts makes a job: the owner writes `open`, publishes the parts (at most 1000 not yet acknowledged, at most 16 777 216 parts), writes `split-done`, and takes the next message while the offset of the job stays pending. Later offsets of the partition are processed but not committed until the job ends. A job gives the reservation of its window in the pending budget back at its first part; the local messages of that window pass the admission again, as many as fit at a time, so the pending limits are passed by at most one message. The ends of local messages (`aggregate` and the aggregate sinks) are capped like finished parts that wait for their result: at twice `executor.window_size`, at least 16, the partition takes no further message.
  - Two internal topics that the operator creates: the parts topic, read by every worker in the group `split.parts_group` through a second internal source, and the results topic, with the partition count of the source topic, read by a job tracker without group membership that commits its positions under `split.results_group`. A `result` record whose part number or counters are not whole numbers of 0 or more is ignored as malformed. A missing topic, or a results topic with another partition count, fails the start; a short or unreadable retention logs `split_topic_retention_short`. The fixture `tests/fixtures/split_contract.json` pins the records and headers of both topics.
  - A part runs the usual pipeline and the part sinks; it never writes a DLQ record, and its parse failure, `arrange` error, stream error or `dlq` outcome go into its result. Its offset completes only after its result is acknowledged; a result write that fails is tried again after 1, 2, 4 ... 30 seconds, and a partition takes no new part while too many of its results wait.
  - After a restart the new owner restores the jobs of each assigned source partition from the results topic before the partition starts: it does not split a job that has `split-done`, starts the next attempt of one that has not (at most `split.max_attempts`; a new attempt that yields no part fails the job with a DLQ record of stage `split`), completes the offset of a closed one, and closes as `orphaned` a job whose source message no longer arrives: the source gave the worker a later message of the partition and never this one. A message that the worker received and could not begin (it failed to parse, or the partition loop failed in the middle of its window) never makes an orphan; its job stays open for the next worker that receives it. The idle timeout counts from the later of the time in a result record and the time the owner read it, so a part worker with a slow clock cannot fire it early. A stop or a revoke cancels a split and writes `split-cancelled`, which does not count as an attempt. A revoke runs against one deadline of `executor.drain_timeout`: it releases all its split partitions at once, so a client that hangs holds the rebalance for one time limit, not for one for each partition. The worker that holds a message follows the results topic, so two owners of a short overlap agree on the current attempt. The source offset of a job completes only after the job tracker of the owner has read the `closed` record back from the results topic, so a record that another owner's newer attempt made void completes nothing. The aggregate sinks can receive the result of a job twice: after a restart of the owner between the aggregate sinks and `closed`, and while two owners overlap; they must accept repeats. `drakkar_split_jobs_total` has the outcome `superseded` for an attempt of this worker that a newer attempt of another worker replaced; it is not an end of the job. When the job tracker cannot apply a `closed` record of its own worker, the owner completes nothing, logs `split_closed_unreadable`, and ends the job once more.
  - With `split.enabled`, each sink is a part sink or an aggregate sink (`split.aggregate_sinks`); `depends_on` stays inside one stage, and a result that names a sink of the other stage is not delivered.
  - Two new DLQ stages, `split` and `aggregate`, for the `dk-stage` header, the `stage` label of `drakkar_dlq_records_total` and the `--stage` option of the replay tool. In the DLQ record of a job the failed part with the lowest number decides: its `dlq` outcome gives the stage and the facts when it has one, else the stage is `aggregate` with `part <n> failed: <error>`. `dk-delivered-sinks` names the part sinks that delivered.
  - The metrics `drakkar_split_jobs_open`, `drakkar_split_oldest_job_age_seconds`, `drakkar_split_parts_expected`, `drakkar_split_parts_received` (the parts and the parts with a result of the open jobs whose split has finished), `drakkar_split_restoring_partitions`, `drakkar_split_jobs_total{outcome}`, `drakkar_split_job_duration_seconds`, `drakkar_split_parts_published_total`, `drakkar_split_parts_processed_total{outcome}`, `drakkar_split_results_received_total`, `drakkar_split_results_ignored_total{reason}`, `drakkar_split_result_write_failures_total` and `drakkar_split_restore_duration_seconds`, the `hook` values `split`, `part_data`, `aggregate` and `on_job_timeout` of `drakkar_handler_duration_seconds`, and log events of category `split` such as `split_enabled`, `split_job_opened`, `split_job_done`, `split_job_closed`, `split_job_timed_out`, `split_failed`, `aggregate_failed`, `split_result_write_failed` and `split_restore_finished`. Everything the worker shows about partition `n` of the parts topic (metric labels, log fields, recorder rows, `/readyz`, the agent state part `partitions`) uses the number `1000000 + n`; the worker-level gauges without a partition label describe the source topic only.
  - A detach leaves both consumer groups and an attach joins both; the debug consume pause holds both consumers. The handler's `on_assign` and `on_revoke` hooks concern the source topic only. The Message Probe runs a message of a splitting handler as an ordinary message.
  - Operator view of split jobs (API contract v1.34): `GET /api/v1/debug/split` lists the open jobs and the followed partitions of a worker (also with CORS for peers); `capabilities.split` in `/api/v1/identity`, `features.split` in the registry card and `split` on the `Worker` rows tell which workers split. Tasks of parts carry the labels `split_job` and `split_part` (`local` for a local message), so the Trace page finds a job by label. New gauges `drakkar_split_parts_expected` and `drakkar_split_parts_received`. The agent state has the part `split`, and two new diagnose rules, `split-job-near-timeout` and `split-partition-restoring`, make 16. A job is near its timeout when its time left is below `min(max(0.1 × T, 300 s), 0.25 × T)`.
  - Agent registry entries for the `split` keys and metrics. The advice of `split.enabled` says that the retention of both topics must be longer than `split.job_timeout`, and longer than the longest job when `split.job_timeout` is `0`.
  - The harness scenario `scenario-split.sh` with three split workers (profile `split`): against a real broker it checks a split and a local request, kills of a worker and of the owner (after and during the split), a part with a `dlq` outcome, a job timeout, a rolling restart, a detach of the owner and a paused broker, each with the summaries, the DLQ topic and the committed offset; a failed read of a topic fails a check, and the commit time is read from `__consumer_offsets`.

### Changed

- For a worker with `split.enabled: false` three things are new: the config summary line of the start has the token ` split=off` after `sources=[...]` (change a parser of that line), the `drakkar_split_*` metric families exist with the value 0, and the root config accepts a `split` section, of which only its own values are checked. The handler is not checked for the new hook names, so a handler that has its own `split`, `part_data`, `aggregate`, `on_job_timeout` or `part_data_model` starts as before; one with a `split` method logs `split_disabled` once.
- With `split.enabled: true`, consumers of the DLQ topic can see two new values of the `dk-stage` header, `split` and `aggregate`, and the config summary line has the token ` split=on`.
- A window whose first message fails with `sources.kafka.on_parse_error: raise` leaves every offset of that window pending, not only the offset of the failed message. The commit could not pass the failed message before either; the pending count of the partition is higher.

## [3.4.0] - 2026-11-20

### Added

- `depends_on_wait` on a sink instance: a fixed wait between the sinks of `depends_on` and this sink (`depends_on_wait: 500ms`, from `0` to `1h`, default `0`). When every dependency of a result has finished and at least one of them delivered payloads, the sink starts after the wait. Use it when the data of a dependency needs time to become visible, for example on a read replica. There is no wait when no dependency delivered anything, and none before a retry. The load refuses a value above `0` without `depends_on`, and a value that is not shorter than `executor.drain_timeout`, because a stop waits for a delivery only that long. See Sinks, Waiting after the dependencies.

### Fixed

- The delivery check of the integration harness (`just verify-delivery`) no longer reports late requests as lost. It took a row count that stood still for 5 seconds as the end of the drain, but the last messages of a backlog arrive tens of seconds apart. It now waits until every produced request has its row, up to `--wait-seconds`. The scheduled `Integration` workflow runs `integration/verify-after-drain.sh`, which waits for a consumer lag of 0 first; the limits of that script can be set with `PRODUCER_DONE_LIMIT_SECONDS` and `DRAIN_LIMIT_SECONDS`.

## [3.3.0] - 2026-11-19

### Added

- `probe.is_active()` (`from drakkar import probe`) answers whether the current code runs as part of a Message Probe run. It is true in every handler hook that a probe calls, and in a task or an `offload` thread that such a hook starts; it is false in the pipeline. Use it to keep a probe from an effect that the framework cannot see, such as a call that changes another service. See Probe User Details.

## [3.2.0] - 2026-11-17

### Added

- Detach: a running worker can leave its Kafka consumer group for a bounded time and join it again without a restart (docs page Detach from the Consumer Group).
  - The config block `sources.kafka.detach` (`enabled`, `max_detached`, `min_attached`, `default_duration`, `max_duration`, `cooldown`, `lease`) and the switch `ui.detach_enabled`, both off by default. The load fails when detach is on with the Kafka source and `autodiscover` is off, when `default_duration` is above `max_duration`, and when the UI switch is on without the feature. The checks run again after `on_startup`.
  - The handler members `detach()`, `attach()`, `detach_state` and `request_stop()`, and the types `DetachResult`, `AttachResult`, `DetachState` and `DetachOrigin`. A `detach()` made as part of a partition's work, also through `asyncio.gather` or `wait_for`, answers `inside_pipeline_hook` at once. Inside a Message Probe run `detach()` and `attach()` answer `probe`, and `request_stop()` only logs `stop_request_suppressed`.
  - The budget: `max_detached` lease slots per cluster and consumer group in the election store (scopes `<cluster>/detach.<group key>_<i>`), with a caller and a breaker of their own (`feature="detach"`). A detach checks the group size before and after it takes a slot, so at least `min_attached` other workers stay attached. The worker attaches again at the deadline, when the lease is lost, when too few workers of the group stay attached, or on request. A join that fails is tried again every 5 seconds. Every failure ends with the worker in its group and the slot released. At a stop the slot is given back right after the sources stop, before the recorder stops.
  - `request_stop(reason, exit_code)` logs `stop_requested`, shuts the worker down as a signal does, and the process exits with `exit_code`.
  - The registry card has `features.kafka` (the consumer group, `detached`, and the two limits when detach is on), and rows of `/api/v1/workers` have `detached`. The card is published when a detach starts, so peers count the worker as detached while its partitions drain. A detach that replaces the deadline or the origin of a detached worker logs `detach_extended` and publishes the card.
  - The UI routes `GET /api/v1/debug/detach`, `POST /api/v1/debug/detach` and `POST /api/v1/debug/attach` (contract v1.33). The POST routes need `ui.detach_enabled`, answer 202 at once, and show the outcome later in `last_request`; they answer 503 when the main loop does not answer within 5 s, and such a request is not started later; only one whose start was already running at that moment still takes effect.
  - The metrics `drakkar_detached`, `drakkar_detach_requests_total{origin,outcome}` and `drakkar_attach_total{cause}`, the recorder events `worker_detached` and `worker_attached` (34 event names), and log events such as `detach_refused`, `detach_lease_unconfirmed`, `detach_join_failed`, `detach_undone` and `detach_config_mismatch`. `drakkar_consumer_idle_seconds_total` does not count time out of the group.
  - The agent state part `detach`, the diagnose rule `worker-detached`, and registry entries for the concept, the keys, the metrics, the events, the routes and the recipe `worker-detached`.
  - The fixture `tests/fixtures/detach_contract.json` pins the slot scopes and the closed sets of states, origins, answers, causes and actions, and `tests/fixtures/fleet_card.json` has cards with `features.kafka`, detach off and on.
  - The harness scenario `integration/scenario-detach.sh`, and the periodic task `detach_on_request` of the harness handler as an example of a handler detach. The scenario ends every failure with a FAIL line that names the cause, and it allows a store answer of up to 2 s and an outcome that cannot be read once.
- The handler surface of the streaming arrange hook: the model `TaskGroup` (`ExecutorTask.group`, `MessageGroup.groups`), the hooks `arrange_stream` and `on_group_complete`, the class attribute `group_labels`, and their startup checks. The worker does not call the new hooks yet. A handler class that has no method of a completion hook now reads as not implementing it, and `hook_flags` of the live overview has the key `group_complete`.
- The recorder event `group_complete` (the vocabulary has 32 names), `group_index` in the `arranged` metadata and `group_count` in the `message_complete` metadata for a stream, and the histogram `drakkar_stream_group_tasks`. The help text of `drakkar_pending_bytes` now names `on_group_complete`. Nothing writes the new event or observes the new metric yet.
- The partition loop runs a stream handler: it takes one message at a time, starts each yielded group at once, calls `on_group_complete` when the tasks of a group end, and calls `on_message_complete` after the stream ends and every group has finished. The Kafka source logs `arrange_stream_enabled` at start for such a handler. The collect callback now returns the outcome of each sink.
- A stream handler is admitted against the pending budget group by group: before each pull the loop waits for room and reserves one group's estimate. A group's reservation is the group average, and `executor.window_size` has no effect on it. A group larger than `executor.max_pending_tasks` still runs when its turn comes. The loop gives other work a turn after each 256 tasks of small groups. A replacement task that `on_error` returns for a stream task covers the same message as the task it replaces.
- How a stream ends. An error of the generator logs `arrange_stream_failed`, closes the generator and reaches the loop supervisor; the started groups finish, and the offset stays uncommitted. A DLQ outcome stops the pulls and closes the generator; the message hook still runs. A stop or a revoke while the stream is open cancels the pull and the tasks of that message, then closes the generator, and logs `arrange_stream_abandoned`; its offset stays uncommitted and the drain does not wait for it. At a stop, the tasks still running for a failed stream are cancelled (`arrange_stream_tasks_cancelled`). A close that fails or takes more than 5 seconds logs `arrange_stream_close_failed`. All pulls of one stream run in one context, so a context variable that the generator sets lives across its yields.
- The Message Probe runs a stream handler. It runs the first 5 groups, calls `on_group_complete` for each and `on_message_complete` with them, and always closes the generator. The report has `groups` and `stream_truncated` for such a handler only. An error of the generator is reported on the arrange stage, and the groups that ran stay in the report.
- Documentation of the streaming arrange hook (the Fan-out page section "Streaming a large message", the handler reference, backpressure, data flow and log events), and agent registry entries for it: the concepts `arrange-stream`, `task-group`, `completion-hooks` and `failure-outcomes`, the recipes `choose-arrange-form` and `configure-failure-handling`, and the stream log events. The description of `executor.max_pending_bytes` now names `on_group_complete`.
- The docs page Pipeline Map: choose an input form (`arrange`, `arrange_stream` or the HTTP source) to see which hooks run, and choose a step to see what can fail there, what decides, and what happens to the offset. A test checks its data against the handler, the config metadata and the accepted policy values. The registry concept `completion-hooks` now says that the HTTP source calls no `on_task_complete` and calls `on_message_complete` only with `sources.http.deliver_to_sinks`, and `pending-budget` says that the stream warm-up counts the first 3 pulls, empty ones included.
- A stream whose message has a delivery that could not be confirmed (its offset will stall) stops pulling groups, as for a DLQ outcome. `on_group_complete` gets its own copies of the result and error lists. A task result of a stream that is open at a stop is not delivered.
- The harness scenario `scenario-arrange-stream.sh` with a stream worker (profile `stream`): it checks that the pending tasks stay at most one group above the limit, that every group and message record arrives in order, and that a restart in the middle of a message runs the message again from its first group.

### Changed

- A revoke of the last partition ends a backpressure pause of the Kafka source, so the next assignment does not start paused. This holds for every Kafka worker, also with detach off.
- `BaseDrakkarHandler` has the new methods `detach`, `attach`, `detach_state` and `request_stop`. A handler class that already defines its own attribute with one of these names hides the framework method of the same name.
- In the own archive scope, retention now also deletes the archives of other worker names of the cluster, and their sealed files, once their window is older than `recorder.archive.retention`. Before, the files of a name that stopped for good (an old pod name, or a dead worker's folder that the orphan pass sealed) stayed for ever. A deleted sealed file logs `recorder_sealed_expired`.

- Internal: the task run, window, shutdown and probe layout code is split into smaller functions, and a test keeps the lower layers of the package from importing the upper ones. No behaviour, config, metric or log event changes.

### Fixed

- The startup warning `ui_unauthenticated` now names the debug consume-pause routes and the detach routes when they are on. Before, it said that every endpoint still served was read-only.
- A stop with no shutdown time left now counts and logs the rows that the recorder's Postgres writer drops (`drakkar_recorder_postgres_dropped_rows_total{reason="shutdown"}`, `recorder_postgres_rows_dropped`). Before, a writer thread that was slow to wake was stopped before its final stage ran, and the rows were dropped with no count and no log line.
- Update `dnspython` to 2.9.2. This version fixes the advisory CVE-2026-128089 that `pip-audit` reports for 2.9.1.
- A worker that restarts while another worker's orphan pass removes its old folder no longer holds its owner lock on a deleted file. The lock is taken again on the file that is at the path.
- A group note that is a `float` must be finite. A `NaN` or infinite note is removed like a note of a wrong type, with the same `group_notes_invalid` error line. Before, such a note made the Message Probe answer 500, because JSON has no text for it.
- Docs: the pipeline map now says that a delivery stall closes the stream of an `arrange_stream` handler, and the configuration page says that the startup warning names the consume-pause and detach routes.

## [3.1.0] - 2026-11-11

### Breaking

- `logging.message_identity` and the handler hook `message_identity()` are removed. Every message now has a request id instead (see Added); a config that still has `logging.message_identity` fails the load as an unknown key. See the upgrade notes.
- The handler hook `http_request_id(req, headers)` is replaced by `request_id(msg)`, which serves Kafka messages and HTTP requests. For an HTTP request `msg` carries the request headers, the raw body and the parsed request. An answer that is not a valid id, or a hook that raises, no longer answers 500: the request gets a generated id, and the worker logs `request_id_hook_failed`.
- A generated request id has a random part per process: `req_20261111T093000_3f9a1c2e_0042`. Before, two workers could generate the same id.

### Added

- Every Kafka message gets a `request_id`, as every HTTP request did: generated by default, or the answer of the handler hook `request_id(msg)`. It is in `msg.request_id`, in every log line written while the message is processed (a list on lines that cover several messages), in `task.request_id` and the task label `request_id` (ids of several messages joined with `,`), in the recorder rows and in the `dk-request-id` header of the message's DLQ record.
- `logging.ecs_namespace` (default `drakkar`) names the object that holds every non-ECS field in the `ecs` format, for example your product name. `logging.ecs_request_id_at_root` (default false) also writes `request_id` at the root of each `ecs` line.

## [3.0.3] - 2026-11-11

### Added

- `logging.message_identity` writes one value that identifies the incoming message into every log line of its processing: arrange, its tasks, its hooks, its deliveries and its DLQ record. The value comes from the message key, a header or a field of the JSON value (`source`), or from the new handler hook `message_identity(msg, configured)`. A line that covers several messages carries a list. Each task also gets the value as a label, so the search by label finds the message. Off by default.
- `logging.format: ecs` writes each log line as JSON in the Elastic Common Schema: `@timestamp`, `log.level`, `message`, `ecs.version`, `log.logger`, `service.*`, and `error.*` for a logged exception. Every other field goes under `drakkar`, so a field such as `error` or `source` never clashes with an ECS object. `json` keeps its keys.

### Fixed

- The recorder's Postgres writer writes its log lines (`recorder_postgres_rows_dropped` and the others) on its own thread before it goes on. Before, it handed each line to a pool thread that the stop did not wait for, so a drop line could come after the stop ended, or be lost at exit.
- Every log line now carries `worker_id`, `consumer_group` and `service_version`. Before, most lines lost them: the fields were bound in a context variable, and lines from librdkafka callback threads and the tasks they start ran in an empty context.
- The warnings that the app logs while it is built (missing link bases, unknown docs anchors, `app_config_loaded`) are written after logging is set up, in the configured format. Before, they came out as console text before the first JSON line. A program that drives the app without `run()` calls `app.emit_startup_log()` after its own logging setup.
- The docs and code comments no longer say that the `json` log format is ECS-compatible. Its keys (`timestamp`, `level`, `event`) are not ECS; use `ecs` for Elastic.

## [3.0.2] - 2026-11-09

### Added

- A new `agent` config section with `enabled`, `auth_token` and `include_payloads`. The summary line shows `agent=on` or `agent=off`. With `agent.enabled` and no token, the worker logs `agent_surface_unauthenticated`.
- A knowledge registry in `drakkar/agentdocs/` explains the concepts, config keys, metrics, recorder events, routes, recipes and diagnose rules of the framework. Tests check that every metric, recorder event and API route has an entry.
- The API server answers `GET /api/v1/agent` (the index), `/api/v1/agent/manual`, `/api/v1/agent/config` and `/api/v1/agent/metrics` when `agent.enabled` is true, also with the UI off. The config route shows each value with its origin (`default`, `yaml`, `env` or `on_startup`) and masks every secret.
- The API server answers `GET /api/v1/agent/state` (health, budget, partitions, sinks, recorder, autodiscover and the last 20 failed tasks) and `GET /api/v1/agent/diagnose` (13 rules that find a stalled loop, a full budget, a dead partition, an open sink breaker, a growing lag and more). Task output text is in the state answer only with `agent.include_payloads: true`.
- A handler can add its own agent notes with `agent_notes()`: business concepts, recipes, notes for its metrics and `app` keys, and diagnose rules. A handler rule runs on its own thread with a limit of 1 second, so a slow rule never holds the API server or the loop.
- The agent config route masks the same secret-like key words as the UI config reference (`passwd`, `auth`, `private`, `cert` and `salt` too). The error text of a failed diagnose rule is cut to 500 bytes, and diagnose and handler rules never read task output text.
- The `drakkar-agent` command (also `python -m drakkar.agent`) prints the agent manual, the effective config of a file and the agent reference page with no running worker. The docs have a new page, Agent Surface, and the generated page Agent Reference.
- The integration harness has a new scenario, `scenario-agent.sh`. worker-1 and `headless-recorder` turn the agent surface on with a token. The scenario checks the 404 and 401 answers, the index, a manual topic, the state, diagnose with every rule, and the masked config.
- The `task_failed` event metadata has two new keys: `kind` (`nonzero_exit`, `timeout`, `launch_failure` or `internal`) and `source_offsets` (the Kafka offsets of the task; not for an HTTP task).

### Fixed

- The upgrading guide now names the new key `recorder.sqlite.max_queue` and says that task output counts toward `executor.max_pending_bytes` while its hooks and sink delivery run.
- A `storage.dir` changed in `on_startup` no longer moves the recorder and cache files out of the folder the owner lock holds. The change is still reported as ignored.
- A slice request with a whole-number parameter of thousands of digits (`max_rows`, `partition`, `offset_from`, `offset_to`) now answers the rule's 400 instead of a server error.
- A slice source whose read stops part way (the time limit, or a source that cannot be read after its first batch) now lists in `slice_sources` the rows it wrote. After such a stop of the memory store, the table read leaves room for the memory rows already written, so it no longer ends early and loses rows. A temp slice file whose settings fail is removed.

## [3.0.1] - 2026-11-09

### Security

- Update `certifi` to 2026.10.23, `dnspython` to 2.9.1 and `pymongo` to 4.18.3. These versions fix the advisories that `pip-audit` reports for the earlier versions.
- `just audit` now checks the locked dependencies of every group. It no longer checks the tools of `pip-audit` itself.

## [3.0.0] - 2026-11-09

Changes since 2.4.0. `docs/upgrading.md` has a row for every 2.4.0 config key,
the steps of the upgrade and the changes of behaviour.

### Breaking

- **One config layout.** Every section and key has its final name. Unknown keys
  fail the load: one message lists every unknown key from the YAML file and the
  `DK_*` environment, with a suggestion when a valid key is close. A config model
  built in code refuses an unknown keyword too, and `PostgresConnectionConfig`
  takes only `schema`. The main moves:
  - Names: `worker.name_env`, `worker.name` (a literal worker name),
    `cluster.name` and `cluster.name_env`.
  - Executor and threads: `executor.task_timeout`, `executor.drain_timeout`,
    `executor.max_stdout`, `executor.max_stderr`; `threads.io` and
    `threads.offload` (`null` derives the size, `0` fails the load).
  - Services are declared once under `connections` (`kafka`, `postgres`, `mongo`,
    `redis`, `consul`). The root `kafka:` section is gone. The Kafka source, the
    DLQ and every Kafka, Postgres, Mongo and Redis sink name an entry with
    `connection` (default `main`), and an entry that is not declared fails the
    load. A sink keeps its own client or pool. A sink's or the DLQ's
    `client_config` is merged after the connection's. The key prefix of a Redis or
    Consul connection is `state_prefix`. The `kafka_brokers` column of
    `worker_config` holds the brokers of the source's connection.
  - Sources: `sources.kafka.max_poll_interval`, `session_timeout`,
    `heartbeat_interval` and `startup_align` (`enabled`, `min_wait`, `interval`);
    `sources.http.deliver_to_sinks`, `request_timeout` and `max_body`.
  - Sinks: `sinks.defaults` holds `on_failure`, `max_retries`, `delivery_timeout`,
    `breaker_failures` and `breaker_cooldown`, and a sink may give any of them.
    `sinks.delivery_timeout_seconds` and `sinks.circuit_breaker` are gone. Each
    policy is resolved when the worker is constructed, so a change of these keys
    in `on_startup` is ignored and logged as `on_startup_config_change_ignored`.
    `sinks.kafka.*.flush_timeout` and `sinks.http.*.request_timeout` take units.
  - DLQ: `dlq.enabled`, `dlq.provider` (only `kafka`) and `dlq.connection`;
    `dlq.brokers` and `dlq.security` are gone. With `dlq.enabled: false` a `dlq`
    outcome follows `dlq.on_send_failure`.
  - API server: the root section `api` (`enabled`, `host`, `port`, `public_url`).
    With `ui.enabled: false` the worker serves `/healthz`, `/readyz` and
    `/api/v1/peer/cache/changes`; every other route answers 404 (a WebSocket
    handshake on `/ws` answers 403), and no bundle is fetched.
    `api.enabled: false` starts no server. `ui.enabled` and
    `autodiscover.enabled` each need `api.enabled`. `UIServer` is `APIServer`,
    and `DrakkarApp.ui_url` is `api_url`.
  - UI: `ui.allowed_origins`, `ui.probe.enabled`, `ui.probe.max_writes`,
    `ui.probe.max_total_size`, `ui.prometheus.*`, `ui.ws_min_duration`,
    `ui.consume_pause.durations` and `ui.timeline.max_age` (whole minutes).
    `logging.min_task_duration` replaces `ui.log_min_duration_ms`.
  - Recorder: the root section `recorder` (`enabled`, `provider`,
    `flush_interval`, `max_buffer_rows`, and the blocks
    `memory`, `capture`, `annotations`, `sqlite`, `postgres`, `archive` and
    `search`). `ui.recorder.*`, `history.*` and `ui.trace.*` are gone;
    `ui.expose_env_vars` is `recorder.capture.env_vars`; `shared.dir` is
    `storage.shared_dir`. `ui.enabled` does not decide the recorder: a worker
    with the UI off records into `storage.dir` or Postgres, seals and archives,
    with no memory store. `recorder.provider` is `sqlite` (default) or
    `postgres`; with `sqlite` an empty `storage.dir` fails the load. With
    `recorder.enabled: false` the worker records nothing durable.
  - Autodiscover: `fleet.registry` is the root section `autodiscover`, off by
    default, with `enabled`, one `provider` for the registry and the election
    (`filesystem`, `postgres`, `redis` or `consul`), `connection`, `heartbeat`,
    `refresh`, `offline_after` (default `1m`; it was 30 s), `prune_after` and one
    `resilience` block. The `filesystem` provider needs `storage.shared_dir` and
    keeps its cards in `<storage.shared_dir>/fleet`. With autodiscover off a
    worker publishes no card, reads no peers and runs no election, and a
    declared cluster task fails startup. The registry runs with the UI off.
  - Cache exchange: `fleet.cache_exchange` is `cache.exchange`. With autodiscover
    off it does nothing and logs `cache_exchange_off_no_autodiscover` once.
    `CacheEngine` takes no `exchange` argument. `cache.max_memory_entries: 0`
    means no cap.
  - Resilience blocks use `timeout`, `max_retries`, `backoff`, `max_backoff`,
    `breaker_failures` and `breaker_cooldown`.
- **Durations and sizes carry their unit in the value.** A duration is text such
  as `30s`, `2h45m` or `500ms`; a size is text such as `64KiB` or `256MB`. A bare
  number other than `0` fails the load, and so does a value that is not a whole
  number of the unit a key counts in. A value outside the range of its key fails
  with the range and the value in the same form:
  `recorder.memory.max_size must be from 16MiB to 512MiB, got 600MiB`.
- **Environment variables.** A `DK_` segment at a sink or connection name reaches
  the YAML name whose lower-case form with `-` replaced by `_` equals it, so
  `DK_SINKS__POSTGRES__MAIN_DB__POOL_MAX` changes `sinks.postgres.main-db`; two
  matches fail the load. `load_config` reads upper-case `DK_` names only. A JSON
  text for a list or map field is the whole value
  (`DK_RECORDER__CAPTURE__ENV_VARS='["A","B"]'`), and `DK_APP` is refused like
  `DK_APP__*`.
- **The summary line has a new form.** `api=<port|off> ui=<on|off>` replaces
  `ui=on:<port>`, `recorder=` is always printed, `autodiscover=<provider|off>`
  replaces `fleet=`, and `dlq=` is `on`, `off`, a topic, or `unconfigured` for a
  DLQ that is on with no topic.
- **API contract v1.28** (2.4.0 served v1.23). `/api/v1/workers` rows gain
  `cluster_tasks_hash`, `cluster_tasks_match` and `ui_enabled`;
  `/api/v1/debug/periodic` groups gain `scope`; `/api/v1/debug/databases` shows
  the memory store as its first row; `/api/v1/debug/download-live` takes
  `source=memory` or `source=file`; `trace?history=1` on a worker with the
  `postgres` recorder reads the table and can answer 503
  `{"detail": "history search failed"}`; a DLQ record read through the API
  carries the `dk-` headers; `GET /api/v1/identity` gains `capabilities`; the
  recorder events `message_dlq` and `sink_not_started` are new, and `sink_error`
  gains `action`. The `throughput` frame of `/ws` is gone.
- **The DLQ record is the original message, and every sink declares a failure
  policy.** A DLQ record is the failed source message: its key and value
  unchanged, its own headers (minus any `dk-` header), then `dk-` headers with
  the failure facts (`dk-record-version`, `dk-stage`, `dk-error`, `dk-sink`,
  `dk-attempts`, `dk-source-*`, `dk-worker` and more). The JSON body with
  `original_payloads` is gone, so every consumer of the DLQ topic must change.
  The replay tool never republishes a record without `dk-` headers and counts it
  as `skipped_old_format`. `DLQMessage` and `ParseFailurePayload` are removed,
  `DLQSink.send` takes a `DLQRecord`, `read_dlq_entries` yields `DLQEntry` (key,
  value, headers, partition, offset), and `SourceMessage` has `headers`.
  `sinks.http.<name>.max_retries` is the shared retry budget: the default is 2
  (it was 3), and a value above 10 fails the load. A raising
  `on_delivery_error` applies the sink's declared `on_failure` and logs
  `delivery_error_hook_failed`. With the circuit open the declared `on_failure`
  decides. After a message's first DLQ record no later result of that message
  is delivered. A window result cannot reach the DLQ: there `on_failure: dlq`
  acts as `skip` with `window_delivery_not_dlq`.
  `drakkar_dlq_dropped_payloads_total` counts source messages. The HTTP
  response's sink summary reports `<type>/<name>: not started` and
  `<type>/<name>: failed, no DLQ record`. `dlq_message_sent` and
  `dlq_send_failed` carry `stage`, `sink` and `value_bytes`;
  `dlq_payload_serialization_fallback`, `webapp_on_delivery_error_failed` and
  `webapp_sink_dlq_send_failed` are gone. `scripts/replay_dlq.py` republishes
  each record's key, value and source headers, takes `--stage`, and its summary
  has `skipped_old_format` instead of `skipped_invalid`. See
  `docs/upgrading.md` ("The DLQ record").
- **The archive runs at slots and has two scopes.** `recorder.archive` holds
  `enabled`, `window`, `due_after`, `retention`, `merged_retention`,
  `interval` or `cron` (one archive slot every hour by default), `lease` and
  `sweep_after`. The pass runs at its slots, not after each rotation. With
  `autodiscover` on and `storage.shared_dir` set it covers the whole cluster,
  and one worker per slot wins the election. In every other case each worker
  archives only its own sealed files into `<cluster>-<worker>-<from>__<to>.db.gz`,
  with no election; this scope needs a stable worker name, and a generated one
  logs `archive_own_scope_unstable_worker_name`. The `filesystem` lock is
  `tasks/<cluster>/history.archive.lock` in the shared folder (2.4.0 used
  `history/<cluster>/.archive.lock`), so upgrade with the whole fleet stopped,
  or turn the archive off on every worker during a rolling restart.
  `drakkar.recorder.task_lock.TaskLock` replaces `ArchiveLock`;
  `recorder_archive_lock_taken_over` and `recorder_archive_lock_put_back_failed`
  are `periodic_lock_taken_over` (field `scope`) and
  `periodic_lock_put_back_failed`, in category `periodic`. `EventRecorder` takes
  no election arguments, `run_archive_pass` takes a `fence` or `only_worker`, and
  `EventRecorder.stop` takes `reserve_seconds=`. A lease is refreshed at a third
  of its length, at most every 60 seconds.
- **`@periodic` takes `interval` instead of `seconds`.** Write `@periodic(30)` or
  `@periodic(interval=30)`; `seconds=` raises `TypeError`. The decorator checks
  the method name (1 to 64 characters of `a-z`, `0-9` and `_`, not starting with
  a digit) and the schedule at import, and raises `PeriodicRuleError` (a
  `ValueError`). `run_periodic_task` takes `interval=` or `cron=` as keywords.
- **Plugins are removed.** There are no custom sinks and no custom registry
  providers: `sinks.custom`, `CustomPayload`, `CollectResult.custom`,
  `SinkRegistry`, the entry-point groups `drakkar.sinks` and
  `drakkar.registry_providers`, `fleet.registry.plugin_options`, the
  `fleet_registry_entry_point_*` log events and the registry test kit are gone.
  A probe record has no sink type `custom`, and the HTTP response summary has
  no `custom` entry.
- **Task cost, speed and throughput are removed.** The `throughput` section, the
  `cost` and `speed` keys of `task_completed` metadata and `recent-tasks` rows,
  the `worker_state.throughput` column, and the metrics `drakkar_task_speed`,
  `drakkar_throughput` and `drakkar_task_rate` are gone. Merge still reads
  recorder files that carry extra `worker_state` columns.
- **The `static` and `none` registry providers are removed,** with
  `fleet.registry.static` and `fleet.registry.filesystem.dir`. A registry that
  is off shows only the current worker.
- **Provider calls.** `autodiscover.resilience.timeout` limits one attempt, and
  an operation retries twice by default. A registry provider that fails to start
  is tried again at the next heartbeat. `fleet_registry_{op}_failed` and
  `fleet_registry_start_failed` are replaced by `provider_call_failed`.
  `drakkar_fleet_registry_errors_total` counts operations (retries are part of
  one operation) and loop iterations that raised, and its `op` label gains
  `start` and `stop`. A config error does not print the input of the section it
  rejected. The lock body has the key `provider`.
- **Log events.** `fleet_registry_disabled_no_ui` and
  `fleet_registry_disabled_no_dir` are gone. `ui_disabled_no_probes` follows
  `api.enabled`. `cluster_name_empty` warns at startup with autodiscover on and
  no cluster name. `recorder_started` gains `persistence` and, with a memory
  store, its bounds; `db_path` is empty when there is no file.
- **Metric help texts name the current keys.** The help of
  `drakkar_recorder_requeue_overflow_total`, `drakkar_recorder_archive_bytes`,
  `drakkar_recorder_archive_files`, `drakkar_recorder_archive_failures_total` and
  `drakkar_recorder_annotations_dropped_total` changed.
- **The `redis` package must be version 7.2 or later** (it was 5.2.0). The Redis
  sink uses the same package.
- **One own folder per worker.** A worker keeps its own files in
  `<storage.dir>/<cluster>/<worker>/` and holds an owner lock (`flock`) on
  `.owner.lock` there; a second process with the same name on the host does not
  start. When the lock is held, the start tries again for 2 s before it
  refuses, so the Databases tab of another worker, which tests the lock for a
  moment, never stops a restart. At start the worker deletes the download temps
  an earlier process of its name left there. `storage.dir` must be a local
  filesystem. Own files of the flat layout are not found again; see
  `docs/upgrading.md`.
- **Worker and cluster names.** A worker name must be 1 to 128 letters, digits,
  `_` or `-`; the start fails with the safe form otherwise. With no name, the
  worker uses its host name made safe, or `drakkar-<8 hex>`. A cluster name whose
  folder name is `fleet`, `history`, `merged`, `tasks` or `workers` fails the load.
- **A live twin refuses the start.** With `autodiscover` on, a worker that finds a
  live card of its name with another instance before its first publish does not
  start (`fleet_worker_name_in_use`); the check waits at most two heartbeats plus
  5 s and is skipped when the registry is down.
- **Backpressure in tasks and bytes.** A partition loop takes a new window only
  while the worker has room under `executor.max_pending_tasks` (default 2000)
  and `executor.max_pending_bytes` (default 1GiB: task stdin plus output kept
  for the message and window hooks); the window size adapts to the room. The
  Kafka fetch pauses at `sources.kafka.max_queued_messages` (default 1000) and
  resumes at half. A window reserves its estimated tasks and bytes when it is
  taken; a partition takes one message per window for its first 3 windows
  (with tasks or without), and a message never reserves less than
  `max_pending_tasks / window_size`. With a steady message shape the limits are
  passed by about one message; after the warm-up a sudden jump in tasks per
  message can pass them by that jump.
  `executor.backpressure_high_multiplier` and `backpressure_low_multiplier` are
  removed. Queued messages are no longer arranged at stop or revoke: they are
  dropped and read again by the next owner. A dead partition is paused and its
  queue does not count. New metrics: `drakkar_pending_tasks`,
  `drakkar_pending_bytes`, `drakkar_window_admission_wait_seconds_total{limit}`,
  `drakkar_window_messages` and `drakkar_queued_messages_dropped_at_stop_total`.
- **`task.stdin` is `None` in the message and window hooks.** The framework
  frees a task's stdin at its last outcome, so `on_message_complete`,
  `on_window_complete` and `on_http_request_complete` see `None`; `arrange`,
  `on_error`, the retry run and `on_task_complete` still see it.

### Added

- **Runtime and host metrics.** New: `drakkar_runtime_heartbeat_age_seconds`,
  `drakkar_loop_lag_peak_seconds`, `drakkar_runtime_lag_episodes_total{verdict}`,
  `drakkar_executor_pool_waiting`, `drakkar_host_load{period}`,
  `drakkar_host_pressure_percent{resource,kind}`,
  `drakkar_cgroup_cpu_throttled_periods_total`,
  `drakkar_cgroup_cpu_throttled_seconds_total`, `drakkar_nfs_operations_total{mount}`,
  `drakkar_nfs_rtt_seconds_total{mount}`, `drakkar_nfs_retransmits_total{mount}`,
  `drakkar_process_threads`, `drakkar_children_cpu_seconds_total` and
  `drakkar_storage_free_bytes`. The host metrics are set at each `resource_sample`.
  Fix: `drakkar_runtime_health_state` is read at scrape time, so it shows 2 during
  a hard stall; before, it kept the last state that the event loop set.
  `drakkar_storage_free_bytes`, `drakkar_process_threads`,
  `drakkar_runtime_heartbeat_age_seconds` and `drakkar_loop_lag_peak_seconds` have
  no sample until their value is known, so they never show a false 0.
- **Broker lag metric.** New: `drakkar_consumer_lag{partition}`, the high watermark
  minus the offset this worker committed. The Kafka source refreshes it every 10
  seconds from cached watermarks, so it sends no broker request. The Prometheus links
  "Consumer lag" and "Total lag (cluster)" and the lag tile use it. A new link
  "Pending offsets" shows `drakkar_offset_lag`, which counts the pending offsets of
  this worker.
  A paused partition gets a real broker query: at most 8 partitions per refresh, in
  turn, at most 2 queries at once, and no query during a revoke or a stop.
- **Byte bound of the recorder file queue.** New key `recorder.sqlite.max_queue`
  (default `128MiB`, from `16MiB` to `1GiB`). It counts the characters of the
  stdout, stderr, metadata and args fields of the rows that wait for the file.
  When the queue passes it, the oldest rows leave the file queue and count on
  `drakkar_recorder_dropped_events_total`; the memory store keeps them. The file
  loop also starts at half of the bound. New gauges:
  `drakkar_recorder_file_queue_bytes` and `drakkar_recorder_postgres_queue_bytes`.
- **Docs: Operator UI reference and full metrics reference.** A new page lists every
  value of every UI page and tab, its source, its refresh and its metric. The
  metrics reference names every metric, the default process and Python metrics, and
  what counts toward the memory of a worker. The Prometheus link of the Dashboard
  Produced tile now filters on `sink_type="kafka"`, as the tile counts only Kafka sink payloads.
- **Databases tab: where the data is.** `GET /api/v1/debug/databases` answers
  `worker`, and two new parts: `recorder` (the effective provider, the memory
  bounds, the rotation and the next archive slot, or the Postgres table and this
  worker's writer: queue, rows written, drops by reason, breaker, last upkeep)
  and `storage` (the own folder's cache file with its row count, crash marker,
  owner lock and download temps, and the other worker folders of the host with
  their lock and registry state). `?parts=` limits the answer, so the other
  workers of the cluster no longer list the shared history for the UI (contract
  v1.30).
- **Compressed downloads and the cache snapshot.** `compress=gzip` on
  `/api/v1/debug/download/{path}` and `/api/v1/debug/download-live` streams the
  file as gzip, one chunk at a time, at the fastest level. `download-live?source=cache`
  serves a copy of the cache file (`VACUUM INTO`, stopped after 30 s), one at a
  time, apart from the memory copy. A bad `source` now answers `source must be
  memory, file or cache`.
- **Slice downloads.** `GET /api/v1/debug/slice` builds a SQLite file with the
  recorder events of one time range, filtered by partition and offsets, task,
  event types and one label, and streams it: from this worker (its memory store,
  its files after one flush, its sealed files, or its Postgres rows) or from the
  whole cluster (the sealed history, or the table rows of the cluster). The memory
  store is read first and each event is written once. A limit (rows, 1 GiB on disk
  or 64 MiB in RAM checked after each batch of at most 5000 rows or 8 MiB, 60 s, the
  sealed file budget) marks the file `-partial` and never fails it; one build at a
  time per worker, and at most 2 GiB and 16 finished slices still being sent (`429`); a
  client that takes no chunk for 120 s ends its download. The Postgres history search and the slice share two read
  slots. The `slice` statement is in `tests/fixtures/fleet_providers.json`, the
  messages, names and slice tables in `tests/fixtures/slice_contract.json`
  (contract v1.30).
- **Postgres partitions of the Databases tab.** `GET /api/v1/debug/databases/postgres`
  answers the hour partitions of the recorder's Postgres table with their sizes,
  the stored retention and the partitions the next upkeep would drop by
  retention and by `max_size`. It runs four statements the upkeep already uses,
  on a connection of its own and one of the read slots the history search and
  the slice share (contract v1.30).
- **Delete a merge result.** `DELETE /api/v1/debug/files/merged/<name>.db`
  deletes one merge result when the new key `ui.delete_enabled` is true (default
  false, `403` otherwise). Any other path answers `404`; a file this worker is
  sending or merging from answers `409`. `history.delete_enabled` of
  `/api/v1/debug/databases` tells the UI whether to offer it. A merge result is
  now sent as a stream with its length, ended after 120 s without a read.
- **Autodiscover view.** `GET /api/v1/debug/autodiscover` answers the registry
  state and its cards from memory, with the store key of each card.
  `GET /api/v1/debug/autodiscover/leases` answers each cluster task with its
  next slot, the outcome of its last slot on this worker and the holder of its
  lease. Every election provider gains `holder(scope)` and `lease_key(scope)`,
  and every registry provider `card_key(worker)`. The holder read goes through
  a caller of the UI's own (`feature="ui"`, operation `holder`, one attempt,
  2 s) whose breaker is apart from the election's, so it never makes a slot
  call `skipped_open`; one batch of reads runs per worker at a time (others
  answer `busy`); the `filesystem` read writes nothing, runs on a thread of
  its own and reports an approximate age. It never starts the provider, and
  logs `ui_read_provider_failed` when it fails. The
  Postgres statement `holder` and the Redis `PTTL` are in
  `tests/fixtures/fleet_providers.json` (contract v1.30).
- **Orphan folders.** The leftover pass seals the recorder files of another
  worker name's own folder in the same cluster when no process holds the folder,
  its files are idle for 300 s and the registry shows the name is not online, then
  deletes the folder (`recorder_orphan_folder_sealed`). Under the folder's lock
  the folder is renamed in one step to a staging name; the seal runs from there. An
  error in one folder is logged (`recorder_orphan_folder_failed`), counted in
  `drakkar_recorder_orphan_failures_total`, and the pass goes on. With
  `autodiscover` off it only logs the folder (`recorder_orphan_folder_found`).
- **Task run time measured off the event loop.** A thread reads the exit time
  of each task subprocess when the kernel reports it (a pidfd on Linux, kqueue
  on macOS) and never reaps the child. `task_completed` and `task_failed` gain
  the metadata keys `run_started_at` and `exit_notice_ms`; `/api/v1/recent-tasks`
  rows gain `run_started_at` and `reported_run_seconds` (contract v1.29). A task
  ends when its child has exited and its output pipes have closed: a descendant
  that holds the pipes longer ends the run when they close. New metrics
  `drakkar_executor_exit_notice_seconds` (a loop-stall signal) and
  `drakkar_executor_exit_watch_fallbacks_total{reason}` (`exited_before_watch`,
  `unavailable`, `descendant_held_pipes`); new log events
  `exit_watcher_started`, `exit_watcher_off`, `exit_watcher_unavailable`,
  `exit_watch_refused`, `exit_watch_failed` and `exit_watcher_failed`.
- **Optional handler hook `task_run_seconds(result)`.** It reports the run time
  the timeline draws for a task, for example parsed from the last stdout line.
  A valid value is recorded as `reported_run_seconds`; a raise or a bad value
  falls back to the framework measure, logs `task_run_seconds_hook_failed` and
  counts `drakkar_handler_hook_errors_total{hook="task_run_seconds"}`. An
  `async def` override fails the startup.

- **Recorder memory store.** The recorder keeps its recent events in an
  in-memory SQLite database while the UI is on, bounded by `recorder.memory`
  (`window` 2m, `rows_per_executor` 3000 times `executor.max_executors`,
  `max_size` 256MiB). The recorder gives each row its id and writes it with the
  same id to the memory store and to the durable store, on separate loops, so a
  slow disk does not stop the memory store. The UI reads the memory store while
  it holds every row a read asks for, and the durable store otherwise; with the
  recorder off every read uses the memory store. A memory read stops after 2
  seconds and answers an empty page. New metrics
  `drakkar_recorder_memory_rows`, `drakkar_recorder_memory_bytes`,
  `drakkar_recorder_memory_allocated_bytes`,
  `drakkar_recorder_memory_oldest_age_seconds`,
  `drakkar_recorder_memory_evicted_rows_total` and
  `drakkar_recorder_memory_write_failures_total`, and the log events
  `recorder_memory_write_retry`, `recorder_memory_write_failed`,
  `recorder_memory_eviction_failed`, `recorder_memory_rollback_failed`,
  `recorder_memory_config_write_failed` and `ui_read_memory_timed_out`.
  `EventRecorder.reader_db` is removed; use `file_reader_db` or `memory_store`.
  New docs page: Recent Events in Memory.
- **Recorder provider `postgres`.** `recorder.provider: postgres` writes every
  row into one table per prefix in Postgres, partitioned by UTC hour, with one
  COPY per chunk on a thread and a connection of its own. `recorder.postgres`
  holds `connection` (`main`), `table_prefix`, `initial_retention` (`24h`),
  `store_completed_output`, `max_output` (`64KiB`; `0` or at least `1KiB`),
  `max_size` (`0`; `0` or at least `64MiB`), `batch_rows`, `max_queue` and
  `resilience`. A `task_failed` row always keeps its `stderr`. The upkeep keeps
  one partition per hour from one hour behind to three hours ahead, drops old
  partitions by the retention in the table comment, and by `max_size` drops the
  oldest hours but never the previous or the current one. `trace?history=1`
  searches the table rows of the worker's own cluster within
  `recorder.search.timeout`; at most two searches run at once.
  `drakkar-schema postgres` gains `--recorder`, `--table-prefix` and
  `--retention-hours`. New metrics `drakkar_recorder_postgres_queue_rows`,
  `drakkar_recorder_postgres_rows_written_total`,
  `drakkar_recorder_postgres_dropped_rows_total` and
  `drakkar_recorder_postgres_partitions_dropped_total{reason}`. New docs page:
  `recorder-postgres.md`.
- **Cluster periodic tasks.** `@periodic(..., scope='cluster')` runs each slot of
  a task on exactly one worker of the cluster, and `@periodic(cron='...')`
  schedules a task by a cron expression in UTC (a pinned subset; the new
  dependency `cronsim` is pinned to 2.7). Slots are the same on every worker. At
  each slot every worker asks the election provider of `autodiscover` for a
  lease on `<cluster>/<task>` in the first 10 seconds of the slot; the winner
  runs the task and holds the lease at least 20 seconds. `lease_seconds`
  (default 60, from 40 to 86400) sets how long the lease of a dead holder lives.
  A provider that is down skips slots and never blocks the pipeline. The
  archive pass is the system cluster task `history.archive`. The registry card
  carries `features.periodic.cluster_hash`, and the worker logs
  `periodic_cluster_mismatch` for an online peer of its cluster with another
  hash. New metrics `drakkar_periodic_cluster_slots_total{name,outcome}` and
  `drakkar_periodic_cluster_mismatch_peers`, and the log events
  `periodic_slot_skipped`, `periodic_lease_lost`,
  `periodic_lease_refresh_failed`, `periodic_skip_hook_failed`,
  `periodic_cluster_mismatch`, `periodic_election_stop_failed` and
  `periodic_loop_ended`. See `docs/periodic-tasks.md`.
- **Autodiscover providers and the provider framework.** The registry and the
  election share one set of rules for provider calls: a time limit per attempt,
  retries with doubling waits and a circuit breaker per caller. Besides
  `filesystem`, `autodiscover.provider` can be `postgres` (tables `fleet_workers`
  and `task_locks`; `drakkar-schema postgres --schema=<name>` prints the DDL),
  `redis` (keys under the connection's `state_prefix`; Redis 5.0 or later,
  standalone) or `consul` (keys held by sessions; the token only in the
  `X-Consul-Token` header). Each checks its connection URL or address before it
  connects. New metrics `drakkar_provider_calls_total`,
  `drakkar_provider_call_duration_seconds` and `drakkar_provider_breaker_open`,
  and the log events `provider_started`, `provider_call_failed`,
  `provider_breaker_opened`, `provider_breaker_closed`,
  `fleet_registry_iteration_failed`, `connections_close_timed_out`,
  `connections_close_failed`, `connection_close_failed` and
  `recorder_archive_pass_abandoned`. `recorder_archive_fenced` gains `provider`
  and `reason`. The worker removes credentials from a provider's error text
  before it logs it. See `docs/fleet.md`.
- **Failure policy, retry budget and dependencies per sink.** Every sink takes
  `on_failure` (`dlq` or `skip`, default `dlq`), `max_retries` (0 to 10, default
  2) and `depends_on` (a list of `<type>/<name>`). A sink starts after the sinks
  in its `depends_on` delivered or skipped. `on_delivery_error` sees `attempt`,
  `retries_left` and `declared_policy`. `on_error` can return
  `ErrorAction.DLQ`, and `executor.on_failure` (`skip` or `dlq`) is what the
  default `on_error` returns. New metrics `drakkar_dlq_records_total{stage}` and
  `drakkar_sink_deliveries_not_started_total{sink_type,sink_name,reason}`, the
  log events `message_dlq`, `message_already_dlq`, `sink_not_started`,
  `sink_retry_budget_spent`, `delivery_error_hook_failed`,
  `window_delivery_not_dlq` and `execute_dlq_failed`, and the recorder events
  `message_dlq` and `sink_not_started`. See `docs/sinks.md`.
- **Capabilities.** `GET /api/v1/identity` says which features the worker runs,
  and the registry card carries `features.ui`, so the UI hides what a worker
  cannot do.
- **Config wizard.** The calculator page is the Config Wizard (the URL
  `calculator/` stays). It asks how many workers run and which services they
  reach, and prints `connections`, `autodiscover`, `storage` and the `DK_`
  variables that hold the secrets. The rules are one data file,
  `docs/data/config-wizard.json`.
- **Integration harness.** `profile=quick` runs a small corpus;
  `just integration-matrix` runs the harness for each provider and prints a
  table; `provider=postgres|redis|consul` runs the registry and the election on
  a separate service and pauses it; new scenarios check the archive takeover
  after a killed holder, cluster tasks, the memory store, the Postgres recorder,
  the DLQ record, a worker with the UI off, the backpressure caps of a fast
  worker under load, a refused twin worker name, and the Databases view routes;
  the unclean-exit scenario also checks the own folder and the leftover a
  restart seals. The fast harness worker reads the producer's file paths
  again (it parsed no producer message since the fan-out change) and counts
  each path in its own task; the headless workers, which now find that
  backlog, run with a small task cap and a 5 s task timeout so their stop
  drains in time. The matrix clears the shared folder from inside a
  container.
- **Databases View docs page.** `docs/databases-view.md` describes the
  Databases tab: its views, the address, the slice download, the limits, the
  actions and their keys, and what cleans itself.

### Changed

- **The docs and the upgrade guide follow the new layout.** The upgrade guide
  has one section for this release: the rules, the steps, a row for every 2.4.0
  key, the behaviour changes and the handler changes.
- **New help texts for four DLQ and sink metrics:**
  `drakkar_sink_deliveries_skipped_total`, `drakkar_sink_dlq_messages_total`,
  `drakkar_dlq_dropped_payloads_total` and `drakkar_dlq_unconfigured_drops_total`.
- **New help text for `drakkar_backpressure_active`:** it names
  `sources.kafka.max_queued_messages`.
- **`duration` is the process run time from spawn to exit.** It no longer
  includes the time the event loop took to handle the exit, so a busy loop
  does not stretch task bars or `drakkar_executor_duration_seconds`; the help
  text of that metric says so.
- **Snapshot downloads are bounded.** `/api/v1/debug/download-live` copies the
  live file one at a time, as it does the memory store and the cache file. The
  snapshots still being sent hold at most 2 GiB and 16 downloads per worker;
  past either a request answers `429` with `Retry-After: 5`. A client that takes
  no chunk for 120 s is cut off. Before, a client that read nothing kept its
  copy on `storage.dir` for as long as its connection stayed open (contract
  v1.30).
- **Behaviour change: task outputs in hooks and delivery count in the pending
  bytes.** The stdout and stderr of a result or error count in
  `executor.max_pending_bytes` from the end of the task until `on_task_complete`
  or `on_error` and its sink delivery end, on every path (retry, `on_error`
  replacement and cancellation included). A result kept for a message or window
  hook keeps its charge until that hook has run; it is not counted twice. Large
  outputs now slow admission. The window estimate does not include these
  outputs, so the outputs of the pending tasks can pass the byte limit;
  `executor.max_stdout` and `executor.max_stderr` bound each one. New help text
  for `drakkar_pending_bytes`.

### Fixed

- **A merge reads its sources in batches.** `POST /api/v1/debug/merge` and the
  archive pass copied the events and the state rows of each source with one read
  of the whole table, so a large sealed file was held in memory at once. They now
  read batches of at most 5000 rows or 8 MiB of text, the same batches as the
  slice download. A merge source that fails part way is rolled back whole.
- **A timeout kills the task's descendants also when the child already
  exited.** Before, a task whose child had exited while a background
  grandchild still held its pipes ran into the timeout, and the grandchild was
  never killed.
- **A stop no longer waits out the whole drain time after a late poll.** A Kafka
  poll that returns after a stop leaves its messages unread (logged as
  `messages_polled_at_stop_dropped`, with `count` and `partitions`; their offsets
  stay uncommitted, so the next owner reads them again), and the drain of a
  partition whose loop has ended returns at once.
- **The task detail and the two trace reads give up after 5 seconds.**
  `/api/v1/task/{task_id}`, `/api/v1/debug/trace` and
  `/api/v1/debug/trace-by-label` answer their empty shape after the main-loop
  dispatch limit when the disk hangs.
- **A periodic run whose recorder row fails is counted once,** as `error`.
- **Documentation matches the code.** The HTTP source path, the commit rules, the
  Kafka keys in the tuning examples, the Dashboard tables and the Kubernetes
  UI-bundle comment.
- **`arrange_http_request` examples pass `source_offsets=[]`.** A handler built
  from the old examples answered every HTTP request with 500.

## [2.4.0] - 2026-10-15

### Breaking

- **Storage, archive, liveness and cache-sync settings moved to new
  sections.** `ui.recorder.db_dir` is now `storage.dir` (default
  `/tmp/drakkar`), the archive keys are `history.archive.*`,
  `ui.workers_offline_after_seconds` is
  `fleet.registry.offline_after_seconds`, and `cache.peer_sync.*` is
  `fleet.cache_exchange.*` (`batch_size` is `page_size`). `cache.db_dir`
  and the two `ui.recorder.dbstats_*` keys are removed. An old key in YAML
  or in a `DK_*` variable fails the load with one message that lists every
  old key. See `docs/upgrading.md`.
- **Recorder files move into a shared history folder.** At rotation and at
  a clean stop the worker seals its recorder file and moves it into
  `<shared.dir>/history/<cluster>/`. Old files are not migrated and the
  history folders start empty. At the first start, old recorder files with
  the worker's own name are sealed into the history folder like any
  leftover; delete them first if you do not want them there. See
  `docs/upgrading.md`.
- **Debug API changes (UI contract v1.23).** `GET /api/v1/debug/databases`
  answers `{"own": [...], "history": {"folders": [...]}}`. Files are
  downloaded with `GET /api/v1/debug/download/{path}`, where `path` is
  relative to `shared.dir`; own files in `storage.dir` are not
  downloadable by path (`GET /api/v1/debug/download-live` serves a
  snapshot of the live file). `POST /api/v1/debug/merge` takes the same
  paths. `GET /api/v1/debug/archives/{name}` is removed.
- **The cache exchange runs over HTTP.** Workers no longer read each
  other's cache files. The cache file is a plain
  `<storage.dir>/<worker>-cache.db`, private to its worker. Workers pull
  each other's rows from `GET /api/v1/peer/cache/changes`, so every worker
  must reach the UI port of its peers at the URL on their registry card.
  Delete an old `<worker>-cache.db` link and `<worker>-cache.db.actual`
  file before the first start: a link that is still there is followed to
  the old file. See `docs/upgrading.md`.

### Added

- **New config sections `storage`, `shared`, `history`, `fleet` and
  `ui.trace`.** The summary line shows `storage=`, `shared=` (when it
  differs) and `fleet=`. The worker creates `storage.dir` with mode 0700
  when it is missing.
- **Worker registry.** Each worker publishes a small card (name, cluster,
  UI URL, state, release) and reads the cards of its peers. Providers:
  `filesystem` (default, cards in `<shared.dir>/fleet/workers/`), `static`
  (a fixed peer list), `none`, and plugins through the
  `drakkar.registry_providers` entry point group. `drakkar.fleet.testkit`
  holds the checks a provider should pass. Liveness uses the file
  server's clock. New metrics `drakkar_fleet_peers`,
  `drakkar_fleet_registry_errors_total`,
  `drakkar_fleet_registry_duration_seconds`,
  `drakkar_fleet_registry_snapshot_age_seconds` and
  `drakkar_fleet_duplicate_worker_name_total`. See `docs/fleet.md`.
- **`GET /api/v1/workers` rows carry `backend`, `version`, `state`,
  `started_at` and `instance`** (UI contract v1.23).
- **Sealing.** A sealed recorder file uses a rollback journal and never
  changes again. Next to it a meta file `<name>.db.meta.json` (schema 1)
  holds its statistics, so readers never open the file to count rows. The
  move into the history folder runs in a background job. A file whose seal
  or move fails stays in a backlog and is retried on every rotation tick.
  Files that a crashed process left behind are sealed after the next start.
  See `docs/local-databases.md`.
- **New metrics** `drakkar_recorder_unsealed_files`,
  `drakkar_recorder_seal_failures_total` and
  `drakkar_recorder_archive_failures_total`. Alert when
  `drakkar_recorder_unsealed_files > 0` for two rotation intervals.
- **New log events** `recorder_sealed`, `recorder_seal_failed`,
  `recorder_leftover_sealed`, `recorder_archive_lock_taken_over`,
  `recorder_archive_lock_put_back_failed`, `recorder_archive_fenced`,
  `recorder_merged_pruned` and `recorder_background_job_failed`.
- **Trace over history.** `GET /api/v1/debug/trace?history=1` searches the
  sealed files of the worker's cluster, newest first, within
  `ui.trace.history_max_files` and `ui.trace.history_max_seconds`.
- **Merge results expire.** The archive pass deletes merge results older
  than `history.merged_retention_days` (default 32 days).
- **Cache exchange over HTTP.** Every `fleet.cache_exchange.interval_seconds`
  a worker pulls the `cluster` and `global` rows that other workers
  originated. It pulls only peers the registry lists, that are not offline
  or starting, and whose card mark is past its cursor. It asks for pages of
  `page_size` rows after a `(updated_at_ms, key)` cursor until the peer
  says `more: false`, applies each page in one transaction, and pulls at
  most `max_concurrent_peers` peers at once. A failing peer is skipped for
  1, 2, 4, 8, then 16 cycles. An answer over 64 MiB, or with rows out of
  cursor order, is a failed request. Only rows the peer originated, of an
  asked scope, are applied. See `docs/cache.md`.
- **`GET /api/v1/peer/cache/changes`** (UI contract v1.23) serves one page
  of this worker's own `cluster`/`global` rows: `{"rows": [...], "more":
  bool}`, 400 on bad parameters, 404 when the cache or the exchange is
  off, 503 when the read does not answer within 5 s.
  `tests/fixtures/cache_changes.json` pins the parameters and the paging.
- **Registry cards carry `features.cache`:** per scope, the
  `{"ms", "key"}` of the newest row the worker originated.
- **`GET /api/v1/debug/download-live`** answers a consistent snapshot of
  the live recorder file (SQLite backup API, rollback journal). 404 in
  memory-only mode, 500 when the copy fails.
- **CORS on the UI fan-out reads.** `/api/v1/debug/trace`,
  `/api/v1/debug/trace-by-label` and `/api/v1/debug/databases` answer
  cross-origin requests with the origin rule of `/ws`
  (`ui.allowed_ws_origins`); the preflight needs no token. With
  `ui.auth_token` set, list every worker origin in `ui.allowed_ws_origins`.
- **New metrics** `drakkar_fleet_peer_requests_total{endpoint, outcome}`
  and `drakkar_fleet_peer_request_duration_seconds{endpoint}`.
- **New log events** `fleet_peer_request_failed`, `fleet_peer_backoff` and
  `fleet_peer_rows_rejected`.

### Changed

- **An HTTP-only worker may run without sinks.** Startup requires at least
  one sink only when results go to sinks: the Kafka source is on, or
  `sources.http.sinks_enabled` is true. The error now says so.
- **A window is archived `history.archive.due_after_hours` (default 48)
  after it ends**, instead of one window later. Retention must now cover
  that delay plus one window.
- **The stale archive work-file age is `history.archive.lock_stale_seconds`**
  (default 7200) instead of a fixed value.
- **The cache exchange no longer depends on the worker's own
  `ui.recorder.store_config`.**
- **The workers list comes from the registry**, not from the peers'
  recorder files. A peer's `online` is `null` when its liveness is unknown
  (a `static` peer). Peers have `ip_address` and `debug_port` `null`; use
  `url`. The current worker's `url` no longer reads `http://None:<port>/`.
  With the registry off (UI off, provider `none`, no card folder) the list
  shows only the current worker.
- **The cache exchange takes its peers from the registry.** It uses each
  card's URL, cluster, state, liveness and `features.cache`. A worker the
  registry does not list is never pulled; with no registry nothing is
  pulled. The log events `cache_peer_missing_worker_config`,
  `cache_peer_cluster_resolve_failed` and `recorder_peer_scan_failed` are
  gone.
- **`fleet.cache_exchange.max_concurrent_peers` is now used** (default 4).
- **`drakkar_cache_sync_entries_fetched_total`,
  `drakkar_cache_sync_entries_upserted_total` and
  `drakkar_cache_sync_errors_total` count the HTTP exchange:** rows pulled
  and applied, and as errors the failed requests, the pages that could not
  be applied and the rejected rows. `drakkar_cache_peer_sync_timeouts_total`
  still counts cycles that hit the deadline; the peers it cuts are not
  failures.
- **`cache_peer_sync_failed` now means that a pulled page could not be
  applied locally** (fields `peer`, `error`).
- **Log events that named the old folder key are renamed:**
  `recorder_storage_dir_world_writable`, `recorder_storage_dir_network_fs`,
  `watchdog_disabled_no_storage_dir`, `cache_engine_disabled_no_storage_dir`.
  In `recorder_archives_unbounded` and `recorder_archiving_disabled` the
  `db_dir` field is now `folder` (the history folder), and
  `archive_window_hours` is `window_hours`.
- **The archive pass works on the history folder of the worker's
  cluster.** Every worker runs it after each rotation tick, in the
  background. Archives are written into that folder. Every file there is
  sealed, so the pass has no in-use check any more and reads its sources
  with `immutable=1`. `drakkar_recorder_archive_bytes` and
  `drakkar_recorder_archive_files` measure that folder.
- **The archive lock is `history/<cluster>/.archive.lock`.** One worker
  takes it with an exclusive create. A lock older than
  `history.archive.lock_stale_seconds` is taken over; ages use the file
  server's clock. A worker that lost its lock publishes and deletes
  nothing.
- **Message trace reads only this worker's own files by default.**
  `trace-by-label` reads only the live file. Workers no longer open each
  other's live files.
- **`GET /api/v1/debug/archives` lists the archives of every cluster
  folder**, each with `folder` and `path`.
- **Merge results go to `<shared.dir>/merged/`** (folder mode 0700). The
  merge answer has an extra `path`. An archive path answers 400. Merge
  results and archives use a rollback journal.

### Removed

- **The `<worker>-live.db` link, the `.dbstats.db` statistics file and the
  `flock` archive lock `.archive-<cluster>.lock`.** The Databases page reads
  sealed-file statistics from meta files and keeps own-file statistics in
  memory. It no longer lists cache files.
- **The file-based cache peer sync:** the `<worker>-cache.db` link, the
  `.actual` cache file name, the scan of `storage.dir` for other workers'
  cache files, and the same-millisecond drain.
- **Log events** `dbstats_cache_reset`, `recorder_dbstats_purged`,
  `recorder_dbstats_warm_failed` and `db_live_link_failed`.

### Fixed

- **`just verify-delivery` no longer reports requests that shared a task.**
  The harness runs one task for every message in a window that asks for
  the same pattern and file, but wrote that task's `search_results` row
  under the first request only. Each request it served now gets its own
  row.
- **The integration harness no longer stalls on a minified file.** The
  search over the whole repository matched one 1.5 MB line in a vendored,
  minified file. The result was too large for the Kafka sink and for the
  DLQ, so the partition stopped committing. `run-rg.sh` now cuts a matching
  line after 500 characters.
- **Memory-only mode no longer keeps a pending write per key.** With
  `cache.enabled` and an empty `storage.dir`, every `set()` and `delete()`
  left a pending write that no flush ever took, one per distinct key, past
  `max_memory_entries`. The cache now keeps none in that mode.
- **Partition lag no longer shows the whole partition when the broker reports
  no committed offset.** The worker uses its own last commit instead. If no
  offset is known, `committed_offset` is `null` and lag counts from the
  `auto.offset.reset` start. Failed lag queries log `lag_query_failed`.
- **The archive footprint gauges count only this cluster.** A cluster whose
  name extends this one after a `-` (`search` and `search-hot`) was counted
  too. `drakkar_recorder_archive_bytes` and `drakkar_recorder_archive_files`
  now match the cluster exactly.
- **Archives keep every worker when a late file is folded in.** Merging an
  existing archive, or a merged file picked in the UI, used to put all its
  events on one placeholder worker and drop its states. Now each worker keeps
  its events and states.
- **The UI merge writes its result atomically.** The file appears only when
  complete, its name ends with a random token (`merged-<ts>-<token>.db`), and a
  failed merge leaves nothing behind and answers 500.
- **A UI-merged file is never archived.** With no cluster name set, the
  archive pass took `merged-*.db` files in `db_dir` as sources and deleted
  them. Merge results now live in `<shared.dir>/merged/`, outside every
  history folder, and are deleted only after `history.merged_retention_days`.

### Security

- **The lock file moves to pymongo 4.18.2 and urllib3 2.8.0.** They fix
  the advisories `pip-audit` reports for pymongo 4.17.0 and urllib3 2.7.0
  (urllib3 comes only with the docs tools). `[tool.uv]
  exclude-newer-package` lets in these two packages only.
- **`/api/v1/peer/` is public.** `ui.auth_token` does not protect it,
  because workers call it on each other without a token. Anyone who can
  reach the UI port can read the `cluster` and `global` cache rows of a
  worker that serves the cache exchange. A worker also sends requests to
  the URL on every registry card, so a planted card makes it request that
  URL; it applies only the rows that card's worker originated, in the
  scopes it asked for. See `docs/security.md`.

## [2.3.0] - 2026-09-22

### Fixed

- **The HTTP source now counts its drain timeouts.** When in-flight HTTP
  requests outlive `executor.drain_timeout_seconds` at shutdown,
  `drakkar_drain_timeout_hit_total` ticks, the same as for the Kafka
  source. Its help text now names both sources.

- **A `db_dir` behind a symlink no longer loses its live markers.** When
  `ui.recorder.db_dir` was reached through a symlinked path, the Databases
  page did not mark the live database as in use, and the background stats
  sweep also read other workers' live databases. A marker's target is now
  compared in the same path spelling as the listed files.

- **Webapp tasks now end on the live Timeline.** HTTP-started tasks now
  record `task_completed` or `task_failed`, like Kafka tasks.

- **A silent `/ws` client no longer prints a raw traceback.** The UI server
  uses uvicorn's `websockets-sansio` backend, and loop errors now go to
  structlog. The minimum uvicorn version is now 0.35.0.

### Changed

- **Breaking: input sources are configured under `sources:`.** `kafka:` now
  holds only the cluster connection (`brokers`, `security`, `client_config`,
  `ui_url`, `ui_cluster_name`). The consumer moved to `sources.kafka`
  (`topic`, `consumer_group`, poll and alignment settings, `on_parse_error`)
  and the webapp section moved to `sources.http`. Both sources are off by
  default; enable at least one. A worker can now run with HTTP input only.
  A top-level `webapp:` key now fails to load with a message that names
  `sources.http`.
- **The config summary line changed.** `sources=[kafka:<topic>/<group>/<n>poll http:<port>]`
  replaces the `topic=`, `group=` and `webapp=` tokens, and `exec=` no
  longer carries the poll count. `dlq=off` appears when no DLQ is built.
- **DLQ without the Kafka source.** With `sources.kafka.enabled=false`, the
  DLQ runs only when `dlq.topic` is set. Otherwise DLQ sends are dropped,
  logged once at warning, and counted in `drakkar_dlq_unconfigured_drops_total`.
- **An HTTP source that cannot bind now stops the worker.** It was a warning.
- **Handler validation follows the enabled sources.** `arrange()` is required
  only with the Kafka source; the HTTP hooks only with the HTTP source.
- `drakkar_worker_info{consumer_group}` is empty and the `consumer_group`
  log field is omitted when the Kafka source is off.
- **The startup and shutdown log events changed.** `webapp_start_failed` and
  `webapp_shutdown_starting` are gone. The worker now logs `sources_starting`,
  `source_started`, `source_start_failed`, `sources_draining`,
  `sources_drained` and `source_stop_failed`. Update log alerts that match
  the old names.

- **Code comments no longer narrate implementation history.** Roughly 50
  comments and docstrings across the pipeline core, sinks, cache, recorder
  and UI server that referenced a prior implementation or a fixed bug now
  state the current behavior and its rationale instead. `CONTRIBUTING.md`
  gains a Comment style section, and `AGENTS.md`'s Mongo invariant drops
  its reference to a retired workaround. No behavior changed.

## [2.2.0] - 2026-09-05

### Changed

- **`demo.gif` is now what the README shows.** It was tracked at the
  repository root, referenced by nothing, and paid for by every clone. The
  placeholder comment asking for it is gone.

- **The docs site no longer serves a 2.4 MB image as its favicon.**
  `mkdocs.yml` now points at a 29 kB nav logo and a 3 kB favicon exported
  from the master, which every page load used to fetch in full to draw a tab
  icon. A test fails when a tracked file passes 1 MB without an allowlist
  entry naming the reason it is worth a clone.

- **Dependencies refreshed and the release-candidate lane now tests the same
  set as the others.** The supply-chain pin moved to 2026-08-28, which brings
  ruff, ty, uvicorn, websockets and four smaller packages forward. The
  experimental CPython lane installs the `perf` extra again: orjson now
  publishes a wheel for that interpreter, so skipping it only meant the lane
  tested a set nobody runs.

- **The coverage gate now measures branches, not only lines.** A line in a
  `try` no longer counts as covered while its `except` has never run. Tests
  for the paths this exposed keep the floor at 95 %.

- **The test suite runs in about 30 s instead of 5 minutes.** It no longer
  waits out production timeouts, and it runs across all cores
  (`pytest-xdist`, one worker per file). A hung test now fails after 60 s
  instead of holding the CI runner until the job cap.

- **The strict docs build now runs on every pull request.** It used to run
  only after a merge, so a broken link reddened `main`. `just ci` ends with
  `docs-build`; `just check` adds the dependency CVE scan.

- **CI and `just install` now refuse a stale lockfile.** `just ci` starts with
  `just lock-check` (`uv lock --check`) and the install recipes pass
  `uv sync --locked`, so a dependency change that skipped `uv lock` fails with
  a specific message instead of quietly re-resolving on the runner — which
  tested packages that never appeared in the diff and did not apply the
  `[tool.uv] exclude-newer` pin the way CONTRIBUTING describes.

### Fixed

- **A window no longer keeps the input and output of every task it ran.**
  The results a window collects, and the `MessageGroup` a message collects,
  exist only for `on_window_complete` and `on_message_complete` — and a
  window releases them only when its last task settles. They are now
  collected only when the handler implements those hooks. A handler that
  implements neither pays nothing: 400 tasks of 400 kB output measured
  230 MB peak memory before, 76 MB after. All counters, metrics and
  recorder events are unchanged.

- **A large window no longer monopolises the event loop while it fans out.**
  Task creation had no `await` in it, and asyncio runs every ready handle
  before it polls I/O again — so creating N tasks also ran the first step of
  all N coroutines back to back, about 9 µs each. A 10,000-task window stalled
  the loop for a tenth of a second and a 100,000-task one for close to a
  second, with no Kafka poll, sink delivery, UI frame or health sample in
  between. Tasks are now created 256 at a time with the loop handed back
  between chunks. Memory is still proportional to the window's task count —
  see the fan-out note in the performance guide.

- **A slow WebSocket client can no longer pin the captured output of every
  event it has queued.** Subscriber queues hold up to 10,000 events, and each
  queued wrapper held the raw recorder event — including the whole stdout and
  stderr of the task — until the UI thread encoded it, even though those
  fields are never streamed. A throttled browser tab could keep gigabytes
  alive that way. The output is now dropped when the event is handed to the
  fan-out rather than when it is encoded. Nothing on the wire changes, and the
  stored row still keeps the full output.

- **The recorder buffer now flushes early on size, not only on event count.**
  `ui.recorder.max_buffer` bounds the buffer by count, which says nothing
  about how much memory it holds: with `store_output` on and
  `executor.max_stdout_bytes` unlimited, a handler producing large output
  reaches gigabytes of resident buffer long before it reaches half of 50,000
  events. A flush now also starts once the buffered payload passes roughly
  64 MiB. Nothing is truncated — the stored row is unchanged and the
  task-detail page still shows the whole output.

- **The recorder no longer counts stdin and stdout lines on the hot path when
  nothing is listening.** `stdin_lines` and `stdout_lines` are not recorder
  columns — the database insert drops them — so they exist only for live
  WebSocket clients, yet they were computed for every task, twice, by walking
  the whole of its stdin and its stdout. At the throughput the executor pool
  targets that was a large share of the per-task budget spent on a value
  nobody read. They are now counted only while a client is attached, and sent
  as `null` otherwise — the shape the WS contract already allowed. The byte
  sizes are unchanged and stay exact.

- **The WebSocket `Origin` check now runs on every handshake**, not only when
  `ui.auth_token` is set. WebSockets are not subject to CORS, so on a default
  worker any page the operator visited could open `ws://127.0.0.1:8080/ws`
  from their browser and read the live event stream — task arguments,
  redacted env, output excerpts, cache activity. An untokened worker still
  accepts the cross-origin handshakes the cluster view is built on, because a
  peer worker is reached over the network and never at the browser's own
  loopback address; what it rejects is a page that is not on loopback asking
  for a worker that is. Workers co-located on one host are unaffected. Set
  `ui.allowed_ws_origins` for a strict allowlist.

- **Tasks that outlive a drain timeout are cancelled instead of left
  running.** A revoke or a shutdown gave in-flight tasks
  `executor.drain_timeout_seconds` to finish and then only suppressed their
  results. The tasks kept running: each held an executor slot and a live
  subprocess for up to `executor.task_timeout_seconds`, work from the
  partitions the worker still owned queued behind them, and the processing
  loop could not exit while they were counted in flight — so every following
  stop waited out its full grace period as well. They are now cancelled,
  which kills the subprocess process group and frees the slot at once. Their
  offsets still stay uncommitted, as before. The revoke teardown now runs
  the drain, the final commit and the processor stop against one
  `drain_timeout_seconds` deadline, so the rebalance callback cannot overrun
  `max.poll.interval.ms` and get the worker evicted. Shutdown stops all
  partitions together rather than one at a time, and a partition whose loop
  died no longer burns the whole drain budget before being given up on.

- **Kafka and DLQ deliveries are judged by their own acknowledgements.** The
  producer flush is shared by every partition loop, so its "still queued"
  count included messages other partitions were waiting on. One stuck
  topic-partition therefore failed batches the broker had already accepted:
  the Kafka sink re-produced them (duplicates on the output topic) or sent
  them to the DLQ, and the DLQ sink reported a written message as lost. Both
  sinks now keep the flush as the nudge that hands messages to the broker and
  take the verdict from this batch's own delivery reports. A timeout now
  means this batch was not acknowledged in time, and the flush and the wait
  share one `flush_timeout_seconds` budget instead of taking one each.

## [2.1.0] - 2026-09-01

### Added

- **Operator docs site** (contract v1.22): point `ui.docs.site_dir` at a
  prebuilt static site — an mkdocs `site/`, a Sphinx build, plain HTML —
  and the worker serves it at `/docs/`. `ui.docs.anchors` binds pages of
  that site to the surfaces they explain: a task label key (or one
  specific value of it), a sink instance, a declared timeline event type,
  or a declared UI page. The operator UI shows the site as a nav entry and
  opens an anchored page beside the live view. Link templates gain a
  built-in `{docs}` base, so `ui.link_bases` may no longer define a base
  named `docs`. Paths stay inside the site: a scheme, a leading `/`, a
  `..` segment, or a duplicate match fails config load, and an escape at
  request time is a 404. An anchor that names an unknown sink, event type,
  or page logs one startup warning and renders nothing. New docs page:
  Operator Docs Site. The integration harness serves a small hand-written
  handbook with four anchors.

- **Custom timeline events** (contract v1.21): declare your own marker,
  range, or flag pin types under `ui.timeline.events` and emit instances
  with `self.timeline_event(type_name, text='', ts=None, end_ts=None,
  values=None, match=None)` from any hook, so domain events — a deploy, a
  processing window, a link out to another service — line up against the
  tasks running at the time on the Live page timeline. `action:
  highlight`/`filter` types correlate with tasks via `TimelineMatch`
  (auto-filled from the hook's offsets when omitted). Unknown types and
  malformed emissions are dropped and logged; a disabled type is a silent
  no-op. New docs page: Custom Timeline Events. The integration harness
  demonstrates all three kinds.

- **Experimental CI lanes on the next CPython release candidate.** The unit
  suite runs on the newest 3.15 candidate the pinned `uv` offers, and the
  integration harness rebuilds its images on `python:3.15-rc-slim`. Both
  lanes are non-blocking (`continue-on-error`): they report early breakage
  and never gate a merge. Supported versions stay 3.13 and 3.14.

- **Python 3.15 is advertised as supported.** The full unit suite passes on
  3.15, and the published wheel is pure Python (`py3-none-any`), so the
  existing artifact already installs there — no per-version wheel to build.
  `requires-python` is unchanged at `>=3.13`.

### Fixed

- **The experimental-CPython lanes can build `confluent-kafka` again.** With
  no wheel for a release-candidate interpreter the sdist is built instead, and
  that build needs librdkafka headers at least as new as the `confluent-kafka`
  version — which no distribution package carries, so installing
  `librdkafka-dev` failed with `requires librdkafka v2.15.0 or later`. Both
  lanes now compile librdkafka first, at the version taken from the
  `confluent-kafka` pin in `uv.lock`: `just install-librdkafka` on the unit
  lane, and one shared base image for the four harness images.

- **`timeline_event()` no longer risks crashing on extreme `ts`/`end_ts`
  values.** `datetime.timestamp()` can raise for a naive datetime the
  platform can't represent; both conversions are now guarded and fall back
  to the existing dropped-event path instead of raising into the handler.

- **Startup now warns about a custom timeline event's `link` template
  referencing an unconfigured `ui.link_bases` entry**, mirroring the
  existing probe-details warning — the link renders as plain text rather
  than failing silently with no signal to the operator.

### Changed

- **The built-in Swagger UI moved from `/docs` to `/api-docs`.** The old
  path now serves the operator docs site above. Swagger assets moved with
  it (`/api-docs/swagger-ui-bundle.js`, `/api-docs/swagger-ui.css`); the
  OpenAPI document itself is unchanged at `/api/v1/openapi.json`. Update
  bookmarks and scripts that used `/docs` for the API docs — nothing in
  the operator UI linked it.

- **`timeline_event` highlight/filter matches auto-fill from offsets, not
  window id.** The task view has no window field to correlate against, so
  an auto-filled window-id match highlighted nothing. Explicit
  `match=TimelineMatch(window_id=...)` still works unchanged.

- **Every config field now has a description on the Debug -> Config page.**
  All 195 fields in the config catalogue carry a `Field(description=...)`;
  before, 96 showed an empty description cell. A new test keeps the
  catalogue at full coverage. No key, default, or env name changed.

- **Documented a realistic per-worker task-rate ceiling.** The
  performance guide, FAQ, and config calculator now plan for at most
  ~400 tasks/s per worker instead of the earlier 4k-8k claim. The rate
  follows from the executor pool size, and the docs now warn that
  CPU-bound work in `arrange()` and completion hooks (regex work,
  nested loops over large data) stalls the event loop and lowers the
  practical maximum. The calculator caps its `max_executors`
  suggestion at 400 x task duration and says to add workers, not
  slots. The docs also note a Go implementation with an identical
  surface for high-rate small CPU-bound workloads.

## [2.0.0] - 2026-08-27

### Added

- **A `py.typed` marker, so the published package is actually typed.** Every
  module is annotated and `ty` gates them, but PEP 561 makes the marker — not
  the annotations — what tells a type checker to read an installed package.
  Without it, mypy and pyright discarded all of it for anyone who ran
  `uv add py-drakkar`. The file is tracked, so it ships in both the wheel and
  the sdist with no build-config change (verified in both artifacts), and two
  tests pin that it exists and stays empty.

- **The integration harness now verifies delivery instead of reporting it.**
  `integration/verify_delivery.py` checks the sinks against the exact set of
  requests the producer sent: nothing lost, nothing arriving that was never
  sent, per-task rows present behind every rollup, duplication inside a cap,
  and — the ordering case — no request left with `notified = false` above the
  notify threshold, which is what an `UPDATE` executed before its `UPSERT`
  leaves on disk. The producer numbers requests `req-000001`..`req-<N>` and
  the flood phase redelivers that same range, so the expected set is
  reconstructable from the message count and redelivery is under real load.
  `just verify-delivery <count>` runs it; the scheduled workflow runs it on a
  300-message corpus after waiting for the pipeline to drain. `chaos-test.sh`
  ends with the same checks and **exits non-zero when they fail** — it used
  to finish by asking the operator to look at three dashboards, so a run that
  lost records still passed. The pass/fail logic is pure and covered by the
  unit suite; the constants it shares with the producer and the handler are
  pinned there too.

- **Two gauges for the archive footprint.** `drakkar_recorder_archive_bytes`
  and `drakkar_recorder_archive_files` report this cluster's compressed
  archives in `db_dir`. Both refresh on every archive pass, including the
  ticks that archive nothing — which is when an operator asks why a volume
  is full. A shared `db_dir` is filtered to this cluster, because that is
  what its retention setting governs.

### Changed

- **Docs and comments no longer describe a second implementation.** The
  repository described itself as one half of a two-backend product, naming a
  repository nobody can open. Every rule those references justified is kept,
  restated in terms of what it actually buys: emitted arguments are sorted
  because a decoded mapping has no key order to reproduce, DLQ bytes are
  pinned because tooling byte-compares them, the SQLite schemas are a
  specification because workers read each other's files on a shared volume.
  Two doc sections that only existed to describe the other implementation
  are gone, and "mixed fleets" is now "sharing one `db_dir` across workers",
  which is what the page always documented. `drakkar/uiserver/openapi.yaml`
  is untouched on purpose: it is a vendored copy of the UI repository's
  canonical spec, pinned by checksum so it cannot be edited in place.

- **The interop suite moved out of the repository.** `test_cross_backend_db.py`,
  its fixtures and `gen_db_fixtures.py` needed a second implementation's
  engines to regenerate, so they are no longer part of the published tree or
  of `just ci`. Coverage was measured before and after: 95.88% → 95.86%,
  still above the 95 floor. `just gen-db-fixtures` is gone;
  `just gen-event-vocabulary` stays and no longer writes outside the repo.
  The event-vocabulary fixture drops its per-event backend map — the
  vocabulary and where each name is stored are what the tests pin.

- **`ui.recorder.archive_retention_days` now defaults to 30 days, not
  "forever".** Rotation, the flush buffer and the live database are all
  bounded on their own. Archives were not: nothing reclaims a `.db.gz`, so a
  worker left on its defaults grew until the disk filled. The default is now
  a horizon. **This deletes archives that earlier versions kept** — set
  `archive_retention_days: 0` to keep the old behaviour. A worker that sets 0
  logs `recorder_archives_unbounded` at startup naming the directory, the
  knob and the metric, so the choice is stated rather than discovered. One
  edge: a config with `archive_window_hours` above 360 no longer loads on the
  default retention, because retention must cover two windows; the error
  names the default and how to change it.

### Fixed

- **`exclude-newer` made `uv.lock` differ between machines.** It was written
  as a bare date, which uv resolves against *local* midnight before recording
  the instant in the lockfile — so a UTC machine wrote `T00:00:00Z` where a
  UTC+2 machine wrote `T22:00:00Z`, and the file churned on every re-lock. It
  is an explicit UTC instant now, verified stable across three timezones, and
  a test rejects a value without one. Tightening the window by those hours
  moved `idna` 3.19 to 3.18; nothing else changed.

- **The release script left the security policy behind.** The
  supported-versions table is pinned to `__version__` by a test, but
  `scripts/bump.sh` only rewrote the version and the changelog — so cutting
  1.20.0 produced a tree that failed its own gate and CI went red on the
  release commit. The script now moves the table too, refuses upfront if the
  table is not where it expects, and reports the transition in the release
  plan. `test_release_script_updates_every_version_pinned_file` checks that
  every version-pinned file is in the release commit. The Go backend had the
  same latent gap and carries the same fix.

## [1.20.0] - 2026-08-26

### Added

- **A `LICENSE` file.** `pyproject.toml` and the README have always said
  MIT, but the text was never in the repository, so the published sdist and
  wheel carried a license field with nothing behind it and GitHub could not
  detect the license. `license-files = ["LICENSE"]` puts the text in both
  artifacts (verified: `dist-info/licenses/LICENSE` in the wheel,
  `License-File: LICENSE` in `METADATA`).

### Changed

- **The recorder's 30 event names are one `EventType` enum**
  (`drakkar.recorder.schema.EventType`) instead of a string literal at
  every write and every comparison. The names are a cross-backend
  contract, so both backends now declare them once and pin them against
  one shared fixture, `tests/fixtures/event_vocabulary.json` (regenerate
  with `just gen-event-vocabulary`; the Go repo vendors a byte-identical
  copy). The fixture also records which backend emits each name —
  `offload` is Python-only — and which are stored in `events` versus
  broadcast on `/ws` only (`throughput`). No wire change: `StrEnum`
  members are the same strings in SQL, in JSON and in a `/ws` frame.
  Documented in `drakkar-ui/docs/api-contract-v1.md`.

- **`drakkar/config.py` is now a `drakkar/config/` package**, split per
  domain: `kafka`, `sinks`, `runtime`, `ui`, `cache`, `webapp` and the
  `root` model with the loader. Every name is re-exported from
  `drakkar.config`, so no import changes.

- **The pure SQL/MQL/HTTP-body template helpers moved next to the sinks
  that use them**: `drakkar.pgsql` → `drakkar.sinks.pgsql`, `drakkar.mql` →
  `drakkar.sinks.mql`, `drakkar.http_encoding` →
  `drakkar.sinks.http_encoding`. They lived at the package root only
  because `drakkar/sinks/__init__.py` imported every sink class eagerly,
  and each sink imports `drakkar.config`, which needs the helpers. That
  package now imports nothing at module scope: the re-exports resolve
  lazily and the built-in sinks are a table of import paths that
  `SinkRegistry.get()` resolves on first lookup. Public behaviour is
  unchanged — `from drakkar.sinks import SinkManager` and
  `SinkRegistry.all_names()` answer exactly as before.

- **CI/release workflow hardening.** Every workflow now declares
  `permissions: {contents: read}` (only `docs.yml` did; the rest inherited
  whatever the repository default granted), a `concurrency` group, and
  `timeout-minutes` on each job so a hung test fails instead of holding a
  runner for six hours. CI cancels a superseded run; release and integration
  never cancel one in flight. `setup-uv` is pinned to an explicit version
  instead of floating to `latest`. The release `publish` job now repeats
  `contents: read` alongside its `id-token: write` — a job-level
  `permissions` block replaces the workflow-level one rather than merging
  with it, so `actions/checkout` was relying on the inherited default.

### Fixed

- **`ui_source` claimed a served bundle when none was served.**
  `GET /api/v1/identity` reported `ui_source: "release"` alongside
  `ui_version: null` whenever no drakkar-ui bundle could be resolved — the
  one state this pair of fields exists to distinguish. The contract reserves
  `""` for it. `create_ui_app` now derives the label from `ui_root` instead
  of defaulting it, so the two fields cannot disagree for any caller. The
  canonical OpenAPI spec dropped its `enum: [release, embedded, builtin]`,
  which still named the baked-in bundle and the server-rendered pages that
  went away in 1.19 and had no value for API-only at all. The Go backend
  reported `"builtin"` in the same state and carries the matching fix.

- **The vendored Swagger UI had no version record.**
  `drakkar/uiserver/swagger/` carries ~1.7MB of third-party JavaScript that
  is served offline and shipped in the wheel, with nothing saying which
  release it came from and no way to refresh it. The lockfile does not cover
  it, pip-audit cannot see it and Dependabot has no manifest to read, so an
  advisory against it had no answerable "are we exposed?".
  `swagger/VERSION` now records it (5.32.8), `just vendor-swagger <version>`
  refreshes it, and a test compares the record against the version the
  bundle stamps into itself, so re-vendoring without updating the record
  fails. The Go backend carries the same three pieces.

- **The security policy covered no released version.** The
  supported-versions table still said `1.0.x` while the project was on
  1.19.0, so a reporter checking whether their version was in scope got no
  answer from the document that exists to tell them. It names the current
  series now, says plainly that fixes land on the latest minor only, and a
  test pins the table to `__version__` so it cannot fall behind again. The
  Go backend had the same table and the same gap.

- **The `uv exclude-newer` supply-chain pin was commented out.** It was added
  deliberately, then disabled, and the comment explaining what it protects
  was left in place — so `pyproject.toml` described a mitigation that was not
  in force, and the pinned date had gone four months stale. It is live again
  at a date about a week behind today; re-resolving against it changed no
  package version, only the `[options]` marker `uv.lock` now records. Two
  tests fail if it goes missing or lands in the future, and `CONTRIBUTING.md`
  says to bump it when upgrading a dependency.

- **The vendored OpenAPI spec had drifted from the canonical one.** Both
  backends served an `origin` query parameter on `GET /api/v1/events` that
  `drakkar-ui/docs/openapi-v1.yaml` did not describe, so the published
  contract was wrong for anyone generating a client from it. The route-parity
  test compares the path inventory only, so it could not see a parameter
  added to a vendored copy in place. `just sync-openapi` now records
  `drakkar/uiserver/openapi-v1.sha256` beside the copy it installs and a new
  test pins it, so editing the vendored spec instead of the canonical one
  fails here. The Go backend carries the same guard.

- **The merged debug database was world-readable.**
  `POST /api/v1/debug/merge` writes `merged-<ts>.db` into `ui.recorder.db_dir`,
  a shared volume. `merge_databases()` let SQLite create that file, so it
  landed at the umask default (0644) instead of 0600, and the `-wal`/`-shm`
  sidecars copied the same mode. The file holds the recorder events of every
  worker in the fleet, so any local user could read them. It is now secured
  before the driver opens it, the way the recorder, the cache and the archive
  merge already do.

- **The chaos-test harness called a removed endpoint.** `integration/chaos-test.sh`
  polled `/api/dashboard`, which went away with the legacy unprefixed
  routes in 1.19. Every curl there ends in `|| echo "0"`, so each worker
  read as "zero tasks completed" and the whole scenario reported
  plausible-looking nonsense instead of failing. Now `/api/v1/dashboard`,
  with a unit test pinning every path the harness calls against the
  vendored OpenAPI artifact. The same fix landed on the Go harness.

- **Documentation that still described the pre-1.19 UI.** The route-module
  docstrings advertised the removed server-rendered pages (`/`, `/live`,
  `/history`, `/debug`) and the unprefixed `/api/*` aliases; `AGENTS.md`
  mapped a `drakkar/templates/` directory that was deleted; and
  `docs/features.md` told air-gapped operators that "the built-in pages
  serve everything the SPA does", which is no longer true — the correct
  answer is to stage a bundle with `drakkar-ui fetch` or mirror
  `ui.release.repo`. Tests now pin the docstrings against the served route
  table and the `AGENTS.md` map against the tree.

  A second pass caught what that sweep missed: `AGENTS.md` still ended the
  UI resolution ladder at "the release embedded as package data", refreshed
  by `just embed-ui vX.Y.Z` — no such recipe, no such bundle, and no such
  fallback since 1.19. A worker that resolves nothing runs API-only and
  answers page requests with 503. A new test fails when any document
  references a `just` recipe the justfile does not declare, which is how
  `just embed-ui` outlived its own deletion.

  The docs landing page carried the same claim from the other direction —
  it sold the operator UI with "built-in fallback pages when offline",
  contradicting `docs/features.md` two pages away. It is the first thing a
  new reader learns about the UI, and it set an expectation that fails
  exactly during an outage.

### Removed

- **The pre-1.0 migration guards for retired config keys.** The `debug.*`
  section, the `DK_DEBUG__*` env scan, the flat `ui.*` bundle keys
  (`release_repo`, `pinned_version`, `cache_dir`, `check_update`) and the
  three retired recorder keys (`rotation_interval_minutes`,
  `retention_hours`, `retention_max_events`) no longer produce a migration
  error. They are unknown keys now: a stale `debug:` section fails as an
  unknown top-level section, and the nested ones are ignored. Delete them
  from your config. Both backends dropped these guards together.

- **The `dev` extra.** `pip install py-drakkar[dev]` no longer exists — it
  published the test runner and the linter to anyone installing the library.
  Every development tool now lives in `[dependency-groups].dev`, which `uv`
  installs by default and never publishes, so the two lists that had to be
  kept equal by hand are one list. `perf` (orjson) stays as the only
  published extra, since that is a genuine runtime opt-in. The justfile
  recipes drop their `--extra=dev` selections, which also removes the
  venv-eviction hazard the old comment described: recipes no longer differ
  in which selection they pass, so nothing re-syncs between them.

- **The unused `httpx2` dev dependency.** Nothing in the repository imports
  it. (`httpx` itself is a runtime dependency and is unaffected.)

- **`jinja2` from the integration worker images.** The framework dropped
  the Jinja templates in 1.19; the images kept installing the package.

## [1.19.0] - 2026-08-25

### Removed

- **The built-in server-rendered pages.** `drakkar/templates/` (10 Jinja
  templates), the `include_html` branches in the route modules, and the
  `jinja2` runtime dependency are gone. Every backend now serves exactly
  one UI — the versioned `drakkar-ui` bundle — instead of maintaining a
  second, near-unused copy that every feature had to be built into twice.

- **The `drakkar-ui` release embedded as package data** (`drakkar/uihost/bundle/`,
  ~5 MB of the wheel) and the `just embed-ui` recipe that refreshed it.
  Release tags are immutable, so a bundle downloaded once serves from the
  shared cache on every later start, offline ones included; the embedded
  copy only ever covered the *first* start on a host that could not reach
  the release source. With nothing cached the worker now runs **API-only**:
  `/api/v1/...`, the Kubernetes probes and the event WebSocket are
  unaffected, and page requests answer **503** naming the ways to supply a
  bundle. For an air-gapped deployment, stage one with
  `drakkar-ui fetch --version=vX.Y.Z` or point `ui.release.repo` at an
  internal mirror.

- **The legacy unprefixed `/api/*` routes.** Every JSON endpoint now lives
  under `/api/v1` and nowhere else. The unprefixed paths existed only for
  the built-in pages' inline JavaScript — the `drakkar-ui` SPA has always
  called `/api/v1` — so they went with the pages, and with them
  `register_v1_aliases`, its `_V1_EXTRA_ALIASES` table and the startup
  guard that reflected over FastAPI's router internals. The route table and
  the OpenAPI artifact are roughly half their previous size.
  `GET /debug/download/{filename}` moved to
  `GET /api/v1/debug/download/{filename}`. `/healthz`, `/readyz` and `/ws`
  stay unprefixed (kubelet and browser contracts).

- `ui_source: "embedded"` from `GET /api/v1/identity` — only `"release"`
  remains, and `ui_version` is `null` when no bundle is being served.

- `{worker_id}` / `{cluster_name}` expansion in `ui.custom_links` URLs.
  That expansion happened only while rendering the built-in dashboard; the
  API has always passed `custom_links` to the SPA verbatim, per the
  contract. Configure the final URL directly.

### Added

- `GET /api/v1/events?origin=kafka|http` — filter the event feed to
  Kafka-origin tasks or webapp requests. The `drakkar-ui` History page has
  been sending this parameter, and neither backend implemented it, so its
  origin radio silently did nothing.

### Fixed

- **`on_startup` can now tune `sinks.circuit_breaker` and
  `sinks.delivery_timeout_seconds`.** `DrakkarApp.__init__` built the
  `SinkManager` from copies of those two values, and it runs before the
  hook — so a handler that tuned them there was silently ignored, while the
  same handler worked on a Go worker (Go builds its sinks after the hook).
  The manager now reads the live `sinks:` section instead of copies, and
  the sinks are registered after the hook, so both backends behave the
  same. The two settings are gone from the
  `on_startup_config_change_ignored` warning, which now lists the same set
  on both backends.

### Changed

- The debug UI's event queries and the folds that turn their rows into
  what a page renders now live in `drakkar/recorder/queries.py` instead of
  inside the route closures in `drakkar/uiserver/routes_live.py` and
  `routes_pages.py`. No behaviour change; the aggregations (the timeline's
  retry grouping, the per-task state fold, the task-detail reconstruction)
  are now unit-testable without building a FastAPI app, and the Go backend
  has one file to diff its own queries against. Mirrored there as
  `internal/uiserver/readmodel.go`.

### Fixed

- **The `<worker>-live.db` link stopped refreshing after one crash.** The
  recorder publishes that symlink through a `.tmp` and an `os.replace`, so
  peer discovery never sees a half-created link — but it did not clear a
  leftover `.tmp`. A worker that died between the two syscalls left one
  behind, and from then on every `os.symlink` raised `FileExistsError`
  inside a bare `except OSError: pass`: peers, cross-worker traces and the
  UI kept resolving that worker to whatever database it had rotated away
  from at the moment it died. The cache engine's copy of the same code
  already cleared the stale `.tmp`; the two are now one helper
  (`drakkar.dbfiles.atomic_symlink`) used by both. A link that genuinely
  cannot be published now logs one `db_live_link_failed` warning per link
  instead of nothing at all. Same fix on the Go backend.

### Added

- `on_startup_config_change_ignored`: a startup warning naming every config
  setting an `on_startup` hook changed that the worker had already
  consumed. `DrakkarApp.__init__` builds the sink manager, the handler's
  app config and the worker/cluster names before the hook can run, so
  changing `app`, `sinks.circuit_breaker`, `sinks.delivery_timeout_seconds`,
  `cluster_name`, `cluster_name_env` or `worker_name_env` in the hook did
  nothing and said nothing. It still does nothing — that is now documented
  in `docs/handler.md` and reported, with what consumed each setting. The
  Go backend emits the same event; its list is shorter because it builds
  sinks after the hook (see `docs/configuration.md`).

### Changed

- The rules that decide what happens to a failed task — what an `on_error`
  list return means, when the retry budget is spent, how a replacement is
  linked to its parent, what a raising `on_task_complete` synthesizes — now
  live in one place, `drakkar/taskflow.py`, instead of once in the
  production pipeline and again in the message probe. The probe exists to
  answer "what would production do with this message", so a divergence
  there was a silent wrong answer; now both call the same functions. No
  behaviour change, and the Go backend's `internal/taskflow` mirrors it.

- The flight recorder is now four focused modules instead of one 3,000-line
  class. `drakkar.recorder.fanout` owns the live `/ws` fan-out,
  `drakkar.recorder.queries` every SELECT it answers,
  `drakkar.recorder.writer` the `record_*` event builders, and
  `drakkar.hostinfo.HostSampler` the per-tick host snapshot;
  `drakkar.recorder.core.EventRecorder` keeps the storage lifecycle and
  stays the single public entry point, so no call site changes. The layout
  now matches the Go backend's `internal/recorder` file for file. Direct
  importers of private names from `drakkar.recorder.core` (`WSSubscriber`,
  `LiveEvent`, `_ScanBudget`, `CROSS_TRACE_MAX_FILES`, `_byte_len`,
  `_capped_stdin`) import them from the new modules.

## [1.18.0] - 2026-08-24

### Added

- `sinks.kafka.<name>.flush_timeout_seconds` and `dlq.flush_timeout_seconds`
  (both default 30.0): a bound on the producer flush that ends every Kafka
  delivery and every DLQ write. Unbounded, `flush()` is librdkafka's
  `flush(-1)` — against a wedged broker it blocks until `message.timeout.ms`
  (300 s by default), and it holds one of the producer's executor threads
  while it waits, so a handful of stuck deliveries starve every other
  delivery on the same producer. `sinks.delivery_timeout_seconds` cannot
  rescue that: cancelling the await does not stop the thread. A flush that
  leaves messages queued now raises `TimeoutError` — classified transient, so
  the circuit breaker sees the outage — instead of `RuntimeError`.

- `sinks.delivery_timeout_seconds` (default 30.0): a budget for one sink
  delivery — framework-internal transient retries included — and for one
  sink close during shutdown. Sinks whose driver accepts one also apply it
  as their own transport timeout (asyncpg `command_timeout`, redis-py
  `socket_timeout`, PyMongo `socketTimeoutMS`), which were all unset. A sink
  whose server stopped answering on a still-open TCP connection previously
  blocked its partition forever: the circuit breaker only counts a failure
  when a call returns, so `/readyz` kept reporting ready while the worker
  did no work, and every rebalance then spent the whole drain budget
  waiting. A timeout is now a transient delivery failure naming the sink and
  the budget.

### Fixed

- **Security: the HTTP servers now bound what a client can hold open.**
  Neither uvicorn config set any transport limit, so a client that dribbled
  bytes — or simply opened connections and left them — could pin
  connections, tasks and memory in the process that also runs the pipeline
  and answers the Kubernetes probes. The Go backend has carried these on
  its `http.Server` since it was hardened; Python had none of them. Now,
  matching Go's values:

  - keep-alive connections idle for 120 s are reaped, and the request
    header section is capped at 64 KiB, on **both** the webapp and the
    debug UI server;
  - the webapp's body **read** is bounded in time
    (`request_timeout_seconds` + 30 s → **408** `request_timeout`). The
    size cap alone was never a slow-loris defence: a client can stay under
    `max_body_bytes` indefinitely by sending one byte at a time. Go gets
    this bound from `http.Server.WriteTimeout`; uvicorn has no equivalent;
  - the debug UI server rejects a declared body over 10 MB with **413**
    before anything buffers it (the probe's own limit is a pydantic field
    constraint, which fires only after the whole body is in memory);
  - `POST /api/v1/debug/probe` sheds past 16 queued probes with **429**
    and `Retry-After: 1` (contract v1.20) instead of growing an unbounded
    queue of pinned requests;
  - one Kafka read-stream request is capped at 120 s end-to-end, so a
    window that can never close — its offsets compacted or aged out — no
    longer spins holding a consumer and a connection.

  `docs/webapp.md` gains a "Front it with a proxy" section: these are
  backstops, not a replacement for a reverse proxy owning connection-level
  concerns.

- **Security: a non-ASCII bearer token no longer turns a webapp request
  into a 500.** `hmac.compare_digest` raises `TypeError` on non-ASCII `str`
  operands, so `Authorization: Bearer é` produced an unhandled exception —
  HTTP 500 with an ERROR-level traceback and the request's metrics skipped
  — for anyone who could reach the ingress. Such a token is now a plain
  `401`, the same guard the UI server already had. A non-ASCII token in the
  **configuration** is rejected at load with a message saying why, instead
  of locking every client out at runtime; the Go backend, whose byte-wise
  comparison never raised, gained the same config validation so both
  backends accept the same YAML.

- **Security: `executor.env` and every `*.client_config` are masked in
  `GET /api/v1/config-reference`.** `executor.env` is the documented way to
  hand credentials to the handler binary, and `client_config` is librdkafka
  passthrough where only four keys are reserved — so `sasl.password` and
  `ssl.key.password` belong there. Both were returned verbatim by the
  configuration page, which is unauthenticated by design. The recorder
  already sanitized the *same* `executor.env` by key name before storing
  it, so the two surfaces disagreed about what counts as a secret; they now
  share one function. Values under a secret-looking key name are replaced
  with `***`, other values have URL credentials stripped, and everything
  else stays readable — the page is an operator tool. Matched in the Go
  backend.

- **Security: the database download and merge endpoints now serve recorder
  database files only.** They checked the requested name for path
  separators, a leading dot and header-injection characters, then served
  whatever it pointed at — so with the default `ui.recorder.db_dir` of
  `/tmp`, any readable file there could be fetched by exact name, including
  files belonging to other programs. Names must now match
  `[\w.-]+\.db`, which covers every shape the recorder and the merge
  endpoint produce (timestamped DBs, the `-live.db` / `-cache.db` symlinks,
  `merged-*.db`). Archives are unaffected — they are `.db.gz` and keep
  their own route and pattern. Matched in the Go backend.

- **Security (high, memory-only mode only): `ui.recorder.db_dir: ""` turned
  the database download and merge endpoints into an arbitrary-file read and
  write of the worker's working directory.** `os.path.join('', name)` is
  just `name` and `os.path.realpath('')` is the current directory, so the
  containment check passed for any regular, non-dotfile name sitting next
  to the process — `GET /debug/download/drakkar.yaml` returned the
  worker's own configuration, SASL passwords and sink DSNs included, and
  merge wrote its output there too. The debug UI is unauthenticated by
  design, so with a memory-only recorder this was reachable by anyone who
  could reach the port.

  There is no database directory in that mode, so download, merge and
  archive download now answer **404** instead of trying to contain a path
  with no root. Containment itself moved from a string-prefix comparison
  to `Path.resolve()` + `is_relative_to()` against a non-empty absolute
  root. The Go backend rejected these already, but only as a side effect
  of `filepath.EvalSymlinks("")` returning `"."`; it now refuses
  explicitly, with the same 404.

### Changed

- A cache miss that falls through to SQLite costs **one** aiosqlite round
  trip instead of three. `Cache.get()`'s DB fallback used the natural
  `execute` / `fetchone` / cursor-close spelling, and aiosqlite queues each
  of those onto its single worker thread and awaits a future — three hops
  (~200-300 us) to read one row, on a connection the cache UI endpoints
  share. It now uses `execute_fetchall`, which runs the execute and the
  fetch inside a single queued call. A handler that reads the cache per
  task and misses often was limited by this. The Go backend's
  `QueryRowContext` was already a single round trip.

- **Offset commits are coalesced.** A commit was made per completed
  message: a synchronous broker round trip, serialized per partition by the
  commit lock. With a low-fan-out handler — one task per message — that made
  the commit rate the message rate, and completions queued behind the lock
  waiting for it. A partition now sends when its watermark has moved 300
  offsets or 500 ms after the oldest uncommitted advance, whichever comes
  first, bounding the rate at about two per second per partition.

  At-least-once is unchanged: deferring a commit can only make a restarted
  worker redo work it already did, never skip it. The revoke, drain and
  shutdown paths each force the pending commit before the partition is
  released, so a handover never redelivers because of batching. Both
  backends use the same thresholds. `docs/performance.md` — which described
  the commit as asynchronous, which it never was — and `docs/data-flow.md`
  are corrected.

- **`PRAGMA synchronous=NORMAL` on every WAL writer** — the recorder
  (rotation included), the handler cache and the `.dbstats` cache. SQLite's
  default `FULL` fsyncs the write-ahead log on every commit, and these
  stores commit often: the recorder on its flush interval, on each state
  sync and on any UI poll that forces a flush. On a network-mounted
  `db_dir` each fsync costs tens of milliseconds and reads queue behind it.
  `NORMAL` syncs at checkpoints instead. It stays fully safe across an
  application crash and can lose only the most recent transactions if the
  **host** loses power — the right trade for a flight recorder and two
  caches, none of which is a system of record. Documented in
  `docs/local-databases.md`; matched in the Go backend, which sets it as a
  DSN pragma so pooled reconnects keep it.

- The databases-page stats warmer refreshes only the worker's **own** live
  database. Every worker sharing a `db_dir` used to delta-scan every other
  worker's live database on each sweep (default: once a minute), and those
  rows carry stdout/stderr, so each scan touches many pages. Across a fleet
  that is N x N reads a minute over a directory that is usually
  network-mounted, for a page nobody may have open. The `.dbstats` cache is
  shared, so each worker warming its own file keeps the whole page warm. A
  peer's row can lag by up to that peer's warm interval in the background;
  opening the Databases page still refreshes every row on demand.

- Sizing a task's stdin and stdout no longer encodes them. Both are measured
  in bytes once per task on the event loop, and both did it by building a
  full UTF-8 copy purely to take its length — at the throughput the executor
  pool targets, hundreds of megabytes a second of copying and garbage. Text
  that is ASCII (the common case for both streams) is now measured with a
  flag check and a character count; non-ASCII text still pays one encode.
  `ui.recorder.store_stdin` capping also stops encoding when there is no cap
  or the text already fits. Recorded values are unchanged, and still equal
  the Go backend's byte-for-byte — both replace each invalid byte with
  U+FFFD before measuring.

- **Contract v1.20** — `GET /api/v1/live/overview` reports `running_tasks`
  and `pending_tasks` as **counts** instead of maps keyed by task id. The
  maps carried one entry per in-flight task, `args` included, and the
  running/pending split came from an SQL anti-join over every
  `task_started` row in the open recorder DB — no time bound, no `LIMIT`,
  and a forced recorder flush first. One source message can arrange a
  thousand tasks, so opening or refreshing the Live page on a busy worker
  could stall the event loop for seconds, and concurrent viewers stacked
  those queries. The split now comes from in-memory pipeline state (the
  executor pool's slot-holding task ids, probed against the partition
  processors), which touches no database, so the Live page also keeps
  answering while the recorder DB is wedged. No UI release ever read
  either map, and `openapi-v1.yaml` already typed both fields as
  integers.

- `DeliveryAction.RETRY` is documented as at-least-once over the whole
  payload group: a retry re-delivers every payload, including any the failed
  attempt already applied. That was always the behaviour — partial
  application before an exception is normal for the HTTP, Kafka, Postgres,
  Mongo and filesystem sinks — but nothing said so, and the docs recommended
  `RETRY` for the HTTP sink. The `sink_delivery_retry` warning now carries
  the payload count and states the re-application, and the sink and handler
  guides explain when to prefer `DLQ` instead.

### Removed

- `EventRecorder.get_active_tasks()`. Its only caller was the live
  overview, and the query it ran was the unbounded anti-join described
  above.

- The per-task `executor_task_completed` debug log. It fired once per
  completed task — over a thousand times a second at the throughput the pool
  targets — and because structlog's async methods hop through the default
  thread pool *before* the level filter runs, it cost a thread round trip
  even with debug logging off. The flight recorder already records
  `task_completed` with more detail. Dropped in both backends so a mixed
  fleet emits the same log vocabulary.

### Changed

- The remaining hot-path log statements — the sink circuit-open and
  DLQ-drop paths, the per-message delivery failures in the partition
  pipeline, and the idempotent transient-retry line — now use the
  synchronous structlog methods instead of the `await logger.a*` variants,
  the same rule the partition pipeline already applied to
  `executor_task_failed`. The async variants cost roughly 8x the sync call
  and add a scheduling point, and they fire exactly when the worker is
  already struggling.

### Fixed

- A circuit-open batch with no DLQ configured no longer drops silently. The
  handler was asked what to do and its answer was discarded, so `SKIP`,
  `RETRY` and `DLQ` all ended the same way: payloads dropped, offset
  committed, nothing counted. Now `SKIP` is a counted drop, and `DLQ` and
  `RETRY` follow `dlq.on_send_failure` — `stall` holds the offsets for
  replay, `drop` counts `drakkar_dlq_dropped_payloads_total` and logs
  CRITICAL.

- The Postgres sink capped a multi-row `INSERT` at 65535 bind parameters,
  the wire-protocol limit, but asyncpg refuses a statement above 32767. Any
  batch past that failed and silently fell back to one statement per row —
  1000 rows of 33 columns is inside the fan-out this project targets, so
  large batches quietly stopped being batches. The cap is now the driver's.
  A batch that falls back is also reported: a `sink_batch_fallback_per_row`
  warning carrying the batch error, and a
  `drakkar_sink_batch_fallbacks_total` counter.

- The flight recorder writes its buffer in chunks of 5000 rows instead of
  one statement per flush, and hands the event loop back between chunks.
  Building the row tuples for a whole flush ran on the loop and stalled it
  for tens of milliseconds at high event rates. The chunk is now also the
  unit of loss: a chunk that keeps failing is dropped after
  `max_flush_retries`, where previously the entire buffer was — a
  fifteen-second SQLite stall could cost every event held.

- The flight recorder starts a flush early, without waiting out
  `flush_interval_seconds`, once its buffer is half full. A burst is written
  out instead of filling `max_buffer` and evicting events.

- An archive pass could merge and delete a *peer's* live database in a
  shared `db_dir`. Source selection excluded only symlinks and the pass's
  own database, and settledness read only the main file's mtime, which
  under WAL moves on checkpoint rather than on every write — so a worker
  rotating hourly saw a worker rotating daily as settled. The victim kept
  writing to an unlinked inode and disappeared from autodiscovery and cache
  peer sync. Every `<worker>-live.db` symlink target is now excluded
  whoever owns it, and settledness also reads the `-wal` sidecar.

- The flight recorder no longer buffers events it can never write. In
  memory-only mode (`db_dir` empty) and with `store_events: false` there is
  no flush loop, so the ring buffer filled to `max_buffer` and then counted
  every further event in `drakkar_recorder_dropped_events_total` — a
  permanently firing alert, and up to `max_buffer` events of dead memory
  holding whole subprocess stdout/stderr. The live WebSocket stream is
  unaffected.

- Every DLQ write waited about one second: `DLQSink.send()` produced the
  message but never flushed the producer, so the message sat in the client
  buffer until its inactivity timer fired. The DLQ is on the hot failure
  paths, so a sink outage throttled each partition to roughly one batch per
  second and ate the rebalance drain budget. `send()` now flushes, and it
  also checks the delivery report — a broker refusal arrives inside the
  report rather than as an exception, so a failed DLQ write used to be
  reported as confirmed and the source offsets committed past it.

- A worker whose startup failed after the flight recorder or the cache had
  opened its SQLite connection stayed alive forever instead of exiting.
  The startup sequence now runs the same shutdown path as the poll loop,
  so an unreachable broker or sink makes the process exit non-zero and the
  orchestrator restart it.

### Removed

- The `net_io` WebSocket heartbeat: the worker no longer samples network
  RX/TX rates (`/proc/net/dev`) or NFS read/write byte rates
  (`/proc/self/mountstats` `bytes:`), and `resource_sample` no longer
  carries `rx_bytes_total` / `tx_bytes_total`. Per-mount NFS RTT and
  retransmit health in `resource_sample` is unchanged (contract v1.19).

### Changed

- Throughput windows are now 1, 5, and 30 seconds only — the 60 s and
  300 s windows are gone from the `throughput` WS frame, the
  `worker_state.throughput` JSON, and the `window` label of
  `drakkar_throughput` / `drakkar_task_rate`. The Live timeline draws the
  5 s window by default (contract v1.19).

## [1.17.1] - 2026-08-23

### Changed

- Update dependencies: confluent-kafka 2.14.0 -> 2.15.0, pytest 9.0.3 ->
  9.1.1, pydantic 2.13.0 -> 2.13.4, pydantic-settings 2.14.2 -> 2.15.0
  (floors raised to match).

## [1.17.0] - 2026-08-23

### Added

- Worker-liveness detection (contract v1.18): each entry in the workers
  list now carries `last_seen_ts` (newest `worker_state.updated_at`
  heartbeat, falling back to the newest event timestamp; `null` when
  neither exists) and `online`. A worker is online when its heartbeat is
  no older than the new `ui.workers_offline_after_seconds` (default 30,
  env `DK_UI__WORKERS_OFFLINE_AFTER_SECONDS`); the worker answering the
  request is always online. Crashed or OOM-killed workers, whose
  `-live.db` symlink is never removed, now show as offline instead of
  looking healthy forever. Peer scan failures during discovery are
  logged (`recorder_peer_scan_failed`) instead of skipped silently.

- User-defined app config (contract v1.17): a handler declares its own
  Pydantic model (`app_config_model` / `app_env_prefix` class attributes)
  and the framework loads it from the reserved `app:` section of the same
  `drakkar.yaml`, plus env overrides under the handler's own prefix
  (`MYAPP_SCORING__URL`), with the framework precedence (defaults → YAML →
  env). Validated fail-fast at startup and exposed as `self.app_config`
  before `on_startup` runs. The config-reference endpoint gains a runtime
  `Application` group built from the model — descriptions, env names,
  defaults, and nesting like framework fields, secrets (`SecretStr` or the
  `drakkar_secret` marker) masked. `DK_APP__*` env vars are rejected with
  a pointer to the handler prefix; a non-empty `app:` section with no
  declared model logs `app_config_ignored`. Standalone loading via the new
  public `load_app_config()`. New docs page `docs/app-config.md`.

### Fixed

- Recorder: a flush interrupted by cancellation (UI timeout, shutdown) now
  re-queues its batch instead of losing it; all SQLite error types go
  through the same retry/drop accounting; `stop()` always completes its
  teardown.
- Recorder: `cross_trace_by_label` now scans peer databases off the event
  loop with the same scan budget as `cross_trace`.
- File sink: writes happen on a worker thread, not on the event loop; a bad
  path anywhere in a batch now fails before any byte is written.
- Sinks: deliveries that exhaust their retries now go to the DLQ under the
  configured `dlq.on_send_failure` policy instead of being dropped
  silently. A sink that is not connected raises instead of silently
  confirming. `deliver_all` settles every sink group before raising.
- Sinks: `RedisPayload` now rejects `script`/`keys`/`args` on non-script
  operations instead of silently ignoring them.
- Postgres sink: the connect log now redacts the full DSN, including
  password-style query parameters.
- Cache: one writer lock serializes flush, cleanup, and peer-sync commits;
  a failed flush rolls back its open transaction. A read no longer
  overwrites a newer concurrent write (or resurrects a delete) when it
  warms memory from SQLite. A deadline-cancelled peer-sync commit is
  awaited by the next cycle and by `stop()`.
- Pipeline: an exception from `on_window_complete` no longer skips the
  window's recorder event and offset commit. The shutdown drain processes
  the backlog in `window_size` chunks instead of one unbounded window.
- Archive merge: merged databases now carry `labels`, `origin`,
  `client_name`, and `request_id`, so archived events keep label tracing
  and webapp attribution. Merge and dbstats failures are logged instead of
  swallowed silently.
- Event loop: peer discovery scans, webapp start/stop waits, UI-server
  thread join, and watchdog file I/O all run on worker threads. The UI
  server now verifies its port bind at startup and fails loudly, matching
  the Go backend.
- The runtime-health routes now honor `ui.auth_token` like every other
  API route (they were the only router without the bearer-token gate).
- Documentation accuracy pass: correct stale claims (executor `PriorityGate`
  and process-group kill, precomputed-task metrics, webapp 429 body and
  ports, periodic metric names, recorder flush buckets, worker_state
  columns, cache browser defaults, filesystem sink example), repair three
  broken anchors, and document previously missing config sections
  (`throughput:`, `io:`, `offload:`, consume pause, probe details,
  annotations, custom sinks, DLQ security) across configuration.md,
  config-reference.md, features.md, handler.md, observability.md, and the
  docs home page.

### Changed

- Rewrite the README as a short GitHub-first overview: features, one
  quick-start example, and links into the docs site. Details that lived
  only in the README now live in the docs.
- Replace the architecture diagram on the docs home page with a clearer
  pipeline view: window, user hooks, subprocess pool, sinks, DLQ, and
  watermark commit.
- Condense AGENTS.md to the non-derivable facts: cross-backend contract,
  invariants, commands, and footguns.
- Test-suite cleanup: remove tests that re-tested libraries or duplicated
  other tests, replace wall-clock timing assertions with deterministic
  synchronization, and drop seven seconds of real sleeps from the rotation
  tests.

## [1.16.0] - 2026-08-21

### Added

- `io.max_threads`: size asyncio's default `to_thread` executor — the one
  pool every blocking call from handlers and the framework shares. Python
  caps it at `min(32, cpu_count + 4)`, which silently limits blocking-I/O
  fan-out on many-core hosts; 0 (the default) keeps Python's sizing. New
  docs page "Threads & Pools" maps the event loop, the executor
  subprocesses, the blocking-I/O pool, and the offload pool — which
  mechanism fits which work, and how to read saturation of each from the
  observability stack.

## [1.15.0] - 2026-08-21

### Changed

- `offload.max_threads` now defaults to `0` = automatic sizing:
  `ceil(executor.max_executors / 4)` with a minimum of 2 (pool 8 -> 2 threads,
  9 -> 3, 13 -> 4), so bigger executor pools get proportional offload
  headroom without a second knob. An explicit value still wins untouched.

### Added

- Task cost, speed, and throughput (contract v1.16, opt-in via
  `throughput.cost_label`): name a numeric task label that correlates
  with each task's computational hardness — file size, a computed score,
  any unit. Counted completions gain `cost` and `speed` (cost/duration)
  in their `task_completed` metadata and on `GET /api/v1/recent-tasks`
  rows; a per-second broadcast-only `throughput` WS frame carries
  sliding-window aggregates (throughput, task rate, task count) for the
  fixed window set 1/5/30/60/300 s; new Prometheus series
  `drakkar_task_speed`, `drakkar_throughput{window}`,
  `drakkar_task_rate{window}`; `worker_state` rows snapshot the windows
  as JSON in the new `throughput` column, so merged fleet databases
  replay throughput history. `throughput.min_cost` excludes tasks whose
  fixed overhead would fabricate misleading speeds; failed and
  precomputed tasks are never counted. New docs page: Throughput. The
  integration demo's main worker enables it with the scan target's byte
  size as the cost.

## [1.14.1] - 2026-08-20

### Fixed

- The first opt-in runtime probe now fires immediately after start. Before,
  the probe scheduler compared `time.monotonic()` — which counts from boot
  on Linux — against a zero baseline, so on a freshly started host the
  first `runtime_probe` event silently waited until host uptime exceeded
  `runtime_health.probe_interval_seconds`.

## [1.14.0] - 2026-08-20

### Added

- Host-pressure sampling (contract v1.15): `resource_sample` events now
  carry load averages, PSI pressure percentages, cgroup CPU-throttle
  deltas, and per-NFS-mount health (`ops`, average `rtt_ms`, `retrans`
  per interval). These answer "which resource is the host fighting for"
  during an incident and replay from recorded databases. New docs page:
  Host Pressure.
- Runtime lag episodes (contract v1.15): every degraded/stalled span now
  produces one `runtime_lag_episode` event with stack samples aggregated
  across the whole span, loop-thread CPU time, host evidence, and a
  verdict — `blocked`, `cpu_bound`, `starved`, or `inconclusive`. The
  `/runtime/health` snapshot reports the open episode with a running
  verdict, so the UI can show the diagnosis during the incident. This
  removes the old blind spot where diffuse starvation showed a `stalled`
  badge but "No stalls recorded".
- Opt-in runtime stack probes: set
  `runtime_health.probe_interval_seconds` above 0 to record a
  `runtime_probe` event with the loop thread's stack every interval — a
  low-rate flight-recorder profiler for production tuning.
- `worker_state` rows now carry `health_state` and `loop_lag_ms`, so a
  merged fleet database shows which worker was degraded at which time.
- The recorder warns at startup (`recorder_db_dir_network_fs`) when
  `ui.recorder.db_dir` resolves to a network filesystem — SQLite there
  risks lock corruption and makes the recorder share fate with the
  network path.
- New config keys `runtime_health.episode_max_seconds` (default 300) and
  `runtime_health.probe_interval_seconds` (default 0 = off).
- Timed consume pause (contract v1.14, opt-in via
  `ui.consume_pause.enabled`): the Live page gains preset buttons
  (15s/1m/5m/15m by default, configurable) that pause message intake for
  a bounded period, with a countdown banner and a Resume button. The
  pause uses partition pause/resume — the consumer group is never left,
  so no rebalance — auto-resumes at its deadline, coordinates with
  backpressure (never overrides it), and never touches stall-paused
  partitions. New gauge `drakkar_consume_pause_active`. Enabled in the
  integration demo's main cluster.
- Kafka Read API (contract v1.13): `GET /api/v1/debug/kafka/*` fetches
  one message by (partition, offset) or streams a time window as NDJSON.
  Topics are addressed by configured alias only (`source`, `dlq`, or a
  Kafka sink instance name) — raw topic names never appear in the API.
  Reads use assign()-only consumers: no consumer group is joined, no
  offsets move. Gated by `ui.auth_token` and the new
  `ui.kafka_read_enabled` flag (default true); startup logs a warning
  when Kafka security is on but the UI has no auth token.
- New cache scope `CacheScope.MEMORY`: the entry lives in worker memory
  only and is never flushed to SQLite. TTL, `peek`, `get`, and `in` work
  as usual. A memory-scoped `set` records a delete tombstone, so it also
  purges any disk row an earlier wider-scoped write left for the same
  key. Memory-scoped entries are lost on LRU eviction and worker
  restart, and the `/debug/cache` entries browser does not list them.

### Changed

- The cache docs page now opens with a quick-reference table of the five
  handler-facing methods and the rules of thumb for choosing between
  `get`, `peek`, and `in`.

### Fixed

- `GET /api/v1/live/overview` now uses a bounded main-loop dispatch: when
  the loop is wedged it answers with empty task maps and real pool
  numbers instead of hanging. Before the fix, the UI header could show
  "Pool: N / 0 slots" during an incident because the overview request —
  the only source of the pool maximum — never returned.

## [1.13.0] - 2026-08-14

### Added

- The Databases page is fast now: statistics are served from a shared
  `<db_dir>/.dbstats.db` cache keyed by `(path, mtime, size)` instead of
  full-scanning every file per page load. Rotated (immutable) files are
  scanned once ever — at rotation time; a background warmer
  (`ui.recorder.dbstats_warm_interval_seconds`) fills anything missing
  and purges entries for externally deleted files; the file *list* is
  always a live directory scan, so hand-deleted files disappear from the
  page immediately. Live DBs refresh via an incremental delta scan (only
  events past the cached max id). Cold files beyond
  `ui.recorder.dbstats_inline_scan_limit` per request render as
  "scanning…" rows and fill in automatically (contract v1.12).
- The Databases page now marks the file each worker is writing right now
  (`live_for` — an "in use" highlight resolved from the `-live.db`
  symlinks) and lists handler cache databases as typed rows (kind
  `cache`, entry count, shown under their stable `<worker>-cache.db`
  name). Every row carries a `kind`: recorder / merged / cache / unknown.

- NFS throughput readout: the `net_io` WS frame now carries optional
  `nfs_read_mib_s` / `nfs_write_mib_s` rates (plus byte totals) sampled
  from `/proc/self/mountstats`, and the Live page shows them next to the
  Net readout. This closes a container blind spot: kernel-NFS traffic
  moves through the *host's* network interfaces, so the namespace-scoped
  RX/TX counters never see it — a worker could read a GiB/s from NFS
  while `Net: RX` sat near zero. The mountstats counters follow the
  mount namespace and do see bind-mounted NFS volumes. Fields appear
  only when an NFS mount is visible (contract v1.11).

- `handler.offload()`: run CPU-bound hook work on a small thread pool
  instead of the event loop. A heavy computation in `arrange()` or an
  aggregation hook no longer stalls the whole worker — polling, task
  completions, sink flushes, and the UI keep running while it computes.
  Configured by the new `offload.max_threads` setting (default 2). Adds
  the `drakkar_offload_running` / `drakkar_offload_queued` gauges, the
  `drakkar_offload_duration_seconds` histogram, one `offload`
  flight-recorder event per call (visible in message traces and the
  History filter), and an `offload` object on `GET /api/v1/live/overview`
  (contract v1.10). See the new `docs/offload.md` page. The integration
  worker's `arrange()` uses it for its whole window-planning pass and
  serves as the worked example.
- The cache sync operations (`set` / `peek` / `delete` / `in`) are now
  thread-safe, so offloaded functions can use them. The async `get()`
  stays loop-only; the docs show the warm-then-peek pattern.

### Changed

- The probe-details "write cap exceeded" error now names the tripped cap,
  its configured limit, and the config key to raise —
  `ui.probe_details.max_writes` and `ui.probe_details.max_total_bytes`
  produce distinct messages. Before, both caps shared one message, so an
  operator could raise the wrong knob (or misspell its environment
  variable) and see no change.

## [1.12.0] - 2026-08-12

### Added

- Resource samples for postmortems: the recorder writes a
  `resource_sample` event every `state_sync_interval_seconds` with RSS,
  thread count, open file descriptors, CPU percent for the worker and its
  reaped subprocesses, and host network byte totals. The rows ride the
  ordinary events table, so rotation, archiving, and the WS stream carry
  them — an archive alone can show which resource moved during an outage.
  Fields whose source the platform lacks are omitted.
- Last-breath flush: a fatal exit that skips the clean shutdown path
  (startup failure after the recorder came up, an unhandled exception, a
  stray `sys.exit`) now salvages the recorder's unflushed buffer through a
  synchronous `atexit` hook, so the final seconds before a crash are
  written instead of lost. Best-effort; SIGKILL/OOM still cannot be
  intercepted.
- Host network throughput in the live UI: the recorder now broadcasts a
  WS-only `net_io` frame every `state_sync_interval_seconds` with RX/TX
  rates in MiB/s, read from `/proc/net/dev` (all non-loopback interfaces).
  The rates are host-wide for the network namespace — the worker plus its
  subprocesses, and any neighbours sharing the namespace. The frame is
  never written to the events table, and platforms without `/proc/net/dev`
  send nothing.
- Documentation: the Local Databases page now answers "which local SQLite
  databases exist, what is in them, and how do I configure them" in one
  place. New sections cover the memory-only mode (`ui.recorder.db_dir:
  ''`), what each `store_*` flag controls, and a table of the
  content-retention knobs (`store_stdin`, `stdin_max_bytes`,
  `output_min_duration_ms`, `event_min_duration_ms`). The Observability
  event catalog gained the `partition_stalled`, `runtime_health`, and
  `runtime_stall` rows and now lists the `queue_wait_ms` / `spawn_ms` /
  stdin metadata fields; its recorder config example shows all keys.

## [1.11.0] - 2026-08-11

### Added

- `metrics.task_label_histograms` config: a list of task label keys whose
  numeric values feed a new `drakkar_task_label_value` Prometheus histogram
  (one time series per key). Use it to track distributions of things your
  tasks label themselves with, such as an input file size. Values that do
  not parse as finite numbers are skipped.
- Subprocess spawn timing: each task now measures how long starting its
  subprocess took (fork/exec plus the event-loop scheduling delay around
  it). The figure is on `ExecutorResult.spawn_seconds`, in a new
  `drakkar_executor_spawn_seconds` histogram, and rides as `spawn_ms` in
  the `task_completed` event metadata for the live UI. Spawn time growing
  toward the task duration means the worker process — not the task binary —
  is the bottleneck.
- Queue-wait timing: each task records how long it waited for a free
  executor slot before any work began — a new
  `drakkar_executor_queue_wait_seconds` histogram, plus `queue_wait_ms` in
  the `task_started` event metadata for the live UI. Long waits with a
  busy pool mean the pool (or the CPUs behind it) is the bottleneck.
- Stdin capture: `ui.recorder.store_stdin` (default off) stores each
  task's stdin content, capped at `ui.recorder.stdin_max_bytes`, in the
  `task_started` event metadata. Failed tasks always store their stdin
  (capped) on the `task_failed` event, regardless of the flag — a failure
  without its input is half a fingerprint. No events-table schema change:
  the content rides the existing metadata JSON.
- Documentation: `docs/debugging-bottlenecks.md`, a runbook for hunting
  down a worker that periodically looks stuck — which signals to read in
  which order, and what each combination means.
- Host-capacity check at startup: the worker reads how many CPUs it can
  actually use (affinity mask capped by any cgroup CPU quota) and logs an
  `executor_pool_exceeds_cpus` warning when `executor.max_executors` is
  larger. New `drakkar_host_effective_cpus` and `drakkar_executor_pool_max`
  gauges make the same comparison alertable.

### Changed

- `drakkar_executor_duration_seconds` gains sub-second buckets down to
  10 ms. The old 100 ms floor put most real tasks in one bucket, which made
  percentile queries useless.
- Locked dependency versions moved up: prometheus-client 0.26.0 (runtime)
  and ruff 0.16.2 (development only). The declared version floors in
  `pyproject.toml` are unchanged.

## [1.10.0] - 2026-08-11

### Added

- `ui.timeline` config: `history_factor` and `max_age_minutes` control how
  much task history the timeline keeps, `color_rules` map task labels and
  fields to bar colors (first match wins), and `labels` name which task
  label fills the tag, caption, highlight, filter, and marker roles.
  `GET /api/recent-tasks` now accepts a `limit` query parameter (default:
  `history_factor` times the executor pool size, itself capped at 100000
  since neither factor has its own ceiling), clamps `minutes` down to
  `max_age_minutes`, and reports a `stdout_size` per task and a formal
  `truncated` flag. `GET /api/v1/identity` now reports the full `timeline`
  config.
- Declarative UI enrichment for probe-details fields and table columns:
  `probe_field()` and `Column` gain `link_template` (clickable values, with
  `{value}` / `{row.<field>}` / `{<base>}` template tokens), `badge_colors`
  (a new `view='badge'` that renders a value as a colored pill), `format`
  (`duration_ms` / `bytes` / `timestamp` / `number` display formatting), and
  `hint` (a hover tooltip). Documented in docs/ui-enrichment.md.
- `columns` on a `table` / `tables` / `tree` field: pick and order a subset
  of the row model's columns, and attach per-column enrichment via
  `Column(...)` instead of the row model's default full column set.
- `detail` on a `table` / `tables` / `tree` field: a row-click side panel
  (`Detail` / `Element` / `Link`) showing a richer view of one row —
  string/keyvalue/table blocks plus external links.
- `ui.link_bases` config: named URL bases (e.g. `{jira: 'https://jira.internal.example.com'}`)
  that probe-details link templates resolve against. `GET /api/v1/identity` now
  reports `link_bases` (empty object when unset).
- Startup warning when a probe-details template references a link base that
  `ui.link_bases` does not configure. Not a startup error — the affected
  links just render as plain text — but now visible in logs instead of
  discovered by clicking a dead link.
- Declared UI pages: a handler lists custom dashboard pages on a new
  `ui_pages` attribute, each a set of widgets reading from a built-in data
  source (events, annotations, tasks, metrics) with no new data endpoint
  and no client-side code. Validated at startup like probe-details, served
  on `GET /api/v1/pages`, and rendered by the UI at `/p/<slug>` with one
  nav entry per page. Documented in docs/ui-pages.md.
- Custom cell renderers: `ui.custom_renderers_path` points to a
  deployment-provided JavaScript module, served at `GET
  /api/v1/ui/renderers.js` and loaded once by the UI at startup. The
  module maps names to functions that build a cell's content directly, for
  presentation the built-in links/badges/formats can't express. New
  `view='custom'` plus `renderer='name'` on `probe_field()` and `Element`,
  and a `renderer='name'` option on `Column` (also usable on page table
  columns), name which function renders that field, column, or
  detail-panel element. A broken or missing renderer never blanks a cell
  or crashes the page — it falls back to the field's normal text. `GET
  /api/v1/identity` now reports `custom_renderers` (true when the module is
  configured). Documented in docs/ui-enrichment.md.
- The Python integration test harness (`integration/worker/`) now
  exercises the full UI customization surface end to end: link templates,
  badges, formats, hints, a `columns` subset, a `detail` panel using every
  element kind, a `matchBar` and a `patternChip` custom renderer
  (`custom-renderers.js`), and a declared `scan-activity` page combining a
  `TasksSource` table, a `MetricsSource` stat tile, an `EventsSource`
  table, and an `AnnotationsSource` table. `ui.link_bases` and
  `ui.custom_renderers_path` are configured in `drakkar.yaml` accordingly.
  Every scan task now also carries six labels (`file_name`, `module`,
  `file_size`, `file_size_bytes`, `lines`, `request`) feeding a worked
  `ui.timeline` block: color rules on empty output, big files, and
  vendored paths, plus all five tag/caption/highlight/filter/marker roles
  bound to those labels.
- Documentation: the Documentation table and Key Features list on the docs
  home page now list Annotations, Probe User Details, UI Enrichment,
  Declared UI Pages, Runtime Health, and Sink Write Operations, all of
  which already had a nav entry but no table row. The FAQ's Message Probe
  entry now mentions the User-defined tab, plus a new "Can I customize the
  debug UI?" entry. `docs/ui-enrichment.md` gains a `bytes`/`timestamp`/`number`
  format example and a custom-renderer detail-element example;
  `docs/ui-pages.md` shows the `ui.link_bases` config its opening example
  relies on; `docs/probe-user-details.md`'s "See also" links forward to
  both.
- Documentation: `docs/ui-customization-cookbook.md`, a five-step worked
  example building one handler from a plain probe-details tab through
  links/badges/formats, a detail popup, a declared page, and a custom
  renderer. Linked from `docs/ui-enrichment.md` and `docs/ui-pages.md`.
- Documentation: `docs/ui-timeline.md` covers the new `ui.timeline` config
  end to end — the history-depth model, the color-rule condition grammar
  and palette, the five label roles, per-browser role overrides, and a
  walkthrough of the integration harness's worked example. Linked from the
  docs home page's Documentation table and Key Features list, with a new
  FAQ entry ("Can I change task colors or keep more history on the
  timeline?"); `docs/config-reference.md`'s `ui:` block now includes the
  `timeline` fields.
- Automatic recorder archiving: rotated-out database files are merged per
  time window into one compressed archive, `<cluster>-<from>__<to>.db.gz`
  in `db_dir`, and the merged raw files are then deleted. Windows are UTC
  and `archive_window_hours` wide (default 24, so one archive per cluster
  per day), and a window is only archived once it ended a full window ago
  and none of its files were written in the last rotation interval.
  Workers that share a `db_dir` elect one archiver per cluster with a lock
  file, and each worker archives only its own cluster. A raw file is
  deleted only after the archive that contains it is on disk; a file the
  merge cannot read keeps its data and is renamed to `<name>.unreadable`.
  The merge, the compression and the file deletion run in a thread, so the
  pipeline never waits for them. Set `ui.recorder.archive_retention_days`
  to delete old archives too — it must cover at least two archive windows,
  or the worker refuses to start. `archive_enabled: false` turns the whole
  pass off, and the worker then logs at startup that it deletes no
  recorder files. `GET /api/v1/debug/archives` lists archive files
  (name/cluster/window bounds/size, parsed from the file name — no file is
  opened) and `GET /api/v1/debug/archives/{name}` downloads one, mirroring
  the existing database listing and download routes.

### Changed

- **Breaking (config):** `ui.recorder.rotation_interval_minutes` is renamed
  to `rotation_interval_hours`. The unit also changes: `1` now means 1 hour,
  not 1 minute. Update any config that sets this field.
- Integration harness: both workers now declare the same `CLUSTER_ID`, so
  cluster features of the debug UI (worker switcher groups, the timeline
  cluster view) are testable in the compose setup.
- Locked dependency versions moved up: redis 8.1.0 and structlog 26.1.0
  (runtime), ruff 0.16.1 and mkdocs-material 9.7.7 (development only). The
  declared version floors in `pyproject.toml` are unchanged.

### Removed

- **Breaking (config):** `ui.recorder.retention_hours` and
  `ui.recorder.retention_max_events` are removed. Age-based and count-based
  pruning of rotated database files is gone — archiving replaces deletion,
  and a raw file is now removed only after it is merged into an archive.
  The new `archive_enabled`, `archive_window_hours` and
  `archive_retention_days` fields control that behavior.

### Fixed

- UI enrichment now rejects three previously-silent boot-time mistakes:
  a duplicate column name in `columns=[...]`, an empty `badge_colors={}`
  on a `Column`, and an empty `elements=[]` on a `Detail` all raise
  `ProbeDetailsConfigError` instead of passing through to a degraded UI.
- Corrected docs/ui-enrichment.md: percent-encoding applies only to the
  `{value}`/`{row.*}` substitutions in a link template, not the base
  itself (inserted verbatim); an unmapped badge value with no `'*'`
  fallback renders as a neutral pill, not plain text.
- The recorder now survives an unexpected error in its background loops:
  flush, database rotation, and worker-state sync. Before, one error ended
  the loop for the life of the process: the worker stopped writing events,
  stopped rotating its database, or stopped recording its state, and wrote
  no log line about it. Each loop now logs the error and continues on the
  next tick. A loop that ends anyway logs
  `recorder_background_task_died`.
- `GET /api/recent-tasks` now reports a degraded read instead of freezing
  the page. When the recorder data cannot be read, the endpoint returns
  the normal object with an extra `unavailable: true` flag, not a bare
  array that made clients fail on `payload.tasks`. The UI server also logs
  why the read failed — no reader connection, or the main loop did not
  answer in time.

## [1.9.0] - 2026-08-08

### Added

- Runtime health monitor: continuous event-loop lag tracking with stall
  introspection. A heartbeat task measures lag every `tick_seconds`; a
  sampler thread captures stack traces of the code blocking the loop when
  the heartbeat goes silent past `stall_seconds`. State transitions and
  10-second samples persist as `runtime_health` flight-recorder events;
  each stall persists as a `runtime_stall` event with the captured
  stacks. New endpoints `GET /api/v1/runtime/health` (snapshot + lag
  history; answers even during a stall) and
  `GET /api/v1/debug/runtime/units` (task census grouped by suspension
  point). New metrics `drakkar_loop_lag_seconds`,
  `drakkar_runtime_health_state`, `drakkar_runtime_stalls_total`. New
  `runtime_health:` config section, documented in docs/runtime-health.md.
  Near-zero overhead when healthy: one clock read, one comparison, and
  one ring-buffer write per tick.

### Changed

- **Breaking (wire format):** `tables` probe-details fields now travel as an
  ordered array of `[group, rows]` pairs instead of a JSON object keyed by
  group. A JSON object cannot pin group order: JavaScript clients enumerate
  integer-like keys numerically first, and the Go backend sorted map keys.
  The pair array shows sub-tables in first-append order on every backend.
  The handler-side API (`probe.append(field, row, group=...)`) is unchanged.

### Fixed

- `probe.append` on a `tables` field now rejects a non-string `group` with a
  `ProbeError`. Before, an int group and its string form (`123` / `'123'`)
  collided as JSON keys at serialization time and one sub-table's rows
  silently replaced the other's.

## [1.8.0] - 2026-08-07

### Added

- The `task_completed` WebSocket frame now carries `stdout_lines` next to
  `stdout_size`. The field travels on the socket only — the pinned events-table
  row shape is unchanged. The Live page shows a Stdout column (lines and
  bytes, green when not empty) next to Stdin.
- New `tree` view for probe user details. A flat `list[RowModel]` field with
  `group_by=('file', 'section')` renders as a collapsible tree in the Message
  Probe's User-defined tab: one level per named row field (up to 4), a
  sortable table of the remaining columns at each leaf. Rows are added with
  plain `probe.append(field, row)` — the grouping keys travel inside the row,
  so group order is append order on every backend.

### Fixed

- The periodic scheduler tests now wait for their condition instead of a
  fixed wall-clock window. A slow CI runner could fail the suite when the
  first timer tick did not arrive inside the window.

## [1.7.0] - 2026-08-07

### Added

- New `tables` view for probe user details. A field typed
  `dict[str, list[RowModel]]` renders one sub-table per key in the Message
  Probe's User-defined tab. Use `probe.append(field, row, group='...')` to
  add rows; each group becomes its own sortable table, in first-append
  order. This supports a run-time number of tables — for example, one table
  per input file.
- The probe-details write caps are now settings: `ui.probe_details.max_writes`
  (default 10,000) and `ui.probe_details.max_total_bytes` (default 5 MB).

## [1.6.0] - 2026-08-07

### Added

- **Configs tab groundwork.** `drakkar/configmeta.py` generates a canonical,
  machine-readable description of every config field (path, env var,
  description, type, default, secret flag, docs anchor) from the pydantic
  config tree, committed as `drakkar/uiserver/config-metadata.json` for
  drakkar-go to vendor. Credential-bearing fields (`ui.auth_token`, Kafka
  SASL/TLS-key passwords, Postgres DSN, Mongo URI, Redis URL, HTTP sink
  headers, webapp client tokens) are now marked `drakkar_secret` in their
  field schema. `GET /api/v1/config-reference` joins that catalogue with
  the worker's live config values: dynamic per-instance fields (sink
  instances, including the nested Mongo per-instance statements) expand
  into one entry per configured instance plus the unexpanded template entry,
  so an unconfigured sink type still shows its possible keys. Every
  secret-flagged field with a non-empty live value is masked to `••••••`
  before it leaves the process; `webapp.clients` tokens are masked
  per-element since that field has no per-client path of its own.
- The message probe reports each task's command-line arguments (`args`), and
  its `binary_path` only when the handler overrode the configured binary.
- **Handlers can register a probe details model.** Set `probe_details_model`
  on your handler and describe each field with `probe_field(section=...,
  view=...)`; `probe.set` / `probe.append` / `probe.update` fill it in from
  any hook, and are no-ops outside a probe. The report gets a `user_details`
  object, rendered as a new User-defined tab in the Message Probe. The
  `integration/worker` example handler now shows this in practice: cache
  lookup tiers, per-task match analysis, pattern ranking, and sink-routing
  decisions.

## [1.5.0] - 2026-08-04

### Changed

- **Breaking.** `/ws` sends one message per batch, not one per event:
  `{"dropped": N, "events": [...]}`. Clients that read a single event per
  message must be updated.
- `/ws` accepts `?events=a,b` and streams only those event types.
- `/ws` never sends `stdout` or `stderr`. Read them from `/api/v1/task/{id}`.
- `/api/v1/recent-tasks` returns `truncated`, and caps `minutes` at 60. The
  scan is limited to `ui.max_rows * 3` events, newest first.
- The built-in UI stops polling while the browser tab is hidden.

### Fixed

- A busy worker could lose its live connection with `1011 keepalive ping
  timeout`. Captured output no longer travels on the socket, so the keepalive
  ping is not queued behind it.
- Dropped live events were silent. The server counts them and tells the client,
  which then resyncs instead of drifting. New metric:
  `drakkar_recorder_ws_dropped_events_total`.
- Each event was encoded once per connected client. It is now encoded once and
  shared.
- Deferred start events used one timer per task. One sweep now serves them all.
- Scanning a database file leaked a descriptor when the file could not be read.
  The databases endpoint is polled, so the leak grew over time.

## [1.4.2] - 2026-08-02

### Added

- **Handlers can expose their own diagnostics in the UI.** `self.annotate(target,
  kind, data)` attaches a structured payload to a source message, an executor
  task, or a whole `arrange()` window from inside any hook, and it shows up on
  that entity's trace in the debug UI. It answers the question the framework's
  own events cannot — not *what* happened, but *why the handler decided it*:
  the candidates a hook considered, the flag that shaped a task's arguments,
  the alternative it rejected.

  The scope comes from the target, so no coordinates are ever passed: a
  `SourceMessage` anchors to that message, an `ExecutorTask` to that task, and
  `None` to the window. The framework resolves partition, window, and offsets
  from an ambient hook context it binds around every hook call.

  Annotations are ordinary rows in the flight recorder's `events` table under a
  new `annotation` event type — no schema column was added, so the pinned
  cross-backend event-row shape is unchanged. Recorder rotation and retention
  expire them like every other event, which is what makes them suitable for
  data that is worth keeping for a day and not worth keeping forever.

  Emission is best-effort and can never affect processing: `annotate()` does
  not raise, does not block, and only appends to the recorder's existing
  buffer. A payload that exceeds a budget is **dropped whole rather than
  truncated** — a half-written structured document still parses and still looks
  complete, so it misleads whoever reads it more effectively than a missing
  record does. Two budgets apply per hook invocation:
  `ui.recorder.annotation_max_bytes` (16 KiB) bounds one payload, and
  `ui.recorder.annotation_max_bytes_per_call` (256 KiB) bounds the total a
  single hook call can add, so one handler annotating a wide window cannot
  exhaust `retention_max_events` and evict every other event. Every drop
  increments `drakkar_recorder_annotations_dropped_total{reason}` and is logged
  with the payload attached; the log falls silent after five drops in one
  invocation while the counter keeps going, so alerting belongs on the metric.
  Set `ui.recorder.annotations_enabled: false` to turn the feature off and
  leave `self.annotate(...)` a no-op.

  See `docs/annotations.md`.

- The `arranged` recorder event's metadata now carries `window_id`, so an
  `arrange()` window can be correlated with the window-scoped annotations
  emitted from the same call.

## [1.4.1] - 2026-08-02

### Changed

- **Maintenance release: dependency and CI updates, no functional change.**
  The locked versions the test suite and CI resolve move to `redis` 8.0.1,
  `pymongo` 4.17.0, `fastapi` 0.141.1, `pytest-asyncio` 1.4.0, and `ty`
  0.0.65. The declared floors in `[project.dependencies]` are unchanged, so
  what an installed py-drakkar resolves is unaffected.

  Two of those needed a change to absorb. FastAPI 0.141 includes routers
  behind a lazy wrapper that resolves only when a request arrives, which the
  OpenAPI route-parity test had to learn — the served surface is identical,
  but the test walked `app.routes` and could no longer see routes reached
  through an include. ty 0.0.65 additionally flags a narrowing gap in the
  Redis sink's sorted-mapping helper, where an `isinstance(value, dict)`
  check leaves the keys typed `object`; the invariant is now stated with an
  explicit cast. Neither alters runtime behaviour.

- The GitHub Actions used by the CI, docs and release workflows moved to
  `checkout@v7`, `deploy-pages@v5`, `upload-pages-artifact@v5` and
  `upload-artifact@v7`.

## [1.4.0] - 2026-08-02

### Added

- **The Mongo sink writes more than inserts.** `MongoPayload.op` selects
  `insert` (the default, so existing handlers are unaffected), `update_one`,
  `update_many`, `upsert`, `delete_one`, `delete_many`, or `statement`. The
  update ops take a `filter` serialized to an equality predicate and assign
  `data` through `$set`; `upsert` is insert-or-set on the same filter. One
  and many stay explicit rather than hiding behind a flag, because the blast
  radius differs by orders of magnitude.

  `filter` is required and may never be empty, guarded twice: the payload
  validator rejects a missing one at construction, and the build step rejects
  one that *dumps* empty. An empty Mongo filter matches every document, so
  `delete_many({})` would empty a collection outright.

- **Operator-authored MQL, invoked by name.** Statements declared under
  `sinks.mongo.<instance>.statements` are compiled at startup and run by a
  payload with `op='statement'` and bound `params`. This is the escape hatch
  for anything the declarative fields cannot express — `$inc`, `$push`,
  computed pipeline updates. Unlike the Postgres and Redis equivalents a
  statement is a structured model rather than a string, because MQL is data:
  it carries its own collection, op, filter, and update.

  Values bind through `":name"` placeholders — whole values only, never a
  fragment of a longer string, never a key, and with their type preserved so
  a numeric field still matches. `"::name"` escapes a literal leading colon.
  `$where` and `$function` are rejected at config load at any depth,
  including inside aggregation-pipeline stages, because both execute
  server-side JavaScript.

- The message probe now reports which operation a Mongo payload plans
  (`extras.op`, plus `extras.filter` for the ops that carry one); a statement
  reports its name as the record's `destination`.

- **The Redis sink issues more than SET.** `RedisPayload.op` selects one
  write command per data type — `set` (the default, so existing handlers
  are unaffected), `delete`, `expire`, `incrby`, `hset`, `hdel`, `push`,
  `trim`, `sadd`, `srem`, `zadd` — with the fields each one needs. A field
  the chosen op does not use is a validation error rather than a silently
  ignored value, and a required collection may not be empty.

- **Operator-authored Lua, invoked by name.** Scripts declared under
  `sinks.redis.<instance>.scripts` are registered at startup and run by a
  payload with `op='script'`, its `keys` and `args` passed as `KEYS` and
  `ARGV`. This is the escape hatch for multi-step or conditional logic, and
  the only way to get server-side atomicity — a pipeline is not a
  transaction. Values are never interpolated into the body, so message
  content cannot alter what runs, and DLQ entries and logs carry the script
  name rather than Lua that could leak row data. Every entry of `keys` is
  key-prefixed, so a script cannot reach outside its sink's namespace.

- `RedisSink.client` exposes the `redis.asyncio` client after connect,
  mirroring `PostgresSink.pool`. Reads stay out of the sink itself, so a
  read-modify-write cycle goes through this.

- The message probe now reports which command a Redis payload plans
  (`extras.op`); a script reports its name as the record's `destination`.

### Changed

- **Mongo deliveries are one ordered bulk write per collection run, and
  nothing is re-sent.** `bulk_write(ordered=True)` replaces `insert_many`:
  execution order equals payload order, execution stops at the first failure,
  and `writeErrors[*].index` names the offending payload exactly. A run can
  now carry heterogeneous operations, which `insert_many` could not express.

- **Mongo payloads batch only with adjacent same-collection neighbours.**
  Payloads were previously bucketed globally, which could execute a payload
  before its predecessor — harmless for inserts, a silently lost write once
  updates and deletes exist.

- `MongoSink` decides retry-safety per batch: updates, upserts and deletes
  converge, so those batches get the transient fast-retry, while any `insert`
  or `statement` payload vetoes it.

- PyMongo's `ConnectionFailure` and `NetworkTimeout` are remapped to the
  builtin `ConnectionError`/`TimeoutError` the sink manager matches, with the
  original chained. They inherit only from `PyMongoError`, so a dropped Mongo
  connection had never been eligible for the fast-retry — the same latent
  defect the Redis sink had. Nothing depended on it while the sink was
  unconditionally non-idempotent; per-batch retry makes it live.

- **Redis pipeline failures are attributed positionally and nothing is
  re-sent.** The pipeline now runs with `raise_on_error=False`, so a
  per-command error names its own payload while the commands that
  succeeded are left alone. The previous behaviour re-sent the batch, which
  is what made a non-idempotent command unsafe to batch at all.

- `RedisSink` decides retry-safety per batch: a batch containing `incrby`,
  `push`, or `script` is not fast-retried, because those accumulate or are
  opaque. Everything else converges and stays retry-safe.

- Redis mapping arguments are emitted in sorted key order (`hset` fields,
  `zadd` members) so both backends issue identical commands;
  caller-supplied lists (`hdel` fields, `sadd`/`srem` members) keep their
  order. New shared corpus: `tests/fixtures/redis_commands.json`.

### Removed

- **The Mongo `_id`-stripping fallback**, and the duplicate writes it
  knowingly accepted. It existed only because the per-document replay re-sent
  documents the failed batch had already written, and PyMongo writes a
  generated `_id` back into every document it is handed — so a resent
  document raised a duplicate-key error on the FIRST document rather than the
  guilty one. Positional attribution removes the replay, so the workaround
  and its cost are both gone. This supersedes the fix shipped in 1.3.0 rather
  than reverting it.

### Fixed

- **Dead-lettered payloads lost their body.** Every sink payload declares
  `data` as `BaseModel`, and pydantic serializes against the declared type
  rather than the instance — so `model_dump_json()` emitted `"data": {}`.
  `DLQSink` serializes payloads exactly that way, which meant every
  dead-lettered record reached the DLQ topic without the data it exists to
  preserve, and `scripts/replay_dlq.py` would have replayed blank rows. All
  six payload types were affected, plus `PostgresPayload`'s `where` and
  `params`. Nothing warned: a user's model genuinely is a `BaseModel`, so
  pydantic considered it correctly serialized.

  The bodies are now annotated `SerializeAsAny`, which restores duck-typed
  serialization, and each payload type has a round-trip test plus one through
  the real `DLQMessage.serialize()` path. The Go backend was never affected —
  it marshals the concrete value — so this also closes an undocumented
  divergence on a surface the parity contract calls byte-stable.

### Added

- **The Postgres sink writes more than inserts.** `PostgresPayload.op`
  selects `insert` (the default, so existing handlers are unaffected),
  `update`, `upsert`, or `statement`. An `update` takes a `where` model
  serialized to an ANDed equality predicate, where a `None` value renders
  `IS NULL` rather than `= NULL`. An `upsert` takes `conflict` columns and
  an optional `update_columns` subset, and renders `DO NOTHING` when every
  inserted column belongs to the conflict target.

- **Operator-authored SQL, invoked by name.** Statements declared under
  `sinks.postgres.<instance>.statements` are compiled once at startup from
  `:name` placeholders to positional parameters and invoked by a payload
  with `op='statement'` and bound `params`. This is the escape hatch for
  SQL the declarative fields cannot express — value-dependent expressions
  and guarded predicates. Parameters are always bound, so message content
  can never reach the statement text, and DLQ entries and logs carry the
  statement name rather than SQL that could leak row data. New docs page:
  `docs/sink-write-operations.md`.

- The message probe now reports which operation a Postgres payload plans
  (`extras.op`, plus `extras.where` and `extras.conflict` for the
  operations that carry them); a named statement reports its name as the
  record's `destination`.

### Changed

- **Postgres payloads now batch only with adjacent same-shaped
  neighbours**, so the order statements reach the database always matches
  the order the handler returned them. Payloads were previously bucketed
  globally, which could execute a payload before its predecessor — harmless
  for inserts, a silently lost write once updates exist.

- `PostgresSink` decides retry-safety per batch: a batch of only `update`
  and `upsert` payloads gets the transient fast-retry, while any `insert`
  or `statement` payload vetoes it. Operator SQL is opaque to the
  framework, so it is never assumed idempotent.

- A `data` model that serializes to an empty mapping is now rejected when
  the statement is built, instead of reaching the database as a syntax
  error.

- **Postgres columns are now emitted in sorted order** rather than in the
  order the payload model declares its fields, and bound values follow the
  same sort. This closes a long-standing difference with the Go backend,
  which decodes payload data into a map with no field order to preserve and
  has always sorted. The emitted SQL is semantically unchanged — columns and
  values stay aligned — but the statement text differs, which matters if you
  assert on it or read it in query logs. `conflict` and an explicit
  `update_columns` keep the order you wrote them in.

## [1.3.1] - 2026-08-02

### Fixed

- **The Redis sink never retried a dropped connection, despite declaring
  itself safe to.** `RedisSink` sets `idempotent = True` so the framework
  retries it on transient errors, but the check matched Python's builtin
  `ConnectionError` and `TimeoutError` while `redis-py` raises its own
  classes, which inherit from `RedisError` instead. No Redis connection
  failure ever qualified. The sink now translates those two errors to
  their builtin equivalents, so a connection reset or timeout gets the
  bounded fast-retry before reaching `on_delivery_error`, and a Redis
  worker rides out a blip that previously surfaced as a delivery failure.
  The Go backend classifies errors structurally and has always retried,
  so this also removes a behavioural difference between the two backends.

  Command errors such as `WRONGTYPE` are deliberately left untranslated —
  retrying one would fail identically every time.

- **A failed Redis pipeline was silently retried key by key.** Any
  exception from the batched write was discarded and the whole batch
  re-sent as individual `SET`s. That masked real errors — including a
  defect that meant the batched path was never exercised by the test
  suite at all — and would double-apply any future command that
  accumulates rather than replaces. Pipeline failures now propagate, and
  transient ones are handled by the retry above.

### Changed

- The Redis sink's `idempotent` comment claimed that setting `EX` as part
  of `SET` prevented a retry from refreshing an already-written key. The
  opposite is true: a retried `SET … EX 3600` restarts the expiry window.
  The comment now records the real behaviour and why relative TTLs are
  still preferred over absolute deadlines.

## [1.3.0] - 2026-08-01

### Added

- **Kafka transport security.** `kafka.security` configures SASL (PLAIN,
  SCRAM-SHA-256/512, GSSAPI, OAUTHBEARER) and TLS including mutual TLS,
  so the framework can now reach managed and secured clusters —
  Confluent Cloud, AWS MSK, Aiven, Redpanda Cloud, and self-managed
  clusters behind SASL or TLS. It applies to every Kafka client: the
  consumer, Kafka sinks, the DLQ producer, and the DLQ replay reader.

  The default is `PLAINTEXT` and emits no client properties at all, so a
  worker that configures nothing connects exactly as before. Incoherent
  combinations (a SASL protocol with no mechanism, SCRAM without
  credentials, a mechanism on a non-SASL protocol, a TLS key without its
  certificate) now fail at startup instead of surfacing as an opaque
  librdkafka connection error at first poll.

  Passwords are `SecretStr` and never appear in `repr()` or
  `model_dump()`. Prefer the environment overrides — for example
  `DK_KAFKA__SECURITY__SASL_PASSWORD` — over YAML literals; `DK_*`
  variables are already withheld from executor subprocesses.

  A Kafka sink or DLQ whose `brokers` field is empty inherits the
  consumer's brokers *and* its security together. Setting `brokers`
  makes that client self-contained; if it then carries no security while
  the consumer is secured, startup logs a `kafka_security_mismatch`
  warning naming it.

  See [Kafka security](docs/configuration.md#kafka-security-kafkasecurity).

- **`kafka.client_config`** — a raw librdkafka escape hatch, merged after
  `security` so it wins, for properties the typed block does not model.
  Four keys are rejected at startup because each backs a delivery
  invariant: `enable.auto.commit`, `partition.assignment.strategy`,
  `group.id`, `bootstrap.servers`. The same field exists on Kafka sinks
  and the DLQ.

- A `kafka_security` startup log line reports the negotiated protocol and
  mechanism (never credentials). The one-line config summary is
  deliberately unchanged, to preserve byte-parity with the Go backend.

- CI now scans dependencies for known vulnerabilities on every run
  (`pip-audit` against the installed environment), backed by a weekly
  Dependabot job that tracks both Python package and GitHub Actions
  updates.
- A scheduled nightly workflow runs the full Docker-based integration
  harness against real Kafka, Postgres, Mongo, and Redis.

- **HTTP sink body encodings.** `sinks.http.<name>.encoding` selects the
  request body format: `json` (the default, unchanged), `form`
  (`application/x-www-form-urlencoded`), or `multipart`
  (`multipart/form-data`, fields only). For the form encodings the payload
  model is flattened to fields sorted by name, with non-string values
  rendered as compact JSON. Both backends emit byte-identical bodies, with
  two documented exceptions: floats render in each language's native form
  (`42.0` in Python, `42` in Go), and a `json`-encoded payload containing
  U+2028 or U+2029 differs because Go's JSON encoder escapes those two
  characters unconditionally (recorded as divergences #25 and #26 in the
  Go backend).

### Changed

- **An HTTP sink that sets a `Content-Type` header now fails at startup.**
  The `encoding` setting owns the Content-Type, so a `Content-Type` header
  is now rejected even when it agrees with the body it would have
  produced. For `encoding: json` — the default, and the only encoding
  that existed before this change — a header of `Content-Type:
  application/json` was previously correct and worked; so was
  `application/json; charset=utf-8`, which is now unrepresentable, since
  the `charset` parameter can no longer be expressed at all. Per RFC
  8259, UTF-8 is JSON's default charset, so receivers should be
  unaffected. Remove the header, or set `encoding` to the format you
  intended.

- **The MongoDB sink now uses PyMongo's async client instead of the
  deprecated `motor` driver.** No configuration change is required, and
  `motor` is no longer a dependency.
- The test suite now installs `httpx2` alongside `httpx` so Starlette's
  `TestClient` stops warning about the older client. This is a test-only
  change — production code (`drakkar/sinks/http.py`,
  `drakkar/uihost/fetch.py`) still uses `httpx`.
- Fixed-duration sleeps in the test suite that only waited for a
  condition were replaced with condition polling, and a flaky
  echo-duration assertion now bounds against measured wall-clock time
  instead of a near-vacuous positivity check. This does not meaningfully
  change suite runtime; it removes a source of intermittent failures.
- The minimum test coverage floor rose from 75% to 95%.

### Fixed

- The Kubernetes reference manifests in `deploy/k8s/` configured a retired
  `debug:` config section and a `DK_DEBUG__AUTH_TOKEN` environment
  variable, either of which prevents a worker from starting. They now use
  `ui:` and `DK_UI__AUTH_TOKEN`, and a test loads every shipped manifest
  through the real config loader.
- Reaping a subprocess after `SIGKILL` is now bounded at 5 seconds, so a
  process wedged in uninterruptible I/O can no longer hang worker
  shutdown.
- The README's trust-model section now describes all three
  `kafka.on_parse_error` policies (`skip`, `dlq`, `raise`) instead of
  only the default, so the documented behavior for an unparseable
  message matches what actually happens.
- The MongoDB sink's per-document fallback (used when a batch insert
  fails) now strips the `_id` PyMongo writes back into a document's
  dictionary before resending it. Previously that leftover `_id` made the
  retry collide with the document Mongo had already inserted, so the
  fallback reported the wrong document as the failure and gave up before
  reaching the one that actually failed. On a partly-failed batch the
  error now identifies the document that really caused it, and every
  document ahead of it is delivered — at the cost of documents the failed
  batch had already written being written again under a new `_id`.
  Documents after the failing one are still not attempted in that call,
  unchanged from the pre-batching behavior.

### Security

- **`executor.env_inherit_deny` additionally withholds `*PASSWD*` and
  `*SALT*` from subprocess environments.** If a handler binary relies on
  a parent environment variable matching either pattern, pass it
  explicitly via `executor.env` or `ExecutorTask.env`.
- The flight recorder redacts a broader set of secret-looking variable
  names before writing them to its debug database — `*AUTH*`,
  `*PRIVATE*`, `*CERT*`, `*SALT*`, `*PASSWD*`, and `*KEY*` anywhere in the
  name, rather than only as a `_KEY` suffix.
- The reference Kubernetes deployment now runs unprivileged (non-root
  UID/GID, all Linux capabilities dropped, a `RuntimeDefault` seccomp
  profile) with a read-only root filesystem.
- Upgraded the dependencies flagged by the new CVE scan.

## [1.0.0] - 2026-07-03

First stable release. Earlier 0.x releases were pre-stable development
snapshots and are not individually documented here.
