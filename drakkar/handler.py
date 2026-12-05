"""User hook protocol and base handler for Drakkar framework.

Users extend BaseDrakkarHandler and override hooks to define their
pipeline logic: arrange() creates executor tasks, on_task_complete()
processes each result into sink payloads, and on_delivery_error()
handles sink failures.
"""

from __future__ import annotations

import inspect
from collections.abc import AsyncIterator, Callable, Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Generic, Protocol, TypeVar, get_args

import structlog
from pydantic import BaseModel, ValidationError

# Imported at runtime (not under ``TYPE_CHECKING``) so the ``cache: CacheLike``
# annotations on the classes below are resolvable by tools that evaluate
# annotations eagerly. ``protocol`` is side-effect-free and dependency-light;
# importing it here does not pull in ``drakkar.cache.engine`` or any other
# heavy module, so there is no circular-import risk.
from drakkar.annotations import AnnotatorLike
from drakkar.cache.protocol import CacheLike
from drakkar.hook_scope import inside_message_probe, inside_pipeline_hook
from drakkar.offload import OffloaderLike
from drakkar.timeline_events import NoOpTimelineEventEmitter, TimelineEventEmitter, TimelineMatch

if TYPE_CHECKING:
    from datetime import datetime

    from drakkar.agent.notes import AgentNotes
    from drakkar.config import DrakkarConfig
    from drakkar.detach import AttachResult, DetachResult, DetachState
    from drakkar.uipages import Page

from drakkar.metrics import message_parse_failures
from drakkar.models import (
    CollectResult,
    ConfigurationError,
    DeliveryAction,
    DeliveryError,
    ErrorAction,
    ExecutorError,
    ExecutorResult,
    ExecutorTask,
    InputT,
    MessageGroup,
    OutputT,
    PendingContext,
    SourceMessage,
    TaskGroup,
)
from drakkar.split.models import JobAction, SplitJob
from drakkar.split.records import PARTS_PARTITION_BASE
from drakkar.utils import make_request_id

logger = structlog.get_logger()

# The largest exit code a process can report.
MAX_EXIT_CODE = 255

# PEP 696 default TypeVars (Python 3.13+). These let the handler stay 2-param
# for non-webapp users (``BaseDrakkarHandler[InputT, OutputT]``) while extending
# to 4 params for webapp users (``BaseDrakkarHandler[InputT, OutputT, HttpReqT,
# HttpRespT]``). When a subclass omits the HTTP slots, ``get_args`` materialises
# them to ``None`` (verified empirically with CPython 3.13's PEP 696 impl), so
# ``_extract_type_args`` can simply read off the four positions and return
# ``None`` for unspecified slots.
#
# No ``bound=`` constraint: webapp users opt in by declaring concrete Pydantic
# models in those slots; the framework only requires non-None at startup when
# ``sources.http.enabled=True``. Users who never enable the webapp keep the
# defaults and never see the HTTP hooks.
HttpRequestT = TypeVar('HttpRequestT', default=None)
HttpResponseT = TypeVar('HttpResponseT', default=None)


class DrakkarHandler(Protocol[InputT, OutputT, HttpRequestT, HttpResponseT]):
    """Protocol defining the hooks a user must implement.

    Parameterised over four type variables — ``InputT`` / ``OutputT`` for the
    Kafka path and ``HttpRequestT`` / ``HttpResponseT`` for the optional webapp
    path. The HTTP slots default to ``None`` via PEP 696 so 2-param users don't
    need to know the HTTP slots exist (see :class:`BaseDrakkarHandler`).
    """

    input_model: type[BaseModel] | None
    output_model: type[BaseModel] | None
    # One details model per handler; registering it is the opt-in for the
    # probe's User-defined tab.
    probe_details_model: type[BaseModel] | None
    # One application-config model per handler; registering it is the
    # opt-in for the framework-loaded ``self.app_config`` instance
    # (drakkar.yaml ``app:`` section + the handler's own env prefix).
    app_config_model: ClassVar[type[BaseModel] | None]
    app_env_prefix: ClassVar[str]
    # Declared UI pages: a deployment's custom dashboard pages, each a
    # list of widgets reading from a built-in source. Registering these
    # is the opt-in for the extra nav entries; validated at startup via
    # drakkar.uipages.build_pages.
    ui_pages: list[Page] | None
    # Handler-facing cache. Always non-None by the time user hooks are called:
    # either a real Cache (when cache.enabled=true) or a NoOpCache stub
    # (disabled path). Typed structurally as :class:`CacheLike` so test doubles
    # and alternate backends satisfy the contract without subclassing the
    # concrete classes — see :mod:`drakkar.cache.protocol`.
    cache: CacheLike

    def message_label(self, msg: SourceMessage) -> str: ...
    def request_id(self, msg: SourceMessage) -> str: ...
    def task_priority(self, task: ExecutorTask) -> Any: ...
    async def on_startup(self, config: DrakkarConfig) -> DrakkarConfig: ...
    async def on_ready(self, config: DrakkarConfig, db_pool: object) -> None: ...
    async def arrange(self, messages: list[SourceMessage], pending: PendingContext) -> list[ExecutorTask]: ...
    async def on_task_complete(self, result: ExecutorResult) -> CollectResult | None: ...
    async def on_message_complete(self, group: MessageGroup) -> CollectResult | None: ...
    async def on_window_complete(
        self, results: list[ExecutorResult], source_messages: list[SourceMessage]
    ) -> CollectResult | None: ...
    async def on_error(self, task: ExecutorTask, error: ExecutorError) -> ErrorAction | list[ExecutorTask]: ...
    async def on_delivery_error(self, error: DeliveryError) -> DeliveryAction: ...
    async def on_assign(self, partitions: list[int]) -> None: ...
    async def on_revoke(self, partitions: list[int]) -> None: ...

    # Webapp hooks. Only invoked when ``sources.http.enabled=True`` AND the handler
    # subclass declares concrete types in the HttpRequestT/HttpResponseT slots.
    async def arrange_http_request(self, req: HttpRequestT, pending: PendingContext) -> list[ExecutorTask]: ...
    async def on_http_request_complete(self, group: MessageGroup) -> HttpResponseT: ...
    def http_request_label(self, req: HttpRequestT, request_id: str) -> str: ...


def _extract_type_args(
    cls: type,
) -> tuple[type | None, type | None, type | None, type | None]:
    """Extract the four generic slots from ``BaseDrakkarHandler[...]`` bases.

    Returns ``(InputT, OutputT, HttpRequestT, HttpResponseT)`` — ``None`` for
    any slot that the subclass left at the default. PEP 696 materialises
    omitted defaults to ``None`` in ``get_args(orig_base)``, so we just read
    off the positions and substitute ``None`` whenever the runtime value is
    not a concrete ``type``. (The 2-param historical form is preserved by
    accepting ``len(args) == 2`` and returning ``None`` for the two HTTP
    slots — covers older subclasses that predate the webapp release.)
    """
    for base in getattr(cls, '__orig_bases__', ()):
        args = get_args(base)
        if len(args) == 4:
            input_t, output_t, http_req_t, http_resp_t = args
            return (
                input_t if isinstance(input_t, type) else None,
                output_t if isinstance(output_t, type) else None,
                http_req_t if isinstance(http_req_t, type) else None,
                http_resp_t if isinstance(http_resp_t, type) else None,
            )
        if len(args) == 2:
            input_t, output_t = args
            return (
                input_t if isinstance(input_t, type) else None,
                output_t if isinstance(output_t, type) else None,
                None,
                None,
            )
    return None, None, None, None


def _shown_partition(msg: SourceMessage) -> int:
    """The partition number the worker shows for ``msg``: a part of a split job is ``PARTS_PARTITION_BASE + n``."""
    return PARTS_PARTITION_BASE + msg.partition if msg.split is not None else msg.partition


class BaseDrakkarHandler(Generic[InputT, OutputT, HttpRequestT, HttpResponseT]):
    """Base handler with no-op defaults for optional hooks.

    Users extend this class. Overriding ``arrange()`` is required only when
    the Kafka source is enabled; the HTTP hooks are required only when the
    HTTP source is enabled. All other hooks have sensible defaults.

    Hooks (all three output hooks are independent; use any combination):
        arrange(messages, pending) -> list[ExecutorTask]
            Required when the Kafka source is enabled. Groups source
            messages into subprocess tasks.

        on_task_complete(result) -> CollectResult | None
            Called per successful task. Return a CollectResult with
            sink payloads for THIS task's result::

                return CollectResult(
                    kafka=[KafkaPayload(data=my_output, key=b"abc")],
                    postgres=[PostgresPayload(table="results", data=my_output)],
                )

            Use for 1-in → N-out fanout (one result → multiple sink
            messages with full detail).

        on_message_complete(group) -> CollectResult | None
            Called once per source message, after ALL tasks derived from
            that message have reached a terminal state. Receives a
            ``MessageGroup`` summarising the whole fan-out for that
            message. Use for N-in → 1-out aggregation (many tasks →
            single summary row).

            Offsets are committed *after* this hook fires — any sink
            emissions here are guaranteed delivered-or-failed before
            Kafka advances the consumer offset for this message.

        on_window_complete(results, source_messages) -> CollectResult | None
            Called after all tasks in an arrange() window complete.
            Coarser granularity than on_message_complete: useful for
            batch-level metrics or summaries that span many messages.

        on_error(task, error) -> ErrorAction | list[ExecutorTask]
            Handle executor failures. Return RETRY, SKIP, or new tasks.

        on_delivery_error(error) -> DeliveryAction
            Handle sink delivery failures. Return DLQ (default), RETRY, or SKIP.

    Generic usage (optional)::

        class MyHandler(BaseDrakkarHandler[MyInput, MyOutput]):
            ...

    When type params are provided, the framework auto-deserializes
    incoming message bytes into ``InputT`` and sets ``msg.payload``.
    """

    input_model: type[BaseModel] | None = None
    output_model: type[BaseModel] | None = None
    # One details model per handler; registering it is the opt-in for the
    # probe's User-defined tab.
    probe_details_model: type[BaseModel] | None = None
    # Declared UI pages; see the Protocol attribute above.
    ui_pages: list[Page] | None = None

    # Application config declaration — see the :attr:`app_config` property
    # for the full story. ``app_config_model`` opts the handler into the
    # framework-loaded app config; ``app_env_prefix`` names the env-var
    # namespace the application owns (never ``DK_*``, which belongs to the
    # framework). ClassVar: these describe the handler CLASS, like
    # ``probe_details_model`` above, and are never set per-instance.
    app_config_model: ClassVar[type[BaseModel] | None] = None
    app_env_prefix: ClassVar[str] = 'APP_'
    # Label names whose values each task group of ``arrange_stream`` collects
    # into ``TaskGroup.labels``. Checked at startup: a sequence of unique,
    # non-empty names, set only together with ``arrange_stream``.
    group_labels: ClassVar[tuple[str, ...]] = ()
    # The model that ``PartResult.data`` is parsed with on the owner. Set only
    # together with ``split``; when ``None`` the data stays a dict.
    part_data_model: ClassVar[type[BaseModel] | None] = None

    # Backing field for :attr:`app_config`. A class-level ``None`` (rather
    # than an ``__init__`` assignment) keeps the property working on
    # subclasses that override ``__init__`` without calling
    # ``super().__init__()`` — the same reasoning as ``cache`` below. The
    # framework sets the loaded instance per-instance at startup.
    _app_config: BaseModel | None = None

    # What the default ``on_error`` answers: ``executor.on_failure``, set by
    # the framework at startup. Class-level for the same reason as
    # ``_app_config``.
    _executor_on_failure: ErrorAction = ErrorAction.SKIP

    # Handler-facing cache attribute. The framework reassigns this to either
    # a real ``Cache`` (when ``config.cache.enabled=true``) or leaves the
    # class-level NoOpCache default in place. Kept as a class attribute (not
    # assigned in ``__init__``) so subclasses that override ``__init__``
    # without calling ``super().__init__()`` still see a working cache stub —
    # otherwise their instances would be missing the attribute and user code
    # calling ``self.cache.set(...)`` would AttributeError.
    #
    # Sharing one class-level stub across all handler instances is safe because
    # ``NoOpCache`` is completely stateless — every method either returns a
    # constant or silently discards its arguments. When the framework wires
    # in a real ``Cache`` at startup it does so per-instance (instance-level
    # attribute shadows the class-level default), so each handler still gets
    # its own cache when enabled.
    #
    # Assigned at module-import time below the class body (see after class
    # definition) because the ``NoOpCache`` import is deferred — module-level
    # import would trigger a circular import between ``handler.py`` and
    # ``cache.py`` at load time.
    #
    # Typed as :class:`CacheLike` (a structural Protocol) rather than the
    # concrete ``Cache | NoOpCache`` Union so tests can substitute a hand-rolled
    # fake without subclassing — and so future alternate cache backends
    # (Redis-backed, distributed, etc.) satisfy the contract structurally.
    cache: CacheLike

    # The four resolved generic slots, populated by ``__init_subclass__``.
    # Webapp users read ``http_request_model`` / ``http_response_model`` from
    # the *class*, mirroring how ``input_model`` / ``output_model`` work for
    # the Kafka path. ``None`` means "this slot was not specified" (PEP 696
    # default); the webapp bootstrap fail-fasts when these are None
    # and ``sources.http.enabled=True``.
    http_request_model: type[BaseModel] | None = None
    http_response_model: type[BaseModel] | None = None

    # Backs :meth:`annotate`. Same lifecycle as ``cache`` above: a stateless
    # no-op stub lives on the class so ``self.annotate(...)`` is callable in
    # unit tests and before startup finishes, and the framework replaces it
    # per-instance with a real ``Annotator`` when the recorder is running and
    # ``recorder.annotations.enabled`` is set. Private because users call
    # the method, never the object.
    _annotator: AnnotatorLike

    # Backs :meth:`timeline_event`. Same lifecycle as ``_annotator`` above: a
    # stateless no-op stub lives on the class so ``self.timeline_event(...)``
    # is callable in unit tests and before startup finishes, and the
    # framework replaces it per-instance with a real ``TimelineEventEmitter``
    # when the annotator is wired and ``ui.timeline.events`` declares at
    # least one type. Private because users call the method, never the
    # object.
    _timeline_events: TimelineEventEmitter | NoOpTimelineEventEmitter

    # Backs :meth:`offload`. Same lifecycle again: the class-level
    # ``InlineOffloader`` stub keeps ``await self.offload(...)`` working in
    # unit tests (it still runs the function on a thread, via
    # ``asyncio.to_thread``, just without the shared pool, metrics, or
    # recorder events), and the framework replaces it per-instance with the
    # worker's ``OffloadPool`` at startup.
    _offloader: OffloaderLike

    # Backs :meth:`detach`, :meth:`attach`, :attr:`detach_state` and
    # :meth:`request_stop`. Same lifecycle again: the class-level
    # ``NotRunningDetachFront`` stub answers ``not_running`` and stops
    # nothing, and the framework replaces it per-instance with the app's
    # front when the worker starts.
    _detach_front: DetachFrontLike

    def __init_subclass__(cls, **kwargs) -> None:
        super().__init_subclass__(**kwargs)
        input_t, output_t, http_req_t, http_resp_t = _extract_type_args(cls)
        if input_t and issubclass(input_t, BaseModel):
            cls.input_model = input_t
        if output_t and issubclass(output_t, BaseModel):
            cls.output_model = output_t
        if http_req_t and issubclass(http_req_t, BaseModel):
            cls.http_request_model = http_req_t
        if http_resp_t and issubclass(http_resp_t, BaseModel):
            cls.http_response_model = http_resp_t

    @property
    def app_config(self) -> BaseModel | None:
        """The validated user-defined application config, or ``None``.

        Declare a Pydantic model on the handler class and the framework
        loads it at startup from the same ``drakkar.yaml`` the framework
        config comes from — the reserved top-level ``app:`` section — with
        env-var overrides under the handler's own prefix and the
        framework's exact precedence (model defaults → YAML → env with
        ``__`` nesting)::

            class AppConfig(BaseModel):
                priority_threshold: int = 10
                scoring_url: str = 'http://localhost:9000/score'
                api_key: SecretStr = SecretStr('')

            class MyHandler(BaseDrakkarHandler[In, Out]):
                app_config_model = AppConfig
                app_env_prefix = 'MYAPP_'

                async def arrange(self, messages, pending):
                    threshold = self.app_config.priority_threshold
                    ...

        With that declaration, ``app: {priority_threshold: 20}`` in YAML or
        ``MYAPP_PRIORITY_THRESHOLD=20`` in the environment both reach
        ``self.app_config`` — validated fail-fast at startup, available
        before ``on_startup`` runs, and rendered as one more group in the
        debug UI's config reference (secrets masked). ``None`` when the
        handler declares no ``app_config_model``. See docs/app-config.md.
        """
        return self._app_config

    def message_label(self, msg: SourceMessage) -> str:
        """Return a short label for a message, used in logs and UI.

        Override to include application-specific fields like request_id.
        Default: partition:offset
        """
        return f'{msg.partition}:{msg.offset}'

    def request_id(self, msg: SourceMessage) -> str:
        """Return the id of a message or an HTTP request.

        The framework calls it once per Kafka message, right after the message
        is parsed (``msg.payload`` is set), and once per HTTP request before
        the request is processed. For an HTTP request ``msg`` has the topic
        ``__webapp__``, partition -1, offset 0, no key, the raw request body as
        ``value``, the request headers as ``headers`` and the parsed request as
        ``payload``.

        The id is in every log line written while the message is processed,
        in ``msg.request_id``, in ``task.request_id`` and the task label
        ``request_id`` of its tasks, in its recorder rows, in the
        ``dk-request-id`` header of its DLQ record and in the HTTP response.
        Override to use an id the message already carries (an order id, an
        ``X-Request-ID`` header). Keep it unique and fast: it runs for every
        message. The answer must be at most 64 ASCII characters with no
        whitespace; an answer that is not, or a hook that raises, gets a
        generated id and logs ``request_id_hook_failed``.

        Default: a generated id, ``req_<UTC time>_<process token>_<counter>``.
        """
        return make_request_id('req')

    def task_priority(self, task: ExecutorTask) -> Any:
        """Return a sortable priority key for ordering tasks waiting on the executor pool.

        When the executor pool is saturated, queued tasks wake up in
        ascending priority order — smaller keys first. The default is
        ``min(task.source_offsets)``, so older Kafka messages drain
        before newer ones. That keeps ``MessageTracker`` /
        ``OffsetTracker`` state in front of the watermark small: the
        slowest task in a fan-out no longer anchors the whole message
        in memory while later messages pile up behind it.

        Override to inject business priority. The return value can be
        any heapq-comparable object — int, tuple, or any class with
        ``__lt__``. Two common patterns:

        - **Partition-aware ordering** — keep partition fairness while
          still preferring older messages within each partition::

              def task_priority(self, task):
                  return (task.source_offsets[0] // 1000, task.source_offsets[0])

        - **Business priority field** — read a metadata field that
          ``arrange()`` stamped on the task::

              def task_priority(self, task):
                  return (task.metadata.get('tier', 0), min(task.source_offsets))

        Equal-priority tasks tiebreak FIFO via the gate's internal
        sequence counter, so within a priority band behaviour matches
        the pre-priority semaphore.

        Errors from this method are logged + counted in
        ``drakkar_executor_priority_fn_errors_total`` and the framework
        falls back to ``min(task.source_offsets)`` so a buggy override
        never stalls a task.
        """
        return min(task.source_offsets) if task.source_offsets else 0

    def deserialize_message(self, msg: SourceMessage) -> SourceMessage:
        """Deserialize msg.value into msg.payload using input_model.

        Called by the framework before arrange(). If no input_model
        is set, returns the message unchanged.

        On parse failure ``msg.payload`` stays ``None`` and
        ``msg.parse_error`` is set; the framework then applies the
        ``sources.kafka.on_parse_error`` policy (``skip`` / ``dlq`` / ``raise``).
        Failures are logged with partition/offset context and counted in
        ``drakkar_message_parse_failures_total``.
        """
        if self.input_model is not None:
            try:
                msg.payload = self.input_model.model_validate_json(msg.value)
                msg.parse_error = None
            except (ValidationError, TypeError, ValueError) as e:
                # ValidationError subclasses ValueError, but is listed
                # explicitly for clarity; TypeError covers a None value.
                msg.payload = None
                msg.parse_error = str(e)
                message_parse_failures.labels(partition=str(_shown_partition(msg))).inc()
                logger.warning(
                    'message_parse_failed',
                    category='handler',
                    partition=msg.partition,
                    offset=msg.offset,
                    model=self.input_model.__name__,
                    error=str(e)[:500],
                    value_snippet=msg.value[:200].decode('utf-8', errors='replace') if msg.value else '',
                )
        return msg

    async def on_startup(self, config: DrakkarConfig) -> DrakkarConfig:
        """Called before any components are initialized.

        Return a (possibly modified) config to adjust settings at runtime.
        """
        return config

    async def on_ready(self, config: DrakkarConfig, db_pool: object) -> None:
        """Called after all components are initialized, before the main loop.

        Use this to initialize state from DB, run migrations, load
        lookup tables, etc.
        """
        pass

    async def arrange(
        self,
        messages: list[SourceMessage],
        pending: PendingContext,
    ) -> list[ExecutorTask]:
        """Group source messages into executor tasks.

        Must be implemented by the user. Receives a window of messages
        and the currently pending (in-flight) tasks for deduplication.
        """
        raise NotImplementedError('arrange() must be implemented by the user')

    def arrange_stream(self, message: SourceMessage) -> AsyncIterator[list[ExecutorTask]]:
        """Turn one source message into groups of executor tasks, one group per yield.

        Optional, and the other way to the work of ``arrange``: a handler
        implements one of the two. Write it as an async generator. Each
        ``yield`` gives one list of tasks, a group; the framework starts the
        group at once and asks for the next one only when the pending budget
        has room, so a message with many thousands of tasks holds a bounded
        number of them in memory. A bare ``return`` or the end of the
        function ends the stream. An empty list is ignored.

        Every task must have ``source_offsets == [message.offset]``. Each
        task gets ``task.group``, the :class:`TaskGroup` of its list. The
        handler class attribute ``group_labels`` names the labels the group
        collects. ``executor.window_size`` has no effect for such a handler,
        and ``on_window_complete`` is refused at startup.
        """
        raise NotImplementedError('arrange_stream() is optional; override it instead of arrange()')

    def split(self, message: SourceMessage) -> AsyncIterator[BaseModel | bytes]:
        """Turn one source message into parts that run across the fleet, one part per yield.

        Optional. Write it as an async generator with one form. Each ``yield``
        gives one part: a pydantic model (written as its JSON) or ``bytes``
        (written as they are). It is called once for each source message, on
        the owner, only when ``split.enabled`` is true. A generator that ends
        before its first ``yield`` makes the message local: it runs here, as
        an ordinary message. A raise is a failure of the job. The generator is
        closed like the one of ``arrange_stream``: at most 5 seconds, and
        ``try``/``finally`` works.
        """
        raise NotImplementedError('split() is optional; override it to split a message into parts')

    async def part_data(self, group: MessageGroup) -> BaseModel | None:
        """Return a small model that travels in the result of one part, or None.

        Optional. Runs on the worker that ran the part, after
        ``on_message_complete`` and its delivery. The model is parsed with
        ``part_data_model`` on the owner. When it is larger than
        ``split.max_part_data``, or the hook raises, the data is dropped and
        the part result says why in ``data_error``; the part still counts as
        finished. Valid only with ``split``.
        """
        return None

    def part_key(self, message: SourceMessage, part: BaseModel | bytes, index: int) -> str | bytes | None:
        """Return the affinity key of one part, or None to keep the even spread of the parts.

        Optional and synchronous. Runs on the owner once for each part that
        ``split()`` yields, before the part is published. ``part`` is the
        object that ``split()`` yielded and ``index`` is the part number.
        Parts with the same key go to the same partition of the parts topic:
        the CRC-32 of the key bytes modulo the partition count. A ``str`` key
        is hashed as its UTF-8 bytes. ``None`` or an empty key keeps the even
        spread. A raise, or an answer of another type, fails the split. The
        key is not written into the part. Valid only with ``split``.
        """
        return None

    async def aggregate(self, job: SplitJob) -> CollectResult | JobAction | None:
        """Process the end of a split job, once every part has a result.

        Runs on the owner. Return a ``CollectResult`` to deliver it to the
        aggregate sinks and end the job, ``None`` or ``JobAction.DONE`` to end
        it with nothing delivered, or ``JobAction.DLQ`` to send the original
        message to the DLQ and end the job. The default returns
        ``JobAction.DLQ`` when ``job.failed_parts`` is above 0, else ``None``.
        Valid only with ``split``.
        """
        if job.failed_parts > 0:
            return JobAction.DLQ
        return None

    async def on_job_timeout(self, job: SplitJob) -> CollectResult | JobAction | None:
        """Process a split job whose timeout fired before every part had a result.

        Runs on the owner, and its answer is handled like the answer of
        ``aggregate``. The default returns ``JobAction.DLQ``. An override can
        accept a partial job, for example with ``return await
        self.aggregate(job)``. Valid only with ``split``.
        """
        return JobAction.DLQ

    async def http_job_result(self, job: SplitJob) -> BaseModel | dict | list | str | int | float | bool | None:
        """Build the result that the client reads for a finished HTTP job.

        Optional. Runs on the owner, after ``aggregate`` was acted on, only
        for an HTTP split job that ends normally, in the same scope as
        ``aggregate``. A pydantic model is dumped with
        ``model_dump(mode='json')``; the value is encoded as JSON. When that
        fails, when the text is larger than ``split.http.max_response``, or
        when the hook raises, the job's status is ``failed`` with outcome
        ``response_failed``; the job itself still closes as it ended.
        ``job.source_message.http_job`` holds the request id and the client.
        Valid only with ``split.http.enabled``.
        """
        return None

    def task_run_seconds(self, result: ExecutorResult) -> float | None:
        """Return the run time to draw for this task, or None to use the framework measure.

        Optional. The framework measures every task's run time from the spawn
        to the exit (``result.duration_seconds``). Override this when the task
        binary knows its real work time better — for example it prints the
        time it spent without its own interpreter start-up. The value you
        return sets the length of the task's bar in the timeline and is
        recorded as ``reported_run_seconds`` on ``task_completed`` and
        ``task_failed``; ``duration`` and every metric keep the framework
        measure.

        Called once per task that ran a subprocess, on the event loop, right
        after the subprocess exits — so it must be a plain method (an
        ``async def`` override is refused at startup) and it must be cheap.
        Read only the last line of the output, never the whole of it::

            def task_run_seconds(self, result):
                last_line = result.stdout.rstrip().rpartition('\n')[2]
                if not last_line.startswith('elapsed='):
                    return None
                return float(last_line.removeprefix('elapsed='))

        Not called for a precomputed result or a launch failure. Returning
        None uses the framework measure, with no log line. A raise, or a value
        that is not a finite number from 0 to ``duration_seconds`` + 0.05,
        also uses the framework measure, and logs
        ``task_run_seconds_hook_failed`` (at most one line per 60 s) and
        counts ``drakkar_handler_hook_errors_total{hook="task_run_seconds"}``.
        The framework does not call this method at all unless you override it.
        """
        return None

    async def on_task_complete(
        self,
        result: ExecutorResult,
    ) -> CollectResult | None:
        """Process a single executor result into sink payloads.

        Called after each task completes successfully. Return a
        CollectResult with payloads for configured sinks, or None
        to skip per-task delivery (e.g. when you aggregate in
        on_message_complete instead).
        """
        return None

    async def on_message_complete(
        self,
        group: MessageGroup,
    ) -> CollectResult | None:
        """Aggregate outcome for a single source message's task fan-out.

        Fires once per source message AFTER every task derived from that
        message has reached a terminal state (success, SKIP, retries
        exhausted, or replaced by a subsequent replacement-chain that
        itself terminated). Receives a ``MessageGroup`` containing:

          - ``source_message`` — the original SourceMessage
          - ``tasks`` — full task history (includes replaced tasks)
          - ``results`` — list[ExecutorResult] for terminal successes
          - ``errors`` — list[ExecutorError] for terminal failures that
            the on_error hook chose to stop on (SKIP or retries exhausted).
            Does NOT include errors whose on_error returned a replacement
            list — those are not terminal failures of the group.
          - ``started_at`` / ``finished_at`` — wall-clock timing

        Return a CollectResult to emit aggregate sink payloads, or None.

        Independent of on_task_complete — both can fire for the same
        tasks (e.g. per-task detail via on_task_complete, per-message
        rollup via on_message_complete). Offsets are committed
        immediately after this hook returns.
        """
        return None

    async def on_group_complete(
        self,
        group: TaskGroup,
        results: list[ExecutorResult],
        errors: list[ExecutorError],
    ) -> CollectResult | None:
        """Process the outcome of one task group of ``arrange_stream``.

        Fires once for each group, after every task of the group has a
        terminal outcome and the ``on_task_complete`` hook and delivery of
        each task have ended. ``results`` are the terminal successes in
        completion order and ``errors`` the terminal failures, as in
        ``MessageGroup``. The framework keeps both lists only for a handler
        that overrides this hook, and drops them after the hook and its
        delivery end. Write small scalar values into ``group.notes`` to keep
        them until ``on_message_complete``.

        Return a CollectResult to deliver with the message context, or None.
        A raise is logged and ignored. Valid only with ``arrange_stream``.
        """
        return None

    async def on_window_complete(
        self,
        results: list[ExecutorResult],
        source_messages: list[SourceMessage],
    ) -> CollectResult | None:
        """Called after all tasks in an arrange() window have completed.

        Coarser than on_message_complete — useful for batch-level
        summaries across messages in the same arrange() call. By the
        time this fires, each message's offset may already have been
        committed (see on_message_complete).
        """
        return None

    async def on_error(
        self,
        task: ExecutorTask,
        error: ExecutorError,
    ) -> ErrorAction | list[ExecutorTask]:
        """Handle an executor task failure.

        Return ErrorAction.RETRY to retry, ErrorAction.SKIP to drop,
        ErrorAction.DLQ to write the task's source messages to the DLQ
        (no later delivery of them starts), or a list of new ExecutorTasks
        to spawn replacement work.
        Default: ``executor.on_failure`` (SKIP unless configured).
        """
        return self._executor_on_failure

    async def on_delivery_error(
        self,
        error: DeliveryError,
    ) -> DeliveryAction:
        """Handle a sink delivery failure.

        Called after every failed attempt of a sink's delivery (not for an
        open circuit, where the declared policy decides alone). The error
        carries the sink name and type, the error text, the payloads, the
        attempt (from 1), the retries left of the sink's ``max_retries``
        and the sink's declared ``on_failure``; ``error.can_retry`` says
        whether RETRY runs another attempt.

        Return:
            DeliveryAction.DLQ — write the source message to the DLQ; the message is done
            DeliveryAction.RETRY — deliver again; with no retries left the declared policy applies
            DeliveryAction.SKIP — drop this sink's payloads, continue

        A sink with ``max_retries: unlimited`` retries as long as the hook
        returns RETRY. Wait in the hook before you return RETRY (for example
        ``await asyncio.sleep(min(error.attempt, 30))``); without a wait the
        next attempt starts 1 s after the failure. While it retries, the
        other deliveries of the sink wait and the worker takes no new work.

        Default: the sink's declared ``on_failure`` (``error.declared_policy``).
        A hook that raises is logged and the declared policy applies.
        """
        return error.declared_policy

    async def on_assign(self, partitions: list[int]) -> None:
        """Called when new partitions are assigned to this worker."""
        pass

    async def on_revoke(self, partitions: list[int]) -> None:
        """Called when partitions are revoked from this worker."""
        pass

    def agent_notes(self) -> AgentNotes | None:
        """Return the business knowledge the agent routes add to the framework's, or None.

        Optional. Called once after ``on_startup``, on the event loop, when
        ``agent.enabled`` is true. The notes add concepts and recipes to the
        manual part ``app``, meanings to the handler's metrics and to the keys
        of the ``app`` config section, and rules that ``/api/v1/agent/diagnose``
        runs after the framework rules. See ``docs/handler.md``.

        A raise logs ``agent_notes_failed`` and the worker runs without notes.
        A note whose key is used twice, whose metric the handler does not
        declare, or whose reference names nothing is dropped and logged in
        ``agent_notes_invalid``; the other notes stay.
        """
        return None

    def annotate(
        self,
        target: SourceMessage | ExecutorTask | None,
        kind: str,
        data: Mapping[str, Any] | None = None,
        *,
        labels: dict[str, str] | None = None,
    ) -> None:
        """Attach structured diagnostic data to a pipeline entity.

        Use this for the reasoning behind a decision — the inputs a hook
        considered, the flag that explains why a task was built the way it
        was, the alternative that was rejected. It is information not worth
        writing to a sink and not worth logging on every run, but exactly
        what someone needs when they open one message in the debug UI and
        ask why it produced what it did.

        The annotation is stored in the flight recorder and appears on the
        trace of the entity it is attached to. Recorder rotation and
        retention expire it like any other event, so nothing accumulates
        indefinitely.

        Scope comes from ``target``::

            # this one message
            self.annotate(msg, 'input_selection', {'candidates': paths, 'chosen': p})

            # this one task
            self.annotate(task, 'arg_derivation', {'template': tpl, 'flags': flags})

            # the whole arrange() window
            self.annotate(None, 'window_summary', {'deduplicated': 12})

        Args:
            target: A ``SourceMessage`` for message scope, an
                ``ExecutorTask`` for task scope, or ``None`` for the whole
                hook invocation's window.
            kind: Short name identifying what this annotation describes.
                Shown in the UI and useful for filtering; pick a stable
                value per call site rather than an interpolated string.
            data: JSON-serializable payload. Anything the encoder cannot
                represent natively degrades to its ``str()``.
            labels: Optional string labels stored on the row, indexed and
                searchable the same way ``ExecutorTask.labels`` are.

        Best-effort by design — this never raises and never affects
        processing. An oversize payload is DROPPED WHOLE rather than
        truncated, because a truncated structured document still parses and
        misleads whoever reads it. Drops are counted in
        ``drakkar_recorder_annotations_dropped_total`` and logged at warning
        level; see ``docs/annotations.md`` for the budgets and how to tune
        them.

        Calling this outside a framework-invoked hook has no pipeline entity
        to attach to, so the record is dropped and counted under
        ``reason="no_context"``.
        """
        self._annotator.emit(target, kind, data, labels=labels)

    def timeline_event(
        self,
        type_name: str,
        text: str = '',
        *,
        ts: datetime | None = None,
        end_ts: datetime | None = None,
        values: Mapping[str, Any] | None = None,
        match: TimelineMatch | None = None,
    ) -> None:
        """Emit one instance of a custom timeline event declared in ``ui.timeline.events``.

        Use this to mark a domain event on the live Debug UI timeline as it
        happens — a deploy, an incident window, a flag worth pinning — so an
        operator watching the timeline sees it lined up against the tasks
        running at the time::

            self.timeline_event('deploy', text='v2.1', values={'sha': 'ab12f'})

        ``type_name`` must match a type declared under ``ui.timeline.events``
        (see :class:`~drakkar.config.TimelineEventType` for ``kind``,
        ``action``, and the rest of a type's look and click behavior). It
        rides the same recorder storage as :meth:`annotate`.

        Best-effort by design — this never raises and never affects
        processing. An unknown ``type_name`` or a malformed emission (wrong
        shape for the type's ``kind``, an ill-formed ``match``) is dropped
        and counted in ``drakkar_recorder_annotations_dropped_total``; see
        :mod:`drakkar.timeline_events` for the exact drop rules.

        Args:
            type_name: Name of a type declared in ``ui.timeline.events``.
            text: Instance text substituted into the type's label/link
                templates.
            ts: Event start time. Defaults to now.
            end_ts: Event end time; required for ``kind=range`` types,
                rejected for every other kind.
            values: Extra instance data available to link templates.
            match: Which tasks this event correlates with, for
                ``action=highlight``/``action=filter`` types. Auto-filled
                from the current hook's offsets when omitted.
        """
        self._timeline_events.emit(type_name, text, ts=ts, end_ts=end_ts, values=values, match=match)

    async def offload[**P, R](self, fn: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
        """Run a CPU-bound synchronous function off the event loop.

        Every hook runs on the worker's single event loop, so a hook that
        spends seconds in pure-Python computation — deeply nested loops
        deriving task parameters in ``arrange()``, result crunching in
        ``on_message_complete()`` — freezes the whole worker: Kafka
        polling, executor completions, sink flushes, the debug UI. Wrap
        that computation in a plain function and await it here instead::

            async def arrange(self, messages, pending):
                plan = await self.offload(self._build_plan, messages)
                return [ExecutorTask(...) for item in plan]

            def _build_plan(self, messages):     # plain sync function
                ...heavy nested loops...

        The function runs on a small shared thread pool
        (``threads.offload`` in config; the default null sizes it as
        ``ceil(executor.max_executors / 4)``, minimum 2). This does NOT make
        the computation faster — under the GIL pure-Python work is
        serialized regardless of the thread it runs on — but the event
        loop stays responsive while it runs, which is the difference
        between a multi-second worker stall (see the runtime health
        monitor's ``runtime_stall`` events) and millisecond jitter.

        Rules inside the offloaded function:

        - It is synchronous: no ``await``, no coroutines, no loop-bound
          framework objects.
        - ``self.cache.peek`` / ``set`` / ``delete`` / ``in`` are safe —
          the cache guards its memory state with an internal lock. The
          async ``self.cache.get`` (DB fallback) is loop-only: ``await``
          it for the keys you need *before* offloading, which warms them
          into memory, then ``peek`` inside the function.
        - ``self.annotate(...)`` works and anchors to the same hook
          invocation — the hook's context is copied into the thread.

        Exceptions raised by ``fn`` propagate to the awaiting hook
        unchanged. Cancellation (partition revoked, worker shutdown)
        cancels a queued call outright; an already-running function
        cannot be interrupted — the thread finishes and the result is
        discarded.

        Callable in unit tests without a running app: the default
        offloader runs ``fn`` via ``asyncio.to_thread`` with identical
        semantics, minus pool/metrics/recorder.
        """
        return await self._offloader.run(fn, *args, **kwargs)

    # ------------------------------------------------------------------
    # Detach, attach and the stop request.

    async def detach(self, duration: float | None = None, reason: str = '') -> DetachResult:
        """Leave the Kafka consumer group for ``duration`` seconds, or learn why not.

        ``None`` means ``sources.kafka.detach.default_duration``. ``reason``
        is free text, cut at 200 characters. Returns when the revoke drain
        has ended and no partition is left on this worker, or with a
        refusal in ``result.reason``. A call made as part of a partition's
        work (``arrange``, ``arrange_stream``, the completion hooks,
        ``on_error``, ``on_delivery_error``), also through
        ``asyncio.gather`` or ``asyncio.wait_for``, answers
        ``inside_pipeline_hook`` at once: the drain would wait for the call
        itself.

        A task started in one hook and first run after that hook returned
        may detach, even when a later hook awaits it; that detach then waits
        for the drain, which waits for the later hook, until the leave bound
        answers ``leave_failed``.

        Inside a Message Probe run the call has no effect and answers
        ``probe``.

        Raises:
            ValueError: ``duration`` is below 10 seconds or above ``max_duration``.
        """
        if inside_message_probe():
            from drakkar.detach import REFUSED_PROBE, DetachResult

            return DetachResult(detached=False, reason=REFUSED_PROBE, until=None)
        # Read in the caller's context before any await: a task that the
        # call starts inherits the context, so this is the hook's own scope.
        in_pipeline_hook = inside_pipeline_hook()
        return await self._detach_front.detach(duration=duration, reason=reason, in_pipeline_hook=in_pipeline_hook)

    async def attach(self, reason: str = '') -> AttachResult:
        """Join the Kafka consumer group again after a handler detach.

        Returns when the join was sent and the budget slot was given back. It
        does not wait for an assignment. An operator detach answers
        ``held_by_operator``. Inside a Message Probe run the call has no
        effect and answers ``probe``.
        """
        if inside_message_probe():
            from drakkar.detach import REFUSED_PROBE, AttachResult

            return AttachResult(attached=False, reason=REFUSED_PROBE)
        return await self._detach_front.attach(reason=reason)

    @property
    def detach_state(self) -> DetachState:
        """The detach state of this worker: ``state``, ``origin``, ``reason``, ``since`` and ``until``."""
        return self._detach_front.state

    def request_stop(self, reason: str = '', exit_code: int = 0) -> None:
        """Ask the worker to shut down gracefully, as on SIGTERM, then exit with ``exit_code``.

        Returns at once; safe to call from a hook and from a thread (a
        function run through :meth:`offload`). The first call wins: a later
        call changes nothing. Before the worker runs it does nothing. Inside
        a Message Probe run it only logs ``stop_request_suppressed``.

        Raises:
            ValueError: ``exit_code`` is not a whole number from 0 to 255.
        """
        check_exit_code(exit_code)
        if inside_message_probe():
            logger.info('stop_request_suppressed', category='debug', reason=reason, exit_code=exit_code)
            return
        self._detach_front.request_stop(reason=reason, exit_code=exit_code)

    # ------------------------------------------------------------------
    # Webapp hooks (optional — only invoked when sources.http.enabled=True).
    #
    # Users opt in by declaring concrete types in the HttpRequestT /
    # HttpResponseT slots:
    #
    #     class MyHandler(BaseDrakkarHandler[KIn, KOut, HReq, HResp]):
    #         async def arrange_http_request(self, req, pending): ...
    #         async def on_http_request_complete(self, group): ...
    #
    # When ``sources.http.enabled=True`` but a user hasn't overridden
    # ``arrange_http_request`` / ``on_http_request_complete``, the framework
    # raises ``NotImplementedError`` from the default below at request time.
    # The error message names the missing override so operators can quickly
    # find the problem in their handler subclass.
    # ------------------------------------------------------------------

    async def arrange_http_request(
        self,
        req: HttpRequestT,
        pending: PendingContext,
    ) -> list[ExecutorTask]:
        """Translate an HTTP request into executor tasks.

        Mirrors :meth:`arrange` for the webapp path. The framework parses the
        incoming POST body as ``HttpRequestT`` (the third generic slot), then
        calls this hook on the main event loop. Each returned task is
        auto-tagged with ``origin='http'``, ``client_name``, and
        ``request_id`` by the framework before submission.

        Required when ``sources.http.enabled=True``. The default raises
        ``NotImplementedError`` to fail fast at the first request — webapp
        users will see the missing-override message immediately.
        """
        raise NotImplementedError('override arrange_http_request when sources.http.enabled=True')

    async def on_http_request_complete(
        self,
        group: MessageGroup,
    ) -> HttpResponseT:
        """Build the user-facing response from completed task results.

        Called once per HTTP request after ``arrange_http_request`` tasks all
        reach a terminal state. Mirrors :meth:`on_message_complete` but is
        REQUIRED for the webapp path and returns the user's
        ``HttpResponseT`` model instead of an optional ``CollectResult``.
        The framework wraps the returned model into the JSON response body
        under the ``"result"`` key (full response shape documented in
        ``docs/webapp.md``).

        Required when ``sources.http.enabled=True``. The default raises
        ``NotImplementedError``.
        """
        raise NotImplementedError('override on_http_request_complete when sources.http.enabled=True')

    def http_request_label(
        self,
        req: HttpRequestT,
        request_id: str,
    ) -> str:
        """Return a short human-readable label for an HTTP request in logs/UI.

        Mirrors :meth:`message_label` for the webapp path. The framework
        passes the resolved ``request_id`` so the default override can be a
        no-op pass-through (``return request_id``) without needing to
        rediscover the id from ``req``. Override to embed business fields
        (e.g. ``f"{req.tenant}/{request_id}"``).
        """
        return request_id


# Completion hooks whose default implementation does nothing, keyed by the
# short name the callers use. A handler that leaves one of these inherited
# tells the framework two things: the Live view has no tab worth drawing for
# it, and — more expensively — nothing will ever read the results the
# framework would otherwise accumulate for it.
_COMPLETION_HOOKS = {
    'task_complete': 'on_task_complete',
    'message_complete': 'on_message_complete',
    'window_complete': 'on_window_complete',
    'group_complete': 'on_group_complete',
}


def overridden_completion_hooks(handler: object) -> dict[str, bool]:
    """Report which completion hooks this handler actually implements.

    Compares the function object reachable through the handler's class
    against ``BaseDrakkarHandler``'s no-op: a subclass that overrides the
    hook has a different one, one that inherits shares it. This also works
    for handlers that implement the ``DrakkarHandler`` protocol without
    subclassing — their methods are not the base class's either, so they
    read as implemented. Such a handler that has no method of that name
    reads as not implemented, so nothing is kept for a hook that does not
    exist.

    A handler that wraps a hook through composition or a decorator also
    reads as implemented. That is the safe direction to be wrong in: the
    caller then keeps data nobody reads, rather than dropping data a hook
    was going to be handed.
    """
    return {name: _overrides(handler, attr) for name, attr in _COMPLETION_HOOKS.items()}


def _overrides(handler: object, attr: str) -> bool:
    """Whether the handler's class defines ``attr`` and it is not the base class's default.

    ``getattr`` on the class, not the instance: bound methods wrap in a fresh
    object per access, so an identity test on them never matches. A class
    missing the attribute entirely counts as not implemented.
    """
    hook = getattr(type(handler), attr, None)
    return hook is not None and hook is not getattr(BaseDrakkarHandler, attr)


def uses_arrange_stream(handler: object) -> bool:
    """Whether the handler overrides ``arrange_stream``, so it turns each message into a stream of task groups."""
    return _overrides(handler, 'arrange_stream')


def _overrides_hook(handler: object, hook_name: str) -> bool:
    """Whether the handler's class overrides the hook of that name. For the framework only, not for handler code."""
    return _overrides(handler, hook_name)


def _handler_splits(handler: object) -> bool:
    """Whether the handler overrides ``split``, so it can turn a message into parts. For the framework only."""
    return _overrides(handler, 'split')


def overrides_arrange(handler: object) -> bool:
    """Whether the handler overrides ``arrange``, so it turns each window of messages into one task list."""
    return _overrides(handler, 'arrange')


def task_run_seconds_hook(handler: Any) -> Callable[[ExecutorResult], float | None] | None:
    """The handler's ``task_run_seconds`` override as a bound method, or None when it keeps the default.

    Detected the way :func:`overridden_completion_hooks` detects hooks: the
    function reachable through the handler's class against the base class's.
    The framework calls the hook only when this returns a method, so an
    inherited default costs nothing per task.
    """
    if getattr(type(handler), 'task_run_seconds', None) in (None, BaseDrakkarHandler.task_run_seconds):
        return None
    return handler.task_run_seconds


def check_task_run_seconds_hook(handler: object) -> None:
    """Refuse an ``async def task_run_seconds``: it runs once per task on the event loop and must not await.

    Raises:
        ConfigurationError: when the override is a coroutine function.
    """
    hook = task_run_seconds_hook(handler)
    if hook is not None and inspect.iscoroutinefunction(hook):
        raise ConfigurationError(
            f'{type(handler).__name__}.task_run_seconds must be a plain method, not async def: '
            'it is called once per task on the event loop'
        )


# Attach the class-level default stubs after class definition. We do this
# outside the class body because ``NoOpCache`` is imported lazily (to avoid the
# circular ``handler.py`` ↔ ``cache.py`` import at module load time). The
# assignment runs once at import; every ``BaseDrakkarHandler`` subclass instance
# reads the shared stubs through the class attributes unless the framework
# replaces them with real objects at runtime.
def check_exit_code(exit_code: int) -> None:
    """Refuse an exit code that is not a whole number from 0 to 255 (a ``bool`` is refused too).

    Raises:
        ValueError: the exit code is out of range or not an ``int``.
    """
    if isinstance(exit_code, bool) or not isinstance(exit_code, int) or not 0 <= exit_code <= MAX_EXIT_CODE:
        raise ValueError(f'exit_code must be a whole number from 0 to {MAX_EXIT_CODE}, got {exit_code!r}')


class DetachFrontLike(Protocol):
    """What the handler's detach methods call: the app's front once the worker runs, a stub before."""

    async def detach(self, *, duration: float | None, reason: str, in_pipeline_hook: bool) -> DetachResult: ...

    async def attach(self, *, reason: str) -> AttachResult: ...

    @property
    def state(self) -> DetachState: ...

    def request_stop(self, *, reason: str, exit_code: int) -> None: ...


class NotRunningDetachFront:
    """The front of a handler the app has not wired: no detach, no attach, no stop."""

    async def detach(self, *, duration: float | None, reason: str, in_pipeline_hook: bool) -> DetachResult:
        from drakkar.detach import REFUSED_NOT_RUNNING, DetachResult

        return DetachResult(detached=False, reason=REFUSED_NOT_RUNNING, until=None)

    async def attach(self, *, reason: str) -> AttachResult:
        from drakkar.detach import REFUSED_NOT_RUNNING, AttachResult

        return AttachResult(attached=False, reason=REFUSED_NOT_RUNNING)

    @property
    def state(self) -> DetachState:
        from drakkar.detach import ATTACHED_STATE

        return ATTACHED_STATE

    def request_stop(self, *, reason: str, exit_code: int) -> None:
        """Do nothing: there is no worker to stop."""


def _install_default_cache() -> None:
    """Attach the stateless default stubs as class attributes.

    Called once at module import. All four stubs are stateless so sharing
    one instance across all handler classes is safe. ``InlineOffloader``
    still executes offloaded functions (on ``asyncio.to_thread``) — the
    stub-ness is only the missing pool/metrics/recorder wiring.
    """
    from drakkar.annotations import NoOpAnnotator
    from drakkar.cache import NoOpCache
    from drakkar.offload import InlineOffloader

    BaseDrakkarHandler.cache = NoOpCache()
    BaseDrakkarHandler._timeline_events = NoOpTimelineEventEmitter()
    BaseDrakkarHandler._annotator = NoOpAnnotator()
    BaseDrakkarHandler._offloader = InlineOffloader()
    BaseDrakkarHandler._detach_front = NotRunningDetachFront()


_install_default_cache()
