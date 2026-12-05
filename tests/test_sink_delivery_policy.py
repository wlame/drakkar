"""Delivery of one result by each sink's declared policy, retry budget and dependencies."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Iterator
from unittest.mock import AsyncMock

import pytest
import structlog
from pydantic import BaseModel
from structlog.testing import capture_logs

import drakkar.sinks.manager as manager_module
from drakkar.config import DrakkarConfig, RecorderConfig, SinkPolicy
from drakkar.config.sinks import DEFAULT_SINK_POLICY
from drakkar.handler import BaseDrakkarHandler
from drakkar.models import (
    UNLIMITED_RETRIES_LEFT,
    CollectResult,
    DeliveryAction,
    DeliveryError,
    KafkaPayload,
    PostgresPayload,
    RedisPayload,
    SinkNotStartedReason,
    SourceMessage,
)
from drakkar.recorder.writer import EventWriter
from drakkar.sinks.base import BaseSink
from drakkar.sinks.dlq_record import DLQRecord
from drakkar.sinks.manager import (
    CIRCUIT_OPEN_ERROR,
    DeliveryOutcome,
    MessageContext,
    MessageDLQState,
    SinkDeliveryFailedError,
    SinkManager,
)

# --- Helpers ---


@pytest.fixture(autouse=True)
def debug_events_reach_capture_logs(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Let the manager's ``debug`` events reach ``capture_logs``, whatever ran before in this process.

    ``setup_logging`` installs a filtering logger and caches it on first use, so
    a test that ran earlier can leave the module's logger dropping ``debug`` calls.
    """
    saved = structlog.get_config()
    structlog.configure(
        wrapper_class=structlog.make_filtering_bound_logger(logging.DEBUG),
        cache_logger_on_first_use=False,
    )
    monkeypatch.setattr(manager_module, 'logger', structlog.get_logger('drakkar.sinks.manager'))
    yield
    structlog.configure(**saved)


class Data(BaseModel):
    value: int = 1


class FakeSink(BaseSink):
    """An in-memory sink; ``fail`` makes every delivery raise."""

    def __init__(self, name: str, sink_type: str) -> None:
        super().__init__(name)
        self.sink_type = sink_type
        self.delivered: list[list[BaseModel]] = []
        self.fail = False

    async def connect(self) -> None:
        pass

    async def deliver(self, payloads: list[BaseModel]) -> None:
        if self.fail:
            raise RuntimeError(f'{self.sink_type} is down')
        self.delivered.append(payloads)

    async def close(self) -> None:
        pass


class RecordingDLQ:
    """DLQSink stand-in: keeps every record it is asked to send."""

    def __init__(self, ok: bool = True) -> None:
        self.ok = ok
        self.sent: list[tuple[DLQRecord, int]] = []

    async def send(self, record: DLQRecord, partition_id: int) -> bool:
        # One loop turn inside the send, as a real producer call has, so two
        # failing groups really do meet at the message lock.
        await asyncio.sleep(0)
        self.sent.append((record, partition_id))
        return self.ok


class CollectingRecorder(EventWriter):
    """An EventWriter whose rows land in a list."""

    def __init__(self) -> None:
        super().__init__(RecorderConfig(), ws_min_duration_ms=500, log_min_duration_ms=500)
        self.rows: list[dict] = []

    def _record(self, event: dict, *, skip_ws: bool = False, skip_db: bool = False) -> None:
        self.rows.append(event)

    def of(self, event_type: str) -> list[dict]:
        return [row for row in self.rows if row['event'] == event_type]


def policy(
    on_failure: str = 'dlq', max_retries: int | str = 2, depends_on: tuple[str, ...] = (), depends_on_wait: float = 0.0
) -> SinkPolicy:
    return DEFAULT_SINK_POLICY.model_copy(
        update={
            'on_failure': on_failure,
            'max_retries': max_retries,
            'depends_on': depends_on,
            'depends_on_wait': depends_on_wait,
        }
    )


def source_message(offset: int = 10, headers: list[tuple[str, bytes | None]] | None = None) -> SourceMessage:
    return SourceMessage(
        topic='orders',
        partition=3,
        offset=offset,
        key=f'key-{offset}'.encode(),
        value=f'value-{offset}'.encode(),
        timestamp=1_700_000_000_000 + offset,
        headers=headers or [],
    )


def message_context(*offsets: int) -> MessageContext:
    messages = [source_message(offset) for offset in offsets or (10,)]
    return MessageContext(source_messages=messages, states=[MessageDLQState() for _ in messages])


def manager_with(*sinks: tuple[FakeSink, SinkPolicy], dlq: RecordingDLQ | None = None) -> SinkManager:
    mgr = SinkManager()
    for sink, sink_policy in sinks:
        mgr.register(sink, policy=sink_policy)
    mgr.attach_runtime(recorder=None, dlq_sink=dlq, dlq_on_send_failure='drop')  # ty: ignore[invalid-argument-type]
    return mgr


async def declared(error: DeliveryError) -> DeliveryAction:
    """The default hook: the sink's declared policy."""
    return error.declared_policy


def both_results() -> CollectResult:
    return CollectResult(kafka=[KafkaPayload(data=Data())], postgres=[PostgresPayload(table='t', data=Data())])


KAFKA = ('kafka', 'out')
POSTGRES = ('postgres', 'main')


# --- The dependency graph ---


async def test_groups_without_dependencies_run_in_parallel():
    started = {'kafka': asyncio.Event(), 'postgres': asyncio.Event()}

    class MeetingSink(FakeSink):
        async def deliver(self, payloads: list[BaseModel]) -> None:
            started[self.sink_type].set()
            other = 'postgres' if self.sink_type == 'kafka' else 'kafka'
            # Each group waits for the other to have started: run one after
            # the other, they would never meet.
            await asyncio.wait_for(started[other].wait(), timeout=2)
            await super().deliver(payloads)

    mgr = manager_with((MeetingSink('out', 'kafka'), policy()), (MeetingSink('main', 'postgres'), policy()))

    outcomes = await mgr.deliver_all(both_results(), declared, 0, message_context=message_context())

    assert outcomes == {KAFKA: DeliveryOutcome.DELIVERED, POSTGRES: DeliveryOutcome.DELIVERED}


async def test_dependent_starts_after_its_dependencies_delivered():
    order: list[str] = []

    class OrderedSink(FakeSink):
        async def deliver(self, payloads: list[BaseModel]) -> None:
            order.append(f'{self.sink_type} start')
            await asyncio.sleep(0.01)
            order.append(f'{self.sink_type} end')

    mgr = manager_with(
        (OrderedSink('out', 'kafka'), policy(depends_on=('postgres/main',))),
        (OrderedSink('main', 'postgres'), policy()),
    )

    outcomes = await mgr.deliver_all(both_results(), declared, 0, message_context=message_context())

    assert order == ['postgres start', 'postgres end', 'kafka start', 'kafka end']
    assert set(outcomes.values()) == {DeliveryOutcome.DELIVERED}


async def test_dependency_without_payloads_counts_as_satisfied():
    kafka = FakeSink('out', 'kafka')
    mgr = manager_with((kafka, policy(depends_on=('postgres/main',))), (FakeSink('main', 'postgres'), policy()))

    outcomes = await mgr.deliver_all(
        CollectResult(kafka=[KafkaPayload(data=Data())]), declared, 0, message_context=message_context()
    )

    assert outcomes == {KAFKA: DeliveryOutcome.DELIVERED}
    assert len(kafka.delivered) == 1


async def test_skipped_dependency_counts_as_satisfied():
    kafka = FakeSink('out', 'kafka')
    postgres = FakeSink('main', 'postgres')
    postgres.fail = True
    mgr = manager_with((kafka, policy(depends_on=('postgres/main',))), (postgres, policy()))

    outcomes = await mgr.deliver_all(
        both_results(), AsyncMock(return_value=DeliveryAction.SKIP), 0, message_context=message_context()
    )

    assert outcomes == {KAFKA: DeliveryOutcome.DELIVERED, POSTGRES: DeliveryOutcome.SKIPPED}
    assert len(kafka.delivered) == 1


async def test_dlq_dependency_stops_dependents_with_reason_message_dlq():
    from drakkar.metrics import sink_deliveries_not_started

    kafka = FakeSink('out', 'kafka')
    postgres = FakeSink('main', 'postgres')
    postgres.fail = True
    dlq = RecordingDLQ()
    mgr = manager_with((kafka, policy(depends_on=('postgres/main',))), (postgres, policy()), dlq=dlq)
    recorder = CollectingRecorder()
    mgr.attach_runtime(recorder=recorder, dlq_sink=dlq)  # ty: ignore[invalid-argument-type]
    counter = sink_deliveries_not_started.labels(sink_type='kafka', sink_name='out', reason='message_dlq')
    before = counter._value.get()

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(both_results(), declared, 3, message_context=message_context())

    assert outcomes == {KAFKA: DeliveryOutcome.NOT_STARTED, POSTGRES: DeliveryOutcome.DLQ}
    assert kafka.delivered == []
    assert len(dlq.sent) == 1
    assert counter._value.get() == before + 1
    not_started = [entry for entry in logs if entry['event'] == 'sink_not_started']
    assert [(entry['sink'], entry['reason'], entry['log_level']) for entry in not_started] == [
        ('kafka/out', 'message_dlq', 'debug')
    ]
    assert [json.loads(row['metadata']) for row in recorder.of('sink_not_started')] == [
        {'sink': 'kafka/out', 'reason': 'message_dlq'}
    ]


async def test_window_dependency_failure_stops_dependents_with_reason_dependency_failed():
    from drakkar.metrics import sink_deliveries_not_started

    kafka = FakeSink('out', 'kafka')
    postgres = FakeSink('main', 'postgres')
    postgres.fail = True
    dlq = RecordingDLQ()
    mgr = manager_with((kafka, policy(depends_on=('postgres/main',))), (postgres, policy()), dlq=dlq)
    counter = sink_deliveries_not_started.labels(
        sink_type='kafka', sink_name='out', reason=SinkNotStartedReason.DEPENDENCY_FAILED.value
    )
    before = counter._value.get()

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(both_results(), declared, 0, message_context=MessageContext.window())

    assert outcomes == {KAFKA: DeliveryOutcome.NOT_STARTED, POSTGRES: DeliveryOutcome.FAILED}
    assert kafka.delivered == []
    assert dlq.sent == []
    assert counter._value.get() == before + 1
    not_started = [entry for entry in logs if entry['event'] == 'sink_not_started']
    assert [(entry['sink'], entry['reason']) for entry in not_started] == [('kafka/out', 'dependency_failed')]


async def test_not_started_dependency_passes_its_reason_down_the_chain():
    """A chain of three: the middle sink never starts, so the last one inherits its reason."""
    first = FakeSink('main', 'postgres')
    first.fail = True
    middle = FakeSink('out', 'kafka')
    last = FakeSink('cache', 'redis')
    mgr = manager_with(
        (first, policy()),
        (middle, policy(depends_on=('postgres/main',))),
        (last, policy(depends_on=('kafka/out',))),
    )
    result = CollectResult(
        kafka=[KafkaPayload(data=Data())],
        postgres=[PostgresPayload(table='t', data=Data())],
        redis=[RedisPayload(key='k', data=Data())],
    )
    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(result, declared, 0, message_context=MessageContext.window())

    assert outcomes[('redis', 'cache')] == DeliveryOutcome.NOT_STARTED
    reasons = {entry['sink']: entry['reason'] for entry in logs if entry['event'] == 'sink_not_started'}
    assert reasons == {'kafka/out': 'dependency_failed', 'redis/cache': 'dependency_failed'}


async def test_dependency_that_raises_still_releases_its_dependents():
    """A dependency that stalls (raises) settles as failed: its dependent does not wait for ever."""
    from drakkar.models import SinkDeliveryFailedError

    kafka = FakeSink('out', 'kafka')
    postgres = FakeSink('main', 'postgres')
    postgres.fail = True
    mgr = manager_with((kafka, policy(depends_on=('postgres/main',))), (postgres, policy(max_retries=0)))
    mgr.attach_runtime(recorder=None, dlq_sink=RecordingDLQ(ok=False), dlq_on_send_failure='stall')  # ty: ignore[invalid-argument-type]

    with capture_logs() as logs, pytest.raises(SinkDeliveryFailedError):
        await asyncio.wait_for(mgr.deliver_all(both_results(), declared, 0, message_context=message_context()), 2)

    assert kafka.delivered == []
    assert [entry['reason'] for entry in logs if entry['event'] == 'sink_not_started'] == ['dependency_failed']


async def test_group_gate_runs_before_each_group_and_its_raise_ends_the_call():
    """The gate is awaited once per group, after its dependencies settled; what it raises comes out of the call."""
    kafka = FakeSink('out', 'kafka')
    postgres = FakeSink('main', 'postgres')
    mgr = manager_with((kafka, policy(depends_on=('postgres/main',))), (postgres, policy()))
    gated: list[tuple[str, str]] = []

    async def gate(key: tuple[str, str]) -> None:
        gated.append(key)
        if key == KAFKA:
            raise asyncio.CancelledError('stop before kafka')

    with capture_logs() as logs, pytest.raises(asyncio.CancelledError):
        await mgr.deliver_all(both_results(), declared, -1, message_context=message_context(), before_group_start=gate)

    assert gated == [POSTGRES, KAFKA]
    assert (len(postgres.delivered), kafka.delivered) == (1, [])
    assert [entry for entry in logs if entry['event'] == 'sink_not_started'] == []


async def test_group_gate_runs_before_a_not_started_note():
    """A gate that raises keeps a dependent of a failed dependency from being counted as not started."""
    kafka = FakeSink('out', 'kafka')
    postgres = FakeSink('main', 'postgres')
    postgres.fail = True
    mgr = manager_with((kafka, policy(depends_on=('postgres/main',))), (postgres, policy(on_failure='dlq')))

    async def gate(key: tuple[str, str]) -> None:
        if key == KAFKA:
            raise asyncio.CancelledError('stop')

    with capture_logs() as logs, pytest.raises(asyncio.CancelledError):
        await mgr.deliver_all(
            both_results(), declared, 0, message_context=MessageContext.window(), before_group_start=gate
        )

    assert [entry for entry in logs if entry['event'] == 'sink_not_started'] == []


# --- The wait after the dependencies (depends_on_wait) ---


class TimelineSink(FakeSink):
    """A sink that writes the start and the end of each delivery into a shared timeline."""

    def __init__(self, name: str, sink_type: str, timeline: list[str]) -> None:
        super().__init__(name, sink_type)
        self._timeline = timeline

    async def deliver(self, payloads: list[BaseModel]) -> None:
        self._timeline.append(f'{self.sink_type} start')
        await super().deliver(payloads)
        self._timeline.append(f'{self.sink_type} end')


@pytest.fixture
def timeline(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The order of deliveries and waits; a wait is written as ``wait <seconds>`` and takes no time."""
    events: list[str] = []
    real_sleep = asyncio.sleep

    async def recorded_sleep(seconds: float, *args, **kwargs) -> None:
        # Only a real wait is an event; ``sleep(0)`` is a loop turn of the code under test.
        if seconds > 0:
            events.append(f'wait {seconds}')
        await real_sleep(0)

    monkeypatch.setattr(manager_module.asyncio, 'sleep', recorded_sleep)
    return events


def waiting_manager(
    timeline: list[str], wait: float = 0.5, **manager_kwargs
) -> tuple[SinkManager, TimelineSink, TimelineSink]:
    """A kafka sink that depends on a postgres sink and waits ``wait`` seconds after it."""
    kafka = TimelineSink('out', 'kafka', timeline)
    postgres = TimelineSink('main', 'postgres', timeline)
    mgr = manager_with(
        (kafka, policy(depends_on=('postgres/main',), depends_on_wait=wait)), (postgres, policy()), **manager_kwargs
    )
    return mgr, kafka, postgres


async def test_dependent_waits_after_a_delivered_dependency_before_it_starts(timeline):
    mgr, _, _ = waiting_manager(timeline)

    outcomes = await mgr.deliver_all(both_results(), declared, 0, message_context=message_context())

    assert timeline == ['postgres start', 'postgres end', 'wait 0.5', 'kafka start', 'kafka end']
    assert set(outcomes.values()) == {DeliveryOutcome.DELIVERED}


async def test_no_wait_when_depends_on_wait_is_zero(timeline):
    mgr, _, _ = waiting_manager(timeline, wait=0.0)

    await mgr.deliver_all(both_results(), declared, 0, message_context=message_context())

    assert timeline == ['postgres start', 'postgres end', 'kafka start', 'kafka end']


async def test_no_wait_when_the_dependency_has_no_payloads_in_the_result(timeline):
    mgr, _, _ = waiting_manager(timeline)

    await mgr.deliver_all(
        CollectResult(kafka=[KafkaPayload(data=Data())]), declared, 0, message_context=message_context()
    )

    # Nothing was written by a dependency, so there is nothing to wait for.
    assert timeline == ['kafka start', 'kafka end']


async def test_no_wait_when_the_dependency_was_skipped(timeline):
    mgr, _, postgres = waiting_manager(timeline)
    postgres.fail = True

    outcomes = await mgr.deliver_all(
        both_results(), AsyncMock(return_value=DeliveryAction.SKIP), 0, message_context=message_context()
    )

    assert outcomes == {KAFKA: DeliveryOutcome.DELIVERED, POSTGRES: DeliveryOutcome.SKIPPED}
    assert [event for event in timeline if event.startswith('wait')] == []


async def test_no_wait_when_the_dependency_ended_the_message_on_the_dlq(timeline):
    mgr, kafka, postgres = waiting_manager(timeline, dlq=RecordingDLQ())
    postgres.fail = True

    outcomes = await mgr.deliver_all(both_results(), declared, 0, message_context=message_context())

    assert outcomes == {KAFKA: DeliveryOutcome.NOT_STARTED, POSTGRES: DeliveryOutcome.DLQ}
    assert kafka.delivered == []
    assert [event for event in timeline if event.startswith('wait')] == []


async def test_one_wait_after_the_last_of_several_dependencies(timeline):
    kafka = TimelineSink('out', 'kafka', timeline)
    postgres = TimelineSink('main', 'postgres', timeline)
    redis = TimelineSink('cache', 'redis', timeline)
    mgr = manager_with(
        (kafka, policy(depends_on=('postgres/main', 'redis/cache'), depends_on_wait=2.0)),
        (postgres, policy()),
        (redis, policy()),
    )
    result = CollectResult(
        kafka=[KafkaPayload(data=Data())],
        postgres=[PostgresPayload(table='t', data=Data())],
        redis=[RedisPayload(key='k', data=Data())],
    )

    await mgr.deliver_all(result, declared, 0, message_context=message_context())

    assert timeline.count('wait 2.0') == 1
    # Both dependencies ended before the wait, and the dependent started after it.
    wait_at = timeline.index('wait 2.0')
    assert {'postgres end', 'redis end'} <= set(timeline[:wait_at])
    assert timeline[wait_at + 1 :] == ['kafka start', 'kafka end']


async def test_wait_when_one_dependency_delivered_and_another_was_skipped(timeline):
    kafka = TimelineSink('out', 'kafka', timeline)
    postgres = TimelineSink('main', 'postgres', timeline)
    redis = TimelineSink('cache', 'redis', timeline)
    redis.fail = True
    mgr = manager_with(
        (kafka, policy(depends_on=('redis/cache', 'postgres/main'), depends_on_wait=2.0)),
        (postgres, policy()),
        (redis, policy(on_failure='skip', max_retries=0)),
    )
    result = CollectResult(
        kafka=[KafkaPayload(data=Data())],
        postgres=[PostgresPayload(table='t', data=Data())],
        redis=[RedisPayload(key='k', data=Data())],
    )

    outcomes = await mgr.deliver_all(result, declared, 0, message_context=message_context())

    assert outcomes[('redis', 'cache')] is DeliveryOutcome.SKIPPED
    assert timeline.count('wait 2.0') == 1
    assert timeline[-2:] == ['kafka start', 'kafka end']


async def test_the_wait_runs_once_and_not_before_a_retry_of_the_dependent(timeline):
    mgr, kafka, _ = waiting_manager(timeline)
    attempts = 0
    deliver = kafka.deliver

    async def fails_once(payloads: list[BaseModel]) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError('kafka is down')
        await deliver(payloads)

    kafka.deliver = fails_once  # ty: ignore[invalid-assignment]

    outcomes = await mgr.deliver_all(
        both_results(), AsyncMock(return_value=DeliveryAction.RETRY), 0, message_context=message_context()
    )

    assert attempts == 2
    assert outcomes[KAFKA] is DeliveryOutcome.DELIVERED
    assert timeline.count('wait 0.5') == 1


async def test_no_wait_for_a_message_that_is_on_the_dlq_before_the_wait_would_start(timeline):
    mgr, kafka, postgres = waiting_manager(timeline)
    context = message_context()
    deliver = postgres.deliver

    async def delivers_while_another_group_writes_the_dlq_record(payloads: list[BaseModel]) -> None:
        # A group of the same result with no relation to these two fails and
        # writes the record of the message while the dependency is delivered.
        context.states[0].dlq_written = True
        await deliver(payloads)

    postgres.deliver = delivers_while_another_group_writes_the_dlq_record  # ty: ignore[invalid-assignment]

    outcomes = await mgr.deliver_all(both_results(), declared, 0, message_context=context)

    assert outcomes == {KAFKA: DeliveryOutcome.NOT_STARTED, POSTGRES: DeliveryOutcome.DELIVERED}
    assert kafka.delivered == []
    # The sink will not start, so the result does not sit through the wait.
    assert [event for event in timeline if event.startswith('wait')] == []


async def test_a_message_that_reaches_the_dlq_during_the_wait_is_not_started(monkeypatch):
    kafka = FakeSink('out', 'kafka')
    postgres = FakeSink('main', 'postgres')
    mgr = manager_with((kafka, policy(depends_on=('postgres/main',), depends_on_wait=0.5)), (postgres, policy()))
    context = message_context()
    real_sleep = asyncio.sleep

    async def another_result_writes_the_dlq_record(seconds: float, *args, **kwargs) -> None:
        if seconds > 0:
            # What a failed delivery of another result of the same message does while this one waits.
            context.states[0].dlq_written = True
        await real_sleep(0)

    monkeypatch.setattr(manager_module.asyncio, 'sleep', another_result_writes_the_dlq_record)

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(both_results(), declared, 0, message_context=context)

    assert outcomes == {KAFKA: DeliveryOutcome.NOT_STARTED, POSTGRES: DeliveryOutcome.DELIVERED}
    assert kafka.delivered == []
    assert [(entry['sink'], entry['reason']) for entry in logs if entry['event'] == 'sink_not_started'] == [
        ('kafka/out', 'message_dlq')
    ]


async def test_a_cancelled_caller_ends_the_wait_and_the_dependent_does_not_start():
    kafka = FakeSink('out', 'kafka')
    postgres = FakeSink('main', 'postgres')
    mgr = manager_with((kafka, policy(depends_on=('postgres/main',), depends_on_wait=30.0)), (postgres, policy()))

    # The real clock: the call would wait 30 s; the caller gives up after 50 ms.
    with capture_logs() as logs, pytest.raises(TimeoutError):
        await asyncio.wait_for(
            mgr.deliver_all(both_results(), declared, 0, message_context=message_context()), timeout=0.05
        )

    assert len(postgres.delivered) == 1
    assert kafka.delivered == []
    # A cancelled delivery is not counted as not started.
    assert [entry for entry in logs if entry['event'] == 'sink_not_started'] == []


async def test_the_group_gate_runs_after_the_wait(timeline):
    mgr, _, _ = waiting_manager(timeline)

    async def gate(key: tuple[str, str]) -> None:
        timeline.append(f'gate {key[0]}')

    await mgr.deliver_all(both_results(), declared, -1, message_context=message_context(), before_group_start=gate)

    # The HTTP source checks its request timeout in the gate, so the gate must see the time the wait took.
    assert timeline == [
        'gate postgres',
        'postgres start',
        'postgres end',
        'wait 0.5',
        'gate kafka',
        'kafka start',
        'kafka end',
    ]


def test_message_context_needs_one_state_per_source_message():
    with pytest.raises(ValueError, match='one DLQ state per source message'):
        MessageContext(source_messages=[source_message()], states=[])


def test_message_context_without_messages_is_refused():
    """Only the explicit window form may have no source message: an empty context would hide a lost dlq."""
    with pytest.raises(ValueError, match=r'at least one source message; use MessageContext\.window\(\)'):
        MessageContext(source_messages=[], states=[])

    assert MessageContext.window().source_messages == ()


# --- The hook and the retry budget ---


async def test_hook_sees_attempt_and_retries_left():
    sink = FakeSink('out', 'kafka')
    sink.fail = True
    seen: list[tuple[int, int, DeliveryAction]] = []

    async def hook(error: DeliveryError) -> DeliveryAction:
        seen.append((error.attempt, error.retries_left, error.declared_policy))
        return DeliveryAction.RETRY if error.retries_left else DeliveryAction.SKIP

    mgr = manager_with((sink, policy(on_failure='skip', max_retries=2)))

    outcomes = await mgr.deliver_all(
        CollectResult(kafka=[KafkaPayload(data=Data())]), hook, 0, message_context=message_context()
    )

    assert seen == [(1, 2, DeliveryAction.SKIP), (2, 1, DeliveryAction.SKIP), (3, 0, DeliveryAction.SKIP)]
    assert outcomes == {KAFKA: DeliveryOutcome.SKIPPED}


async def test_retry_past_the_budget_applies_the_declared_policy():
    """A hook that answers RETRY for ever: after max_retries the declared policy ends the loop."""
    sink = FakeSink('out', 'kafka')
    sink.fail = True
    dlq = RecordingDLQ()
    hook = AsyncMock(return_value=DeliveryAction.RETRY)
    mgr = manager_with((sink, policy(on_failure='dlq', max_retries=1)), dlq=dlq)

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(
            CollectResult(kafka=[KafkaPayload(data=Data())]), hook, 3, message_context=message_context()
        )

    assert hook.await_count == 2
    assert outcomes == {KAFKA: DeliveryOutcome.DLQ}
    record, partition_id = dlq.sent[0]
    assert (record.attempts, partition_id, record.sink) == (2, 3, 'kafka/out')
    spent = [entry for entry in logs if entry['event'] == 'sink_retry_budget_spent']
    assert len(spent) == 1
    assert spent[0]['log_level'] == 'warning'
    assert spent[0]['on_failure'] == 'dlq'


# --- Unlimited retries ---


class RecoveringSink(FakeSink):
    """A sink whose first ``failures`` deliveries raise."""

    def __init__(self, name: str, sink_type: str, failures: int) -> None:
        super().__init__(name, sink_type)
        self.failures_left = failures
        self.attempts = 0

    async def deliver(self, payloads: list[BaseModel]) -> None:
        self.attempts += 1
        if self.failures_left > 0:
            self.failures_left -= 1
            raise RuntimeError(f'{self.sink_type} is down')
        self.delivered.append(payloads)


class GatedSink(FakeSink):
    """A sink that is down until ``up`` is set; it keeps the ``value`` of every payload it was asked to deliver."""

    def __init__(self, name: str, sink_type: str) -> None:
        super().__init__(name, sink_type)
        self.up = False
        self.attempted: list[int] = []

    async def deliver(self, payloads: list[BaseModel]) -> None:
        self.attempted.extend(payload.data.value for payload in payloads)  # ty: ignore[unresolved-attribute]
        if not self.up:
            raise RuntimeError(f'{self.sink_type} is down')
        self.delivered.append(payloads)


class CountingIntake:
    """The manager's intake hold: counts the holds that are open and every ``hold`` call."""

    def __init__(self) -> None:
        self.open = 0
        self.hold_calls = 0

    def hold(self) -> None:
        self.open += 1
        self.hold_calls += 1

    def unhold(self) -> None:
        self.open -= 1


@pytest.fixture
def no_retry_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unlimited retries with no wait between attempts, for the tests that do not look at the wait."""
    monkeypatch.setattr(manager_module, 'UNLIMITED_RETRY_MIN_WAIT_SECONDS', 0.0)


@pytest.fixture
def retry_waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Every real wait the code under test asks for, in seconds; the wait itself is one loop turn."""
    waits: list[float] = []
    real_sleep = asyncio.sleep

    async def recorded_sleep(seconds: float, *args, **kwargs) -> None:
        if seconds > 0:
            waits.append(seconds)
        await real_sleep(0)

    monkeypatch.setattr(manager_module.asyncio, 'sleep', recorded_sleep)
    return waits


def one_kafka_payload(value: int = 1) -> CollectResult:
    return CollectResult(kafka=[KafkaPayload(data=Data(value=value))])


async def always_retry(error: DeliveryError) -> DeliveryAction:
    return DeliveryAction.RETRY


async def loop_turns(count: int = 30) -> None:
    """Give every waiting task ``count`` turns of the event loop."""
    for _ in range(count):
        await asyncio.sleep(0)


async def until(condition, turns: int = 2000) -> None:
    """Turn the event loop until ``condition()`` is true; fail when it does not come."""
    for _ in range(turns):
        if condition():
            return
        await asyncio.sleep(0)
    raise AssertionError('the condition did not come')


def unlimited_manager(sink: FakeSink, on_failure: str = 'dlq', dlq: RecordingDLQ | None = None):
    """A manager with one sink whose retries are unlimited, and the intake it holds."""
    intake = CountingIntake()
    mgr = manager_with((sink, policy(on_failure=on_failure, max_retries='unlimited')), dlq=dlq)
    mgr.attach_intake(intake)
    return mgr, intake


def start_delivery(mgr: SinkManager, hook, value: int) -> asyncio.Task:
    return asyncio.create_task(
        mgr.deliver_all(one_kafka_payload(value), hook, 0, message_context=message_context(value))
    )


@pytest.mark.parametrize(
    ('retries_left', 'expected'), [(2, True), (1, True), (0, False), (UNLIMITED_RETRIES_LEFT, True)]
)
def test_delivery_error_can_retry(retries_left, expected):
    error = DeliveryError(sink_name='out', sink_type='kafka', error='boom', retries_left=retries_left)

    assert error.can_retry is expected


async def test_unlimited_retries_run_past_the_largest_budget_until_the_sink_recovers(no_retry_wait):
    sink = RecoveringSink('out', 'kafka', failures=25)
    dlq = RecordingDLQ()
    seen: list[tuple[int, int, bool]] = []

    async def hook_written_for_a_budget(error: DeliveryError) -> DeliveryAction:
        seen.append((error.attempt, error.retries_left, error.can_retry))
        return DeliveryAction.RETRY if error.retries_left > 0 else DeliveryAction.DLQ

    mgr, _ = unlimited_manager(sink, dlq=dlq)

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(
            one_kafka_payload(), hook_written_for_a_budget, 0, message_context=message_context()
        )

    assert outcomes == {KAFKA: DeliveryOutcome.DELIVERED}
    assert sink.attempts == 26
    assert seen == [(attempt, UNLIMITED_RETRIES_LEFT, True) for attempt in range(1, 26)]
    assert dlq.sent == []
    assert not [entry for entry in logs if entry['event'] == 'sink_retry_budget_spent']


@pytest.mark.parametrize(
    ('answer', 'expected'),
    [(DeliveryAction.SKIP, DeliveryOutcome.SKIPPED), (DeliveryAction.DLQ, DeliveryOutcome.DLQ)],
)
async def test_unlimited_retries_end_when_the_hook_returns_another_action(no_retry_wait, answer, expected):
    sink = FakeSink('out', 'kafka')
    sink.fail = True
    dlq = RecordingDLQ()

    async def hook(error: DeliveryError) -> DeliveryAction:
        return DeliveryAction.RETRY if error.attempt < 3 else answer

    mgr, _ = unlimited_manager(sink, dlq=dlq)

    outcomes = await mgr.deliver_all(one_kafka_payload(), hook, 0, message_context=message_context())

    assert outcomes == {KAFKA: expected}
    assert [record.attempts for record, _ in dlq.sent] == ([3] if answer is DeliveryAction.DLQ else [])


async def test_unlimited_retries_a_raising_hook_applies_the_declared_policy(no_retry_wait):
    sink = FakeSink('out', 'kafka')
    sink.fail = True

    async def hook(error: DeliveryError) -> DeliveryAction:
        if error.attempt < 2:
            return DeliveryAction.RETRY
        raise ValueError('handler bug')

    mgr, intake = unlimited_manager(sink, on_failure='skip')

    outcomes = await mgr.deliver_all(one_kafka_payload(), hook, 0, message_context=message_context())

    assert outcomes == {KAFKA: DeliveryOutcome.SKIPPED}
    assert (mgr.sinks_down, intake.open) == ([], 0)


async def test_unlimited_retry_waits_the_minimum_after_a_hook_that_answers_at_once(retry_waits):
    sink = RecoveringSink('out', 'kafka', failures=3)
    mgr, _ = unlimited_manager(sink)

    await mgr.deliver_all(one_kafka_payload(), always_retry, 0, message_context=message_context())

    assert len(retry_waits) == 3
    assert all(0.9 < wait <= manager_module.UNLIMITED_RETRY_MIN_WAIT_SECONDS for wait in retry_waits)


async def test_unlimited_retry_adds_no_wait_after_a_hook_that_waited_longer(retry_waits, monkeypatch):
    monkeypatch.setattr(manager_module, 'UNLIMITED_RETRY_MIN_WAIT_SECONDS', 0.01)
    sink = RecoveringSink('out', 'kafka', failures=2)

    async def slow_hook(error: DeliveryError) -> DeliveryAction:
        # The hook's own backoff. A thread wait, so the patched asyncio.sleep does not record it.
        await asyncio.to_thread(time.sleep, 0.03)
        return DeliveryAction.RETRY

    mgr, _ = unlimited_manager(sink)

    outcomes = await mgr.deliver_all(one_kafka_payload(), slow_hook, 0, message_context=message_context())

    assert outcomes == {KAFKA: DeliveryOutcome.DELIVERED}
    assert retry_waits == []


async def test_an_unlimited_retry_always_gives_the_event_loop_a_turn(no_retry_wait):
    """With no wait left, a sink that fails at once and a hook that answers at once must not starve the loop."""
    sink = FakeSink('out', 'kafka')
    sink.fail = True
    mgr, _ = unlimited_manager(sink)

    delivery = start_delivery(mgr, always_retry, 1)
    await loop_turns()
    delivery.cancel()

    with pytest.raises(asyncio.CancelledError):
        await delivery


async def test_a_retry_with_a_budget_does_not_wait(retry_waits):
    sink = RecoveringSink('out', 'kafka', failures=2)
    mgr = manager_with((sink, policy(max_retries=2)))

    outcomes = await mgr.deliver_all(one_kafka_payload(), always_retry, 0, message_context=message_context())

    assert outcomes == {KAFKA: DeliveryOutcome.DELIVERED}
    assert retry_waits == []


async def test_unlimited_retries_do_not_use_the_circuit_breaker(no_retry_wait):
    """Failures that the hook ends never open the circuit, so the next message still gets its attempt."""
    sink = RecoveringSink('out', 'kafka', failures=4)
    dlq = RecordingDLQ()
    hook = AsyncMock(return_value=DeliveryAction.DLQ)
    unlimited = policy(max_retries='unlimited').model_copy(update={'breaker_failures': 1})
    mgr = manager_with((sink, unlimited), dlq=dlq)

    outcomes = [
        await mgr.deliver_all(one_kafka_payload(), hook, 0, message_context=message_context(offset))
        for offset in range(5)
    ]

    assert outcomes == [{KAFKA: DeliveryOutcome.DLQ}] * 4 + [{KAFKA: DeliveryOutcome.DELIVERED}]
    assert sink.attempts == 5
    assert hook.await_count == 4
    assert sink.circuit_state == 'closed'
    assert [record.error for record, _ in dlq.sent] == ['kafka is down'] * 4


async def test_unlimited_retries_do_not_ask_the_circuit_gate():
    """A gate that would refuse every delivery is not asked for a sink with unlimited retries."""
    sink = FakeSink('out', 'kafka')
    sink.should_skip_delivery = lambda: True  # ty: ignore[invalid-assignment]
    mgr, _ = unlimited_manager(sink)

    outcomes = await mgr.deliver_all(one_kafka_payload(), always_retry, 0, message_context=message_context())

    assert outcomes == {KAFKA: DeliveryOutcome.DELIVERED}


async def test_a_budget_with_the_same_failures_opens_the_circuit(no_retry_wait):
    """The twin of the breaker test above with a number of retries: the second message gets no attempt."""
    sink = RecoveringSink('out', 'kafka', failures=4)
    dlq = RecordingDLQ()
    hook = AsyncMock(return_value=DeliveryAction.DLQ)
    bounded = policy(max_retries=2).model_copy(update={'breaker_failures': 1})
    mgr = manager_with((sink, bounded), dlq=dlq)

    for offset in range(2):
        await mgr.deliver_all(one_kafka_payload(), hook, 0, message_context=message_context(offset))

    assert sink.attempts == 1
    assert [record.error for record, _ in dlq.sent] == ['kafka is down', CIRCUIT_OPEN_ERROR]


# --- Unlimited retries: one delivery retries, the others wait in line, the worker takes no new work ---


async def test_while_a_sink_is_down_one_delivery_retries_and_the_others_wait_without_an_attempt(no_retry_wait):
    sink = GatedSink('out', 'kafka')
    mgr, intake = unlimited_manager(sink)
    asked: list[int] = []

    async def hook(error: DeliveryError) -> DeliveryAction:
        asked.append(error.payloads[0].data.value)  # ty: ignore[unresolved-attribute]
        return DeliveryAction.RETRY

    first = start_delivery(mgr, hook, 1)
    await until(lambda: mgr.sinks_down == ['kafka/out'])
    later = [start_delivery(mgr, hook, value) for value in (2, 3)]
    await loop_turns()

    assert set(sink.attempted) == {1}
    assert set(asked) == {1}
    assert (intake.open, intake.hold_calls) == (1, 1)

    sink.up = True
    outcomes = await asyncio.gather(first, *later)

    assert outcomes == [{KAFKA: DeliveryOutcome.DELIVERED}] * 3
    assert (sink.attempted.count(2), sink.attempted.count(3)) == (1, 1)
    assert set(asked) == {1}
    assert (mgr.sinks_down, intake.open, intake.hold_calls) == ([], 0, 1)


async def test_deliveries_that_fail_together_ask_the_hook_once_each_then_only_one_retries(no_retry_wait):
    sink = GatedSink('out', 'kafka')
    mgr, intake = unlimited_manager(sink)
    asked: list[int] = []
    all_in_flight = asyncio.Event()
    fail = sink.deliver

    async def fail_when_all_are_in_flight(payloads: list[BaseModel]) -> None:
        # The first three attempts are in flight together, as at the start of a real outage.
        if not all_in_flight.is_set():
            await all_in_flight.wait()
        await fail(payloads)

    sink.deliver = fail_when_all_are_in_flight  # ty: ignore[invalid-assignment]

    async def hook(error: DeliveryError) -> DeliveryAction:
        asked.append(error.payloads[0].data.value)  # ty: ignore[unresolved-attribute]
        return DeliveryAction.RETRY

    deliveries = [start_delivery(mgr, hook, value) for value in (1, 2, 3)]
    await loop_turns()
    all_in_flight.set()
    await until(lambda: mgr.sinks_down == ['kafka/out'] and len(set(asked)) == 3)
    await loop_turns()

    # Each delivery made its own first attempt; after that only the one in the lane goes on.
    waiting = [value for value in (1, 2, 3) if sink.attempted.count(value) == 1]
    assert len(waiting) == 2
    assert all(asked.count(value) == 1 for value in waiting)
    assert (intake.open, intake.hold_calls) == (1, 1)

    sink.up = True
    outcomes = await asyncio.gather(*deliveries)

    assert outcomes == [{KAFKA: DeliveryOutcome.DELIVERED}] * 3
    # A delivery that waited tries once more, at once, when the sink is up again.
    assert all(sink.attempted.count(value) == 2 for value in waiting)
    assert (mgr.sinks_down, intake.open) == ([], 0)


async def test_when_the_retrying_delivery_gives_up_the_next_in_line_takes_over_and_the_sink_stays_down(no_retry_wait):
    sink = GatedSink('out', 'kafka')
    mgr, intake = unlimited_manager(sink, on_failure='skip')
    give_up_on: set[int] = set()

    async def hook(error: DeliveryError) -> DeliveryAction:
        value = error.payloads[0].data.value  # ty: ignore[unresolved-attribute]
        return DeliveryAction.SKIP if value in give_up_on else DeliveryAction.RETRY

    first = start_delivery(mgr, hook, 1)
    await until(lambda: mgr.sinks_down == ['kafka/out'])
    second = start_delivery(mgr, hook, 2)
    await loop_turns()
    assert 2 not in sink.attempted

    give_up_on.add(1)
    assert await first == {KAFKA: DeliveryOutcome.SKIPPED}
    await until(lambda: 2 in sink.attempted)

    assert (mgr.sinks_down, intake.open, intake.hold_calls) == (['kafka/out'], 1, 1)

    sink.up = True
    assert await second == {KAFKA: DeliveryOutcome.DELIVERED}
    assert (mgr.sinks_down, intake.open) == ([], 0)


async def test_when_the_retrying_delivery_gives_up_with_nobody_in_line_the_sink_is_not_marked_down(no_retry_wait):
    sink = FakeSink('out', 'kafka')
    sink.fail = True
    dlq = RecordingDLQ()

    async def hook(error: DeliveryError) -> DeliveryAction:
        return DeliveryAction.RETRY if error.attempt < 3 else DeliveryAction.DLQ

    mgr, intake = unlimited_manager(sink, dlq=dlq)

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(one_kafka_payload(), hook, 0, message_context=message_context())

    assert outcomes == {KAFKA: DeliveryOutcome.DLQ}
    assert (mgr.sinks_down, intake.open, intake.hold_calls) == ([], 0, 1)
    started = [entry for entry in logs if entry['event'] == 'sink_outage_started']
    ended = [entry for entry in logs if entry['event'] == 'sink_outage_ended']
    assert [(entry['log_level'], entry['sink'], entry['error']) for entry in started] == [
        ('warning', 'kafka/out', 'kafka is down')
    ]
    assert [(entry['log_level'], entry['sink'], entry['reason']) for entry in ended] == [
        ('info', 'kafka/out', 'no_delivery_waiting')
    ]


async def test_a_recovered_sink_logs_the_end_of_its_outage_once(no_retry_wait):
    sink = RecoveringSink('out', 'kafka', failures=3)
    mgr, intake = unlimited_manager(sink)

    with capture_logs() as logs:
        await mgr.deliver_all(one_kafka_payload(), always_retry, 0, message_context=message_context())

    assert len([entry for entry in logs if entry['event'] == 'sink_outage_started']) == 1
    [ended] = [entry for entry in logs if entry['event'] == 'sink_outage_ended']
    assert ended['reason'] == 'delivered'
    assert ended['seconds'] >= 0
    assert (intake.open, intake.hold_calls) == (0, 1)


async def test_cancelled_deliveries_leave_no_sink_marked_down_and_no_hold_open():
    """A stop cancels the delivery that retries and the ones in line: the intake must not stay held."""
    sink = GatedSink('out', 'kafka')
    dlq = RecordingDLQ()
    mgr, intake = unlimited_manager(sink, dlq=dlq)
    hook = AsyncMock(return_value=DeliveryAction.RETRY)

    first = start_delivery(mgr, hook, 1)
    # The first attempt fails at once; the delivery then waits a second for its next attempt.
    await until(lambda: mgr.sinks_down == ['kafka/out'])
    later = [start_delivery(mgr, hook, value) for value in (2, 3)]
    await loop_turns()
    assert intake.open == 1

    for delivery in (first, *later):
        delivery.cancel()
    results = await asyncio.gather(first, *later, return_exceptions=True)

    assert all(isinstance(result, asyncio.CancelledError) for result in results)
    assert hook.await_count == 1
    assert dlq.sent == []
    assert (mgr.sinks_down, intake.open) == ([], 0)


async def test_a_cancelled_delivery_in_line_does_not_end_the_outage(no_retry_wait):
    sink = GatedSink('out', 'kafka')
    mgr, intake = unlimited_manager(sink)

    first = start_delivery(mgr, always_retry, 1)
    await until(lambda: mgr.sinks_down == ['kafka/out'])
    second = start_delivery(mgr, always_retry, 2)
    await loop_turns()

    second.cancel()
    with pytest.raises(asyncio.CancelledError):
        await second
    await loop_turns()

    assert (mgr.sinks_down, intake.open) == (['kafka/out'], 1)

    sink.up = True
    assert await first == {KAFKA: DeliveryOutcome.DELIVERED}
    assert (mgr.sinks_down, intake.open) == ([], 0)


async def test_a_sink_with_a_number_of_retries_never_holds_the_intake(no_retry_wait):
    sink = RecoveringSink('out', 'kafka', failures=2)
    intake = CountingIntake()
    mgr = manager_with((sink, policy(max_retries=2)))
    mgr.attach_intake(intake)

    await mgr.deliver_all(one_kafka_payload(), always_retry, 0, message_context=message_context())

    assert (mgr.sinks_down, intake.hold_calls) == ([], 0)


class ScriptedSink(FakeSink):
    """A sink whose every attempt waits for its outcome: the test feeds ``True`` (delivered) or ``False`` (failed)."""

    def __init__(self, name: str, sink_type: str) -> None:
        super().__init__(name, sink_type)
        self.outcomes: dict[int, asyncio.Queue[bool]] = {}
        self.attempted: list[int] = []

    def feed(self, value: int, delivered: bool) -> None:
        self.outcomes.setdefault(value, asyncio.Queue()).put_nowait(delivered)

    async def deliver(self, payloads: list[BaseModel]) -> None:
        value = payloads[0].data.value  # ty: ignore[unresolved-attribute]
        self.attempted.append(value)
        if not await self.outcomes.setdefault(value, asyncio.Queue()).get():
            raise RuntimeError(f'{self.sink_type} is down')
        self.delivered.append(payloads)


async def test_a_delivery_in_line_stays_in_the_lane_when_the_sink_recovered_and_went_down_again(no_retry_wait):
    """A success from outside the lane, then a new failure of the delivery in the lane, then that delivery leaves.

    The delivery in line must take the lane over. If it left the line
    instead, it would retry outside the lane, and when it ended nobody would
    mark the sink up: the worker would hold its intake for ever.
    """
    sink = ScriptedSink('out', 'kafka')
    dlq = RecordingDLQ()
    mgr, intake = unlimited_manager(sink, dlq=dlq)

    async def hook(error: DeliveryError) -> DeliveryAction:
        value = error.payloads[0].data.value  # ty: ignore[unresolved-attribute]
        return DeliveryAction.DLQ if value == 3 else DeliveryAction.RETRY

    in_flight_before_the_outage = start_delivery(mgr, hook, 2)
    await until(lambda: 2 in sink.attempted)
    in_the_lane = start_delivery(mgr, hook, 1)
    sink.feed(1, False)
    await until(lambda: mgr.sinks_down == ['kafka/out'])
    in_line = start_delivery(mgr, hook, 3)
    await loop_turns()
    assert 3 not in sink.attempted

    sink.feed(2, True)
    assert await in_flight_before_the_outage == {KAFKA: DeliveryOutcome.DELIVERED}
    assert (mgr.sinks_down, intake.open) == ([], 0)

    sink.feed(1, False)
    await until(lambda: mgr.sinks_down == ['kafka/out'])
    in_the_lane.cancel()
    with pytest.raises(asyncio.CancelledError):
        await in_the_lane

    # The delivery in line is now the one that retries, inside the lane.
    await until(lambda: 3 in sink.attempted)
    assert (mgr.sinks_down, intake.open) == (['kafka/out'], 1)

    sink.feed(3, False)
    assert await in_line == {KAFKA: DeliveryOutcome.DLQ}
    assert (mgr.sinks_down, intake.open) == ([], 0)


async def test_two_sinks_that_are_down_hold_the_intake_once_each(no_retry_wait):
    kafka = GatedSink('out', 'kafka')
    postgres = GatedSink('main', 'postgres')
    intake = CountingIntake()
    mgr = manager_with((kafka, policy(max_retries='unlimited')), (postgres, policy(max_retries='unlimited')))
    mgr.attach_intake(intake)
    result = CollectResult(
        kafka=[KafkaPayload(data=Data(value=1))], postgres=[PostgresPayload(table='t', data=Data(value=1))]
    )

    delivery = asyncio.create_task(mgr.deliver_all(result, always_retry, 0, message_context=message_context()))
    await until(lambda: mgr.sinks_down == ['kafka/out', 'postgres/main'])
    assert intake.open == 2

    kafka.up = True
    await until(lambda: mgr.sinks_down == ['postgres/main'])
    assert intake.open == 1

    postgres.up = True
    assert await delivery == {KAFKA: DeliveryOutcome.DELIVERED, POSTGRES: DeliveryOutcome.DELIVERED}
    assert (mgr.sinks_down, intake.open, intake.hold_calls) == ([], 0, 2)


async def test_the_outage_gauge_is_one_while_the_sink_is_marked_down(no_retry_wait):
    from drakkar.metrics import sink_outage

    sink = GatedSink('gauge_probe', 'kafka')
    mgr, _ = unlimited_manager(sink)
    gauge = sink_outage.labels(sink_type='kafka', sink_name='gauge_probe')
    assert gauge._value.get() == 0

    delivery = start_delivery(mgr, always_retry, 1)
    await until(lambda: mgr.sinks_down == ['kafka/gauge_probe'])
    assert gauge._value.get() == 1

    sink.up = True
    await delivery
    assert gauge._value.get() == 0


async def test_outage_lines_go_out_once_per_sink_per_minute_while_every_outage_holds_the_intake(no_retry_wait):
    """A sink that fails the first attempt of every delivery: three short outages, one pair of lines."""
    sink = FakeSink('out', 'kafka')
    attempts = 0
    deliver = sink.deliver

    async def fails_every_other_attempt(payloads: list[BaseModel]) -> None:
        nonlocal attempts
        attempts += 1
        if attempts % 2:
            raise RuntimeError('kafka is down')
        await deliver(payloads)

    sink.deliver = fails_every_other_attempt  # ty: ignore[invalid-assignment]
    mgr, intake = unlimited_manager(sink)

    with capture_logs() as logs:
        for offset in range(3):
            await mgr.deliver_all(one_kafka_payload(), always_retry, 0, message_context=message_context(offset))

    assert (intake.hold_calls, intake.open) == (3, 0)
    assert [entry['suppressed'] for entry in logs if entry['event'] == 'sink_outage_started'] == [0]
    assert [entry['suppressed'] for entry in logs if entry['event'] == 'sink_outage_ended'] == [0]


async def test_a_delivery_does_not_start_after_its_wait_in_line_when_the_message_reached_the_dlq_meanwhile(
    no_retry_wait,
):
    sink = GatedSink('out', 'kafka')
    mgr, intake = unlimited_manager(sink)
    recorder = CollectingRecorder()
    mgr.attach_runtime(recorder=recorder, dlq_sink=None)
    waiting_context = message_context(2)

    in_the_lane = start_delivery(mgr, always_retry, 1)
    await until(lambda: mgr.sinks_down == ['kafka/out'])
    in_line = asyncio.create_task(
        mgr.deliver_all(one_kafka_payload(2), always_retry, 0, message_context=waiting_context)
    )
    await loop_turns()
    # Another sink of the same message sends it to the DLQ during the outage.
    waiting_context.states[0].dlq_written = True

    sink.up = True
    assert await in_the_lane == {KAFKA: DeliveryOutcome.DELIVERED}
    assert await in_line == {KAFKA: DeliveryOutcome.NOT_STARTED}
    assert 2 not in sink.attempted
    assert [json.loads(row['metadata'])['reason'] for row in recorder.of('sink_not_started')] == ['message_dlq']
    assert (mgr.sinks_down, intake.open) == ([], 0)


# --- Unlimited retries: the message ended meanwhile ---


@pytest.mark.parametrize(
    ('declared_policy', 'ended_by', 'expected'),
    [
        ('dlq', 'dlq_written', DeliveryOutcome.DLQ),
        ('skip', 'dlq_written', DeliveryOutcome.SKIPPED),
        ('dlq', 'dlq_lost', DeliveryOutcome.FAILED),
    ],
)
async def test_unlimited_retry_ends_with_the_declared_policy_when_the_message_ended_meanwhile(
    no_retry_wait, declared_policy, ended_by, expected
):
    sink = FakeSink('out', 'kafka')
    sink.fail = True
    dlq = RecordingDLQ()
    context = message_context()
    attempts: list[int] = []

    async def hook(error: DeliveryError) -> DeliveryAction:
        attempts.append(error.attempt)
        if error.attempt == 3:
            # Another result of the same message ends it while this group retries.
            setattr(context.states[0], ended_by, True)
        return DeliveryAction.RETRY

    mgr, intake = unlimited_manager(sink, on_failure=declared_policy, dlq=dlq)

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(one_kafka_payload(), hook, 0, message_context=context)

    assert attempts == [1, 2, 3]
    assert outcomes == {KAFKA: expected}
    assert dlq.sent == []
    already = [entry for entry in logs if entry['event'] == 'message_already_dlq']
    assert len(already) == (1 if expected is DeliveryOutcome.DLQ else 0)
    assert (mgr.sinks_down, intake.open) == ([], 0)


async def test_unlimited_retry_goes_on_while_one_message_of_the_result_has_not_ended(no_retry_wait):
    """A result of two messages: the DLQ record of one must not give the healthy one a record too."""
    sink = RecoveringSink('out', 'kafka', failures=6)
    dlq = RecordingDLQ()
    context = message_context(10, 11)

    async def hook(error: DeliveryError) -> DeliveryAction:
        if error.attempt == 2:
            context.states[0].dlq_written = True
        return DeliveryAction.RETRY

    mgr, _ = unlimited_manager(sink, dlq=dlq)

    outcomes = await mgr.deliver_all(one_kafka_payload(), hook, 0, message_context=context)

    assert outcomes == {KAFKA: DeliveryOutcome.DELIVERED}
    assert sink.attempts == 7
    assert dlq.sent == []
    assert not context.states[1].dlq_written


async def test_unlimited_retry_ends_when_every_message_of_the_result_has_ended(no_retry_wait):
    sink = FakeSink('out', 'kafka')
    sink.fail = True
    dlq = RecordingDLQ()
    context = message_context(10, 11)
    attempts: list[int] = []

    async def hook(error: DeliveryError) -> DeliveryAction:
        attempts.append(error.attempt)
        if error.attempt >= 2:
            context.states[error.attempt - 2].dlq_written = True
        return DeliveryAction.RETRY

    mgr, _ = unlimited_manager(sink, dlq=dlq)

    outcomes = await mgr.deliver_all(one_kafka_payload(), hook, 0, message_context=context)

    assert attempts == [1, 2, 3]
    assert outcomes == {KAFKA: DeliveryOutcome.DLQ}
    assert dlq.sent == []


async def test_unlimited_retries_of_a_window_result_end_only_by_the_hook(no_retry_wait):
    sink = RecoveringSink('out', 'kafka', failures=12)
    mgr, _ = unlimited_manager(sink)

    outcomes = await mgr.deliver_all(one_kafka_payload(), always_retry, 0, message_context=MessageContext.window())

    assert outcomes == {KAFKA: DeliveryOutcome.DELIVERED}
    assert sink.attempts == 13


# --- Unlimited retries: what is logged, counted and recorded ---


async def test_unlimited_retry_log_goes_out_once_per_sink_per_minute_and_every_retry_is_counted(no_retry_wait):
    from drakkar.metrics import sink_delivery_retries

    sink = RecoveringSink('out', 'kafka', failures=5)
    mgr, _ = unlimited_manager(sink)
    recorder = CollectingRecorder()
    mgr.attach_runtime(recorder=recorder, dlq_sink=None)
    counter = sink_delivery_retries.labels(sink_type='kafka', sink_name='out')
    before = counter._value.get()

    with capture_logs() as logs:
        await mgr.deliver_all(one_kafka_payload(), always_retry, 0, message_context=message_context())

    retries = [entry for entry in logs if entry['event'] == 'sink_delivery_retry']
    assert len(retries) == 1
    assert retries[0]['log_level'] == 'warning'
    assert (retries[0]['attempt'], retries[0]['suppressed']) == (1, 0)
    assert 'retries_left' not in retries[0]
    assert counter._value.get() == before + 5
    rows = [json.loads(row['metadata']) for row in recorder.of('sink_error')]
    assert [(row['attempt'], row['action']) for row in rows] == [(attempt, 'retry') for attempt in range(1, 6)]


async def test_a_retry_with_a_budget_logs_every_retry_with_the_retries_left(no_retry_wait):
    sink = RecoveringSink('out', 'kafka', failures=2)
    mgr = manager_with((sink, policy(max_retries=2)))

    with capture_logs() as logs:
        await mgr.deliver_all(one_kafka_payload(), always_retry, 0, message_context=message_context())

    retries = [entry for entry in logs if entry['event'] == 'sink_delivery_retry']
    assert [(entry['attempt'], entry['retries_left']) for entry in retries] == [(1, 2), (2, 1)]
    assert all('suppressed' not in entry for entry in retries)


@pytest.mark.parametrize('declared_policy', [DeliveryAction.DLQ, DeliveryAction.SKIP])
async def test_default_hook_returns_the_declared_policy(declared_policy):
    error = DeliveryError(sink_name='out', sink_type='kafka', error='boom', declared_policy=declared_policy)

    assert await BaseDrakkarHandler().on_delivery_error(error) == declared_policy


async def test_raising_hook_is_logged_and_applies_the_declared_policy():
    sink = FakeSink('out', 'kafka')
    sink.fail = True

    async def hook(error: DeliveryError) -> DeliveryAction:
        raise ValueError('handler bug')

    mgr = manager_with((sink, policy(on_failure='skip')))

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(
            CollectResult(kafka=[KafkaPayload(data=Data())]), hook, 0, message_context=message_context()
        )

    assert outcomes == {KAFKA: DeliveryOutcome.SKIPPED}
    failed = [entry for entry in logs if entry['event'] == 'delivery_error_hook_failed']
    assert len(failed) == 1
    assert failed[0]['log_level'] == 'error'
    assert failed[0]['sink'] == 'kafka/out'
    assert failed[0]['on_failure'] == 'skip'


async def test_on_failure_skip_counts_and_logs():
    from drakkar.metrics import sink_deliveries_skipped

    sink = FakeSink('out', 'kafka')
    sink.fail = True
    mgr = manager_with((sink, policy(on_failure='skip', max_retries=0)))
    recorder = CollectingRecorder()
    mgr.attach_runtime(recorder=recorder, dlq_sink=None)
    before = sink_deliveries_skipped.labels(sink_type='kafka', sink_name='out')._value.get()

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(
            CollectResult(kafka=[KafkaPayload(data=Data())]), declared, 0, message_context=message_context()
        )

    assert outcomes == {KAFKA: DeliveryOutcome.SKIPPED}
    assert sink_deliveries_skipped.labels(sink_type='kafka', sink_name='out')._value.get() == before + 1
    assert [entry['log_level'] for entry in logs if entry['event'] == 'sink_delivery_skipped'] == ['warning']
    assert [json.loads(row['metadata'])['action'] for row in recorder.of('sink_error')] == ['skip']


async def test_circuit_open_uses_the_declared_policy_without_the_hook():
    kafka = FakeSink('out', 'kafka')
    postgres = FakeSink('main', 'postgres')
    for sink in (kafka, postgres):
        sink.should_skip_delivery = lambda: True  # ty: ignore[invalid-assignment]
    dlq = RecordingDLQ()
    hook = AsyncMock(return_value=DeliveryAction.RETRY)
    mgr = manager_with((kafka, policy(on_failure='dlq')), (postgres, policy(on_failure='skip')), dlq=dlq)

    outcomes = await mgr.deliver_all(both_results(), hook, 0, message_context=message_context())

    hook.assert_not_awaited()
    assert outcomes == {KAFKA: DeliveryOutcome.DLQ, POSTGRES: DeliveryOutcome.SKIPPED}
    assert kafka.delivered == postgres.delivered == []
    [(record, _)] = dlq.sent
    assert (record.error, record.attempts, record.sink) == (CIRCUIT_OPEN_ERROR, 0, 'kafka/out')


# --- The message is done ---


async def test_dlq_writes_one_record_per_source_message_of_a_task():
    kafka = FakeSink('out', 'kafka')
    postgres = FakeSink('main', 'postgres')
    kafka.fail = postgres.fail = True
    dlq = RecordingDLQ()
    mgr = manager_with((kafka, policy(max_retries=0)), (postgres, policy(max_retries=0)), dlq=dlq)
    recorder = CollectingRecorder()
    mgr.attach_runtime(recorder=recorder, dlq_sink=dlq)  # ty: ignore[invalid-argument-type]
    first = source_message(10, headers=[('trace', b'abc'), ('dk-stage', b'old')])
    second = source_message(11)
    states = [MessageDLQState(delivered_sinks={'redis/cache'}), MessageDLQState()]
    context = MessageContext(source_messages=[first, second], states=states)

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(both_results(), declared, 3, message_context=context)

    # Both groups failed at the same moment: one record per source message, not per group.
    assert sorted(record.source_offset for record, _ in dlq.sent) == [10, 11]
    assert all(state.dlq_written for state in states)
    assert sorted(outcomes.values()) == [DeliveryOutcome.DLQ, DeliveryOutcome.DLQ]
    by_offset = {record.source_offset: record for record, _ in dlq.sent}
    record = by_offset[10]
    assert (record.key, record.value, record.source_headers) == (first.key, first.value, first.headers)
    assert (record.stage, record.attempts, record.delivered_sinks) == ('sink', 1, ['redis/cache'])
    assert (record.source_topic, record.source_partition, record.source_timestamp_ms) == (
        'orders',
        3,
        first.timestamp,
    )
    assert record.request_id is None
    assert [entry['event'] for entry in logs].count('message_already_dlq') == 1
    assert [entry['event'] for entry in logs].count('message_dlq') == 2
    assert sorted(row['offset'] for row in recorder.of('message_dlq')) == [10, 11]


async def test_window_result_dlq_acts_as_skip_with_warning():
    from drakkar.metrics import sink_deliveries_skipped

    sink = FakeSink('out', 'kafka')
    sink.fail = True
    dlq = RecordingDLQ()
    mgr = manager_with((sink, policy(on_failure='dlq', max_retries=0)), dlq=dlq)
    before = sink_deliveries_skipped.labels(sink_type='kafka', sink_name='out')._value.get()

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(
            CollectResult(kafka=[KafkaPayload(data=Data())]), declared, 0, message_context=MessageContext.window()
        )

    assert outcomes == {KAFKA: DeliveryOutcome.FAILED}
    assert dlq.sent == []
    assert sink_deliveries_skipped.labels(sink_type='kafka', sink_name='out')._value.get() == before + 1
    warnings = [entry for entry in logs if entry['event'] == 'window_delivery_not_dlq']
    assert [(entry['sink'], entry['log_level']) for entry in warnings] == [('kafka/out', 'warning')]


async def test_message_already_dlq_skips_every_group():
    kafka = FakeSink('out', 'kafka')
    postgres = FakeSink('main', 'postgres')
    hook = AsyncMock()
    mgr = manager_with((kafka, policy()), (postgres, policy()))
    context = message_context()
    context.states[0].dlq_written = True

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(both_results(), hook, 0, message_context=context)

    assert outcomes == {KAFKA: DeliveryOutcome.NOT_STARTED, POSTGRES: DeliveryOutcome.NOT_STARTED}
    assert kafka.delivered == postgres.delivered == []
    hook.assert_not_awaited()
    assert sorted(entry['sink'] for entry in logs if entry['reason'] == 'message_dlq') == ['kafka/out', 'postgres/main']


async def test_delivered_sinks_are_added_to_the_message_state():
    mgr = manager_with((FakeSink('out', 'kafka'), policy()), (FakeSink('main', 'postgres'), policy()))
    context = message_context(10, 11)

    await mgr.deliver_all(both_results(), declared, 0, message_context=context)

    assert [state.delivered_sinks for state in context.states] == [{'kafka/out', 'postgres/main'}] * 2


async def test_http_request_context_writes_the_body_record():
    sink = FakeSink('out', 'kafka')
    sink.fail = True
    dlq = RecordingDLQ()
    mgr = manager_with((sink, policy(max_retries=0)), dlq=dlq)
    context = MessageContext.for_request(body=b'{"q": 1}', request_id='req-7', received_ms=1234)

    await mgr.deliver_all(CollectResult(kafka=[KafkaPayload(data=Data())]), declared, -1, message_context=context)

    [(record, _)] = dlq.sent
    assert (record.key, record.value, record.request_id, record.source_timestamp_ms) == (
        None,
        b'{"q": 1}',
        'req-7',
        1234,
    )
    assert (record.source_topic, record.source_partition, record.source_offset) == (None, None, None)


# --- When no record can be written ---


@pytest.mark.parametrize('dlq', [None, RecordingDLQ(ok=False)])
async def test_no_record_in_stall_mode_raises(dlq):
    from drakkar.models import SinkDeliveryFailedError

    sink = FakeSink('out', 'kafka')
    sink.fail = True
    mgr = manager_with((sink, policy(max_retries=0)))
    mgr.attach_runtime(recorder=None, dlq_sink=dlq, dlq_on_send_failure='stall')  # ty: ignore[invalid-argument-type]
    context = message_context()

    with pytest.raises(SinkDeliveryFailedError):
        await mgr.deliver_all(CollectResult(kafka=[KafkaPayload(data=Data())]), declared, 0, message_context=context)

    assert context.states[0].dlq_written is False


async def test_no_record_in_drop_mode_counts_source_messages():
    from drakkar.metrics import dlq_dropped_payloads

    sink = FakeSink('out', 'kafka')
    sink.fail = True
    mgr = manager_with((sink, policy(max_retries=0)), dlq=RecordingDLQ(ok=False))
    before = dlq_dropped_payloads.labels(partition='4')._value.get()

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(
            CollectResult(kafka=[KafkaPayload(data=Data())]), declared, 4, message_context=message_context(1, 2)
        )

    assert outcomes == {KAFKA: DeliveryOutcome.FAILED}
    assert dlq_dropped_payloads.labels(partition='4')._value.get() == before + 2
    [dropped] = [entry for entry in logs if entry['event'] == 'dlq_failure_payloads_dropped']
    assert dropped['message_count'] == 2


@pytest.mark.parametrize('on_send_failure', ['stall', 'drop'])
async def test_missing_context_on_a_dlq_outcome_follows_on_send_failure(on_send_failure):
    """No context is not a window: a dlq outcome with no source message to write fails closed."""
    from drakkar.metrics import dlq_dropped_payloads
    from drakkar.models import SinkDeliveryFailedError

    sink = FakeSink('out', 'kafka')
    sink.fail = True
    dlq = RecordingDLQ()
    mgr = manager_with((sink, policy(max_retries=0)))
    mgr.attach_runtime(recorder=None, dlq_sink=dlq, dlq_on_send_failure=on_send_failure)  # ty: ignore[invalid-argument-type]
    result = CollectResult(kafka=[KafkaPayload(data=Data())])
    before = dlq_dropped_payloads.labels(partition='8')._value.get()

    with capture_logs() as logs:
        if on_send_failure == 'stall':
            with pytest.raises(SinkDeliveryFailedError, match='no message context'):
                await mgr.deliver_all(result, declared, 8)
        else:
            assert await mgr.deliver_all(result, declared, 8) == {KAFKA: DeliveryOutcome.FAILED}

    assert dlq.sent == []
    assert not [entry for entry in logs if entry['event'] in ('window_delivery_not_dlq', 'sink_delivery_skipped')]
    if on_send_failure == 'drop':
        assert dlq_dropped_payloads.labels(partition='8')._value.get() == before + 1
        [dropped] = [entry for entry in logs if entry['event'] == 'dlq_failure_payloads_dropped']
        assert dropped['reason'] == 'no message context'


async def test_lost_dlq_write_under_drop_is_counted_once_per_message():
    """Two failing groups of one message, a DLQ that answers False: one counted loss, not two."""
    from drakkar.metrics import dlq_dropped_payloads

    kafka = FakeSink('out', 'kafka')
    postgres = FakeSink('main', 'postgres')
    kafka.fail = postgres.fail = True
    dlq = RecordingDLQ(ok=False)
    mgr = manager_with((kafka, policy(max_retries=0)), (postgres, policy(max_retries=0)), dlq=dlq)
    context = message_context()
    before = dlq_dropped_payloads.labels(partition='5')._value.get()

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(both_results(), declared, 5, message_context=context)

    assert outcomes == {KAFKA: DeliveryOutcome.FAILED, POSTGRES: DeliveryOutcome.FAILED}
    assert len(dlq.sent) == 1
    assert dlq_dropped_payloads.labels(partition='5')._value.get() == before + 1
    assert [entry['event'] for entry in logs].count('dlq_failure_payloads_dropped') == 1
    assert context.states[0].dlq_lost is True
    assert context.states[0].dlq_written is False

    # A later result of the same message fails too: no new write, count or line.
    with capture_logs() as later_logs:
        later = await mgr.deliver_all(
            CollectResult(kafka=[KafkaPayload(data=Data())]), declared, 5, message_context=context
        )

    assert later == {KAFKA: DeliveryOutcome.FAILED}
    assert len(dlq.sent) == 1
    assert dlq_dropped_payloads.labels(partition='5')._value.get() == before + 1
    assert not [
        entry
        for entry in later_logs
        if entry['event'] in ('dlq_failure_payloads_dropped', 'message_already_dlq', 'message_dlq')
    ]


async def test_lost_execute_dlq_write_is_not_written_or_counted_again_by_a_sink_failure():
    """The flag lives in the lock loop both stages share: an execute loss under drop is the message's only loss."""
    from drakkar.metrics import dlq_dropped_payloads
    from drakkar.models import ExecutorError, ExecutorTask

    sink = FakeSink('out', 'kafka')
    sink.fail = True
    dlq = RecordingDLQ(ok=False)
    mgr = manager_with((sink, policy(max_retries=0)), dlq=dlq)
    context = message_context()
    task = ExecutorTask(task_id='t1', source_offsets=[10])
    before = dlq_dropped_payloads.labels(partition='6')._value.get()

    with capture_logs() as logs:
        await mgr.send_execute_dlq(
            context, task=task, error=ExecutorError(task=task, exit_code=1), attempts=1, partition_id=6
        )
        outcomes = await mgr.deliver_all(
            CollectResult(kafka=[KafkaPayload(data=Data())]), declared, 6, message_context=context
        )

    assert outcomes == {KAFKA: DeliveryOutcome.FAILED}
    assert [record.stage for record, _ in dlq.sent] == ['execute']
    assert dlq_dropped_payloads.labels(partition='6')._value.get() == before + 1
    assert [entry['event'] for entry in logs].count('dlq_failure_payloads_dropped') == 1
    assert 'message_already_dlq' not in [entry['event'] for entry in logs]


async def test_dependent_of_a_lost_dlq_write_gets_dependency_failed():
    kafka = FakeSink('out', 'kafka')
    postgres = FakeSink('main', 'postgres')
    postgres.fail = True
    mgr = manager_with(
        (kafka, policy(depends_on=('postgres/main',))), (postgres, policy(max_retries=0)), dlq=RecordingDLQ(ok=False)
    )

    with capture_logs() as logs:
        outcomes = await mgr.deliver_all(both_results(), declared, 0, message_context=message_context())

    assert outcomes == {KAFKA: DeliveryOutcome.NOT_STARTED, POSTGRES: DeliveryOutcome.FAILED}
    assert [entry['reason'] for entry in logs if entry['event'] == 'sink_not_started'] == ['dependency_failed']


@pytest.mark.parametrize(
    ('context_kind', 'dlq_ok', 'expected_action'),
    [
        ('message', True, 'dlq'),
        ('message', False, 'failed'),
        ('window', True, 'skip'),
        ('none', True, 'failed'),
    ],
)
async def test_sink_error_records_the_real_outcome(context_kind, dlq_ok, expected_action):
    """``action: dlq`` only when a record was written; a window result records a skip, a lost record a failure."""
    sink = FakeSink('out', 'kafka')
    sink.fail = True
    mgr = manager_with((sink, policy(max_retries=0)))
    recorder = CollectingRecorder()
    mgr.attach_runtime(recorder=recorder, dlq_sink=RecordingDLQ(ok=dlq_ok))  # ty: ignore[invalid-argument-type]
    contexts = {'message': message_context(), 'window': MessageContext.window(), 'none': None}

    await mgr.deliver_all(
        CollectResult(kafka=[KafkaPayload(data=Data())]), declared, 0, message_context=contexts[context_kind]
    )

    assert [json.loads(row['metadata'])['action'] for row in recorder.of('sink_error')] == [expected_action]


async def test_dlq_off_by_config_counts_an_unconfigured_drop():
    from drakkar.metrics import dlq_unconfigured_drops

    sink = FakeSink('out', 'kafka')
    sink.fail = True
    mgr = manager_with((sink, policy(max_retries=0)))
    mgr.attach_runtime(recorder=None, dlq_sink=None, dlq_on_send_failure='stall', dlq_unconfigured=True)
    before = dlq_unconfigured_drops._value.get()

    outcomes = await mgr.deliver_all(
        CollectResult(kafka=[KafkaPayload(data=Data())]), declared, -1, message_context=message_context()
    )

    assert outcomes == {KAFKA: DeliveryOutcome.FAILED}
    assert dlq_unconfigured_drops._value.get() == before + 1


@pytest.mark.parametrize(
    ('on_send_failure', 'expected_drops'),
    [('drop', 1), ('stall', 0)],
)
async def test_dlq_disabled_follows_on_send_failure(on_send_failure, expected_drops):
    from drakkar.metrics import dlq_dropped_payloads, dlq_unconfigured_drops

    config = DrakkarConfig(
        connections={'kafka': {'main': {}}},
        sources={'kafka': {'enabled': True}},
        dlq={'enabled': False, 'on_send_failure': on_send_failure},
        ui={'release': {'enabled': False}},
    )
    assert config.dlq_enabled is False
    assert config.dlq_unconfigured is False
    sink = FakeSink('out', 'kafka')
    sink.fail = True
    mgr = manager_with((sink, policy(max_retries=0)))
    mgr.attach_runtime(
        recorder=None,
        dlq_sink=None,
        dlq_on_send_failure=config.dlq.on_send_failure,
        dlq_unconfigured=config.dlq_unconfigured,
    )
    unconfigured_before = dlq_unconfigured_drops._value.get()
    dropped = dlq_dropped_payloads.labels(partition='0')
    dropped_before = dropped._value.get()
    result = CollectResult(kafka=[KafkaPayload(data=Data())])

    if on_send_failure == 'stall':
        with pytest.raises(SinkDeliveryFailedError):
            await mgr.deliver_all(result, declared, 0, message_context=message_context())
    else:
        outcomes = await mgr.deliver_all(result, declared, 0, message_context=message_context())
        assert outcomes == {KAFKA: DeliveryOutcome.FAILED}

    assert dlq_unconfigured_drops._value.get() == unconfigured_before
    assert dropped._value.get() == dropped_before + expected_drops


# --- Observability ---


def test_metrics_names_and_help_texts():
    from drakkar.metrics import (
        dlq_dropped_payloads,
        dlq_records,
        dlq_unconfigured_drops,
        sink_deliveries_not_started,
        sink_deliveries_skipped,
        sink_dlq_messages,
        sink_outage,
    )

    expected = [
        (
            sink_outage,
            'drakkar_sink_outage',
            ('sink_type', 'sink_name'),
            '1 while a sink with unlimited retries is marked down: one delivery retries, '
            'the other deliveries of the sink wait and the worker takes no new work',
        ),
        (sink_dlq_messages, 'drakkar_sink_dlq_messages', (), 'DLQ records written, one per source message, all stages'),
        (
            sink_deliveries_skipped,
            'drakkar_sink_deliveries_skipped',
            ('sink_type', 'sink_name'),
            'Sink deliveries skipped: by the handler, by the declared policy, on an open circuit, '
            'or for a window result that cannot reach the DLQ',
        ),
        (dlq_records, 'drakkar_dlq_records', ('stage',), 'DLQ records written by the stage that failed'),
        (
            dlq_dropped_payloads,
            'drakkar_dlq_dropped_payloads',
            ('partition',),
            'Source messages lost because no DLQ record could be written and dlq.on_send_failure is drop',
        ),
        (
            sink_deliveries_not_started,
            'drakkar_sink_deliveries_not_started',
            ('sink_type', 'sink_name', 'reason'),
            'Sink deliveries not started, by reason',
        ),
        (
            dlq_unconfigured_drops,
            'drakkar_dlq_unconfigured_drops',
            (),
            'Payloads (sink path) or source messages (task path) dropped because no DLQ topic is configured',
        ),
    ]
    for metric, name, labels, help_text in expected:
        assert metric._name == name
        assert metric._labelnames == labels
        assert metric._documentation == help_text


def test_recorder_events_message_dlq_and_sink_not_started():
    recorder = CollectingRecorder()

    recorder.record_message_dlq(
        partition=3,
        offset=10,
        stage='sink',
        sink='kafka/out',
        error='boom',
        delivered_sinks=['postgres/main'],
        attempts=3,
    )
    recorder.record_message_dlq(
        partition=None,
        offset=None,
        stage='sink',
        sink='kafka/out',
        error='boom',
        delivered_sinks=[],
        attempts=1,
        request_id='req-7',
        is_request=True,
    )
    recorder.record_sink_not_started(sink='redis/cache', reason='message_dlq', partition=3)
    recorder.record_sink_error(sink_type='kafka', sink_name='out', error='boom', attempt=3, action='dlq')

    dlq_row, http_row, not_started_row, error_row = recorder.rows
    assert (http_row['partition'], http_row['offset'], http_row['origin'], http_row['request_id']) == (
        -1,
        None,
        'http',
        'req-7',
    )
    assert (dlq_row['event'], dlq_row['partition'], dlq_row['offset']) == ('message_dlq', 3, 10)
    assert json.loads(dlq_row['metadata']) == {
        'stage': 'sink',
        'sink': 'kafka/out',
        'error': 'boom',
        'delivered_sinks': ['postgres/main'],
        'attempts': 3,
    }
    assert (not_started_row['event'], not_started_row['partition']) == ('sink_not_started', 3)
    assert json.loads(not_started_row['metadata']) == {'sink': 'redis/cache', 'reason': 'message_dlq'}
    assert json.loads(error_row['metadata']) == {
        'sink_type': 'kafka',
        'sink_name': 'out',
        'error': 'boom',
        'attempt': 3,
        'action': 'dlq',
    }


def test_sink_not_started_row_of_an_http_request_carries_the_http_markers():
    recorder = CollectingRecorder()

    recorder.record_sink_not_started(
        sink='redis/cache', reason='message_dlq', partition=-1, request_id='req-7', is_request=True
    )

    [row] = recorder.rows
    assert (row['event'], row['partition'], row['origin'], row['request_id']) == (
        'sink_not_started',
        -1,
        'http',
        'req-7',
    )
    assert json.loads(row['metadata']) == {'sink': 'redis/cache', 'reason': 'message_dlq'}


# --- The parse record ---


def parse_record(offset: int = 10) -> DLQRecord:
    message = source_message(offset)
    return DLQRecord(
        key=message.key,
        value=message.value,
        source_headers=message.headers,
        stage='parse',
        error='Invalid JSON',
        source_topic=message.topic,
        source_partition=message.partition,
        source_offset=message.offset,
        source_timestamp_ms=message.timestamp,
    )


async def test_a_written_parse_record_logs_and_records_message_dlq():
    dlq = RecordingDLQ()
    recorder = CollectingRecorder()
    mgr = SinkManager()
    mgr.attach_runtime(recorder=recorder, dlq_sink=dlq, dlq_on_send_failure='drop')  # ty: ignore[invalid-argument-type]

    with capture_logs() as logs:
        sent = await mgr.send_parse_dlq(parse_record(), 3)

    assert sent is True
    assert [partition_id for _, partition_id in dlq.sent] == [3]
    [line] = [line for line in logs if line['event'] == 'message_dlq']
    assert (line['stage'], line['partition'], line['offset'], line['sink']) == ('parse', 3, 10, None)
    [row] = recorder.of('message_dlq')
    assert (row['partition'], row['offset']) == (3, 10)
    assert json.loads(row['metadata']) == {
        'stage': 'parse',
        'sink': None,
        'error': 'Invalid JSON',
        'delivered_sinks': [],
        'attempts': None,
    }


@pytest.mark.parametrize('dlq', [RecordingDLQ(ok=False), None], ids=['write_not_confirmed', 'no_dlq_sink'])
async def test_a_parse_record_not_written_logs_no_message_dlq(dlq):
    recorder = CollectingRecorder()
    mgr = SinkManager()
    mgr.attach_runtime(recorder=recorder, dlq_sink=dlq, dlq_on_send_failure='drop')  # ty: ignore[invalid-argument-type]

    with capture_logs() as logs:
        sent = await mgr.send_parse_dlq(parse_record(), 3)

    assert sent is False
    assert [line for line in logs if line['event'] == 'message_dlq'] == []
    assert recorder.of('message_dlq') == []


def test_a_kafka_row_carries_its_request_id_without_the_http_markers():
    """A request id alone marks no row as HTTP: Kafka messages have one too."""
    recorder = CollectingRecorder()
    recorder.record_message_dlq(
        partition=3,
        offset=17,
        stage='sink',
        sink='kafka/out',
        error='boom',
        delivered_sinks=[],
        attempts=1,
        request_id='req-k',
    )
    recorder.record_sink_not_started(sink='redis/cache', reason='message_dlq', partition=3, request_id='req-k')
    assert [(row['partition'], row.get('origin'), row['request_id']) for row in recorder.rows] == [
        (3, None, 'req-k'),
        (3, None, 'req-k'),
    ]
