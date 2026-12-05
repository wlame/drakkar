"""A sink with unlimited retries that is down stops the partition from taking new messages.

The tests run a real ``PartitionProcessor`` against a real ``SinkManager``
whose intake hold is the worker's pending budget, as the lifecycle wires
them. Tasks carry precomputed results, so no subprocess runs.
"""

import asyncio

import pytest

import drakkar.sinks.manager as manager_module
from drakkar.budget import PendingBudget
from drakkar.executor import ExecutorPool
from drakkar.handler import BaseDrakkarHandler
from drakkar.models import (
    CollectResult,
    DeliveryAction,
    DeliveryError,
    ExecutorTask,
    KafkaPayload,
    PrecomputedResult,
    SourceMessage,
)
from drakkar.partition import PartitionProcessor
from tests.conftest import wait_for
from tests.test_sink_delivery_policy import Data, GatedSink, manager_with, policy

FIRST_MESSAGES = 20
TOTAL_MESSAGES = 600
WINDOW_SIZE = 10


class TaskResultHandler(BaseDrakkarHandler):
    """One task for each message; one task result in ``every`` has a payload for the sink."""

    def __init__(self, every: int = 1) -> None:
        self.every = every

    async def arrange(self, messages, pending):
        return [
            ExecutorTask(
                task_id=f't-{message.offset}',
                source_offsets=[message.offset],
                stdin='x',
                precomputed=PrecomputedResult(stdout=str(message.offset), exit_code=0),
            )
            for message in messages
        ]

    async def on_task_complete(self, result):
        if int(result.stdout) % self.every:
            return None
        return CollectResult(kafka=[KafkaPayload(data=Data(value=int(result.stdout)))])


class MessageResultHandler(TaskResultHandler):
    """The payload comes from ``on_message_complete``: its delivery runs after the task left the budget."""

    async def on_task_complete(self, result):
        return None

    async def on_message_complete(self, group):
        return CollectResult(kafka=[KafkaPayload(data=Data(value=group.source_message.offset))])


async def retry_for_ever(error: DeliveryError) -> DeliveryAction:
    return DeliveryAction.RETRY


@pytest.fixture
def no_retry_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(manager_module, 'UNLIMITED_RETRY_MIN_WAIT_SECONDS', 0.0)


def message(offset: int) -> SourceMessage:
    return SourceMessage(topic='t', partition=0, offset=offset, value=b'{}', timestamp=0)


def running_partition(handler: BaseDrakkarHandler) -> tuple[PartitionProcessor, GatedSink, PendingBudget]:
    """A started partition with the first messages queued and one sink that is down."""
    sink = GatedSink('out', 'kafka')
    mgr = manager_with((sink, policy(max_retries='unlimited')))
    # Far more room than the queued messages need: only the hold can stop the intake.
    budget = PendingBudget(max_tasks=10 * TOTAL_MESSAGES, max_bytes=1 << 30)
    mgr.attach_intake(budget)

    async def on_collect(result, partition_id, message_context=None):
        return await mgr.deliver_all(result, retry_for_ever, partition_id, message_context=message_context)

    processor = PartitionProcessor(
        partition_id=0,
        handler=handler,
        executor_pool=ExecutorPool(binary_path='/bin/echo', max_executors=4, task_timeout_seconds=10),
        window_size=WINDOW_SIZE,
        budget=budget,
        on_collect=on_collect,
    )
    for offset in range(FIRST_MESSAGES):
        processor.enqueue(message(offset))
    processor.start()
    return processor, sink, budget


@pytest.mark.parametrize(
    ('handler', 'payloads'),
    [
        (TaskResultHandler(), TOTAL_MESSAGES),
        (TaskResultHandler(every=50), TOTAL_MESSAGES // 50),
        (MessageResultHandler(), TOTAL_MESSAGES),
    ],
    ids=['every task result', 'one task result in fifty', 'message results'],
)
async def test_a_partition_takes_no_new_messages_while_a_sink_with_unlimited_retries_is_down(
    no_retry_wait, handler, payloads
):
    processor, sink, budget = running_partition(handler)
    try:
        await wait_for(lambda: budget.is_held)
        # The messages that arrive during the outage stay in the queue. The
        # loop holds at most one of them in its hand while it waits for room.
        for offset in range(FIRST_MESSAGES, TOTAL_MESSAGES):
            processor.enqueue(message(offset))
        await asyncio.sleep(0.3)

        assert processor.queue_size >= TOTAL_MESSAGES - FIRST_MESSAGES - 1
        assert budget.is_held

        sink.up = True
        await wait_for(lambda: processor.queue_size == 0 and processor.offset_tracker.pending_count == 0, timeout=20)

        assert not budget.is_held
        assert sorted(sink.attempted)[-1] == (TOTAL_MESSAGES - 1) // handler.every * handler.every
        assert sum(len(group) for group in sink.delivered) == payloads
    finally:
        await processor.stop(timeout=2.0)


async def test_a_stop_during_the_outage_leaves_the_budget_open_for_the_next_work(no_retry_wait):
    processor, _, budget = running_partition(TaskResultHandler())
    await wait_for(lambda: budget.is_held)
    for offset in range(FIRST_MESSAGES, TOTAL_MESSAGES):
        processor.enqueue(message(offset))

    await processor.stop(timeout=0.5)

    assert not budget.is_held
