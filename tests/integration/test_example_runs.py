"""The incident triage example's current-run claim, against real Redis.

The SDK keeps only each run; the example keeps a pointer to each engineer's
current run.  These tests check that the claim refuses a second run, takes
over one that ended or is gone, and is not fooled by writes after a run's
end; that the start route's look at the slot lets a retried start
through; and that the producer claims the slot, names its planner, and
refuses a run that lost the claim.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from functools import partial
from typing import Any

import pytest

from examples.incident_triage_app import runs
from examples.incident_triage_app.planner import TriageRequest
from examples.incident_triage_app.runs import (
    _busy,
    _choose_planner,
    _claim,
    _current,
    _release,
    _run_over,
    _thread,
    _triage,
)
from redis_fastapi import RateLimitBackend, RedisStreams, RunRequest, Runs, RunWriter
from redis_fastapi.events import (
    CustomEvent,
    Message,
    RunErrorEvent,
    RunFinishedEvent,
    TextMessageContentEvent,
)
from tests.conftest import requires_redis
from tests.run_support import settled

pytestmark = [pytest.mark.integration, requires_redis]

Case = tuple[Runs, Any]
SUBJECT = "alex"
THREAD = _thread(SUBJECT)
# Well-formed run IDs that name no run.
GONE_A = f"{THREAD}-{'a' * 32}"
GONE_B = f"{THREAD}-{'b' * 32}"


@pytest.fixture()
async def case(stream_case: tuple[RedisStreams, Any, str]) -> AsyncIterator[Case]:
    streams, client, _ = stream_case
    agent_runs = Runs(streams, lambda: client)
    try:
        yield agent_runs, client
    finally:
        await agent_runs.aclose()


async def start(agent_runs: Runs, message_id: str, *, hold: bool) -> str:
    """Start a run and return its ID.

    With *hold* the producer works until it is cancelled.  Without it the
    producer returns at once, and the run is over when this returns.
    """

    async def produce(run: RunWriter, request: RunRequest) -> None:
        if hold:
            await asyncio.Event().wait()

    message = Message(id=message_id, content="Why?")
    sent = await agent_runs.send(produce, message, thread_id=THREAD)
    if not hold:
        async for _ in await agent_runs.events(sent.run_id):
            pass
    return sent.run_id


async def test_a_retried_claim_finds_its_own(case: Case) -> None:
    agent_runs, client = case
    assert await _claim(client, agent_runs, SUBJECT, GONE_A, "m1")
    assert await _claim(client, agent_runs, SUBJECT, GONE_A, "m1")
    assert await client.get(_current(SUBJECT)) == f"{GONE_A} m1"


async def test_a_running_run_keeps_its_claim(case: Case) -> None:
    agent_runs, client = case
    running = await start(agent_runs, "m1", hold=True)
    assert await _claim(client, agent_runs, SUBJECT, running, "m1")
    second = await start(agent_runs, "m2", hold=True)
    assert not await _claim(client, agent_runs, SUBJECT, second, "m2")
    assert await client.get(_current(SUBJECT)) == f"{running} m1"


async def test_a_claim_whose_run_is_gone_is_taken_over(case: Case) -> None:
    agent_runs, client = case
    assert await _claim(
        client, agent_runs, SUBJECT, GONE_A, "m1"
    )  # expired, or never was
    assert await _claim(client, agent_runs, SUBJECT, GONE_B, "m2")
    assert await client.get(_current(SUBJECT)) == f"{GONE_B} m2"


async def test_an_ended_run_hands_over_its_claim(case: Case) -> None:
    agent_runs, client = case
    ended = await start(agent_runs, "m1", hold=False)
    assert await _claim(client, agent_runs, SUBJECT, ended, "m1")  # its process died
    assert await _claim(client, agent_runs, SUBJECT, GONE_B, "m2")
    assert await client.get(_current(SUBJECT)) == f"{GONE_B} m2"


# ---------------------------------------------------------------------------
# The start route's look at the slot
# ---------------------------------------------------------------------------


async def test_a_free_slot_is_not_busy(case: Case) -> None:
    agent_runs, client = case
    assert not await _busy(client, agent_runs, SUBJECT, "m1")


async def test_a_running_run_makes_the_slot_busy_for_another_message(
    case: Case,
) -> None:
    agent_runs, client = case
    running = await start(agent_runs, "m1", hold=True)
    await _claim(client, agent_runs, SUBJECT, running, "m1")

    assert await _busy(client, agent_runs, SUBJECT, "m2")
    # A retried start names the message that started the run: send() will
    # find its run, so the route must let it through.
    assert not await _busy(client, agent_runs, SUBJECT, "m1")


async def test_a_slot_whose_run_is_over_is_not_busy(case: Case) -> None:
    agent_runs, client = case
    ended = await start(agent_runs, "m1", hold=False)
    await _claim(client, agent_runs, SUBJECT, ended, "m1")  # its process died

    assert not await _busy(client, agent_runs, SUBJECT, "m2")


# ---------------------------------------------------------------------------
# The producer: claim, choose the planner, run it
# ---------------------------------------------------------------------------


async def run_triage(case: Case, message_id: str) -> str:
    """Start a run with the app's own producer, and return its ID."""
    agent_runs, client = case
    produce = partial(
        _triage,
        body=TriageRequest(),
        subject=SUBJECT,
        redis=client,
        runs=agent_runs,
        limits=RateLimitBackend(client),
    )
    message = Message(id=message_id, content="Why?")
    return (await agent_runs.send(produce, message, thread_id=THREAD)).run_id


async def test_the_producer_claims_names_the_planner_and_frees_the_slot(
    case: Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    agent_runs, client = case
    held: list[str | None] = []

    async def planner_ran(planner: Any, body: Any, run: RunWriter, note: Any) -> None:
        held.append(await client.get(_current(SUBJECT)))  # while the run goes on

    monkeypatch.setattr(runs, "run_planner", planner_ran)

    run_id = await run_triage(case, "m1")
    events = [event async for event in await agent_runs.events(run_id)]

    assert held == [f"{run_id} m1"]
    named = [
        (event.name, event.value) for event in events if isinstance(event, CustomEvent)
    ]
    assert named == [("planner", {"name": "scripted"})]
    assert isinstance(events[-1], RunFinishedEvent)
    assert events[-1].outcome.type == "success"
    await settled(agent_runs)
    assert await client.get(_current(SUBJECT)) is None


async def test_the_producer_of_a_second_run_rejects_it(
    case: Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Two starts at the same instant both pass the route's look at the slot.
    # The producers' claims let one through, and the other refuses its run.
    agent_runs, client = case
    going = asyncio.Event()

    async def planner_holds(planner: Any, body: Any, run: Any, note: Any) -> None:
        going.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(runs, "run_planner", planner_holds)
    first = await run_triage(case, "m1")
    await going.wait()

    second = await run_triage(case, "m2")
    events = [event async for event in await agent_runs.events(second)]

    last = events[-1]
    assert isinstance(last, RunErrorEvent) and last.code == "rejected"
    assert last.message == "A triage run is already active"
    assert not any(isinstance(event, TextMessageContentEvent) for event in events)
    # The first run is untouched, and still holds the slot.
    assert await client.get(_current(SUBJECT)) == f"{first} m1"
    assert not await _run_over(agent_runs, SUBJECT, first)


async def test_a_retried_start_runs_the_producer_once(
    case: Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    agent_runs, _ = case
    ran: list[str] = []

    async def planner_ran(planner: Any, body: Any, run: RunWriter, note: Any) -> None:
        ran.append(run.run_id)
        await asyncio.Event().wait()

    monkeypatch.setattr(runs, "run_planner", planner_ran)

    first = await run_triage(case, "m1")
    again = await run_triage(case, "m1")
    while not ran:
        await asyncio.sleep(0.01)

    assert again == first
    assert ran == [first]


class _Budget:
    def __init__(self, allowed: bool) -> None:
        self.allowed = allowed
        self.retry_after = 90


@pytest.mark.parametrize(
    ("budget", "planner", "note"),
    [
        ("allowed", "model", None),
        ("spent", "scripted", "Daily model budget spent; back in 90 s"),
        (
            "unreachable",
            "scripted",
            "The model budget could not be checked; using the script",
        ),
    ],
)
async def test_the_planner_follows_the_model_budget(
    budget: str, planner: str, note: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(runs, "model_configured", lambda: True)

    class Limits:
        async def hit(self, *args: Any, **options: Any) -> _Budget:
            if budget == "unreachable":
                raise ConnectionError("Redis is down")
            return _Budget(budget == "allowed")

    chosen, said = await _choose_planner(Limits())  # type: ignore[arg-type]

    assert (chosen.name, said) == (planner, note)


async def test_without_a_model_the_script_runs_and_no_budget_is_spent() -> None:
    class Limits:
        async def hit(self, *args: Any, **options: Any) -> None:
            raise AssertionError("no budget must be asked for")

    chosen, said = await _choose_planner(Limits())  # type: ignore[arg-type]

    assert (chosen.name, said) == ("scripted", None)


async def test_writes_after_the_end_do_not_revive_a_run(case: Case) -> None:
    agent_runs, client = case
    cancelled = asyncio.Event()
    written = asyncio.Event()

    async def produce(run: RunWriter, request: RunRequest) -> None:
        await cancelled.wait()
        await run.text("late")
        written.set()

    message = Message(id="m1", content="Why?")
    sent = await agent_runs.send(produce, message, thread_id=THREAD)
    # Another process cancels: this one's producer is not told at once, and
    # its next write lands after the run's end.
    await Runs(RedisStreams(lambda: client), lambda: client).cancel(sent.run_id)
    cancelled.set()
    await asyncio.wait_for(written.wait(), 5)
    assert await _run_over(agent_runs, SUBJECT, sent.run_id)
    events = [event async for event in await agent_runs.events(sent.run_id)]
    assert isinstance(events[-1], RunFinishedEvent)
    assert events[-1].outcome.type == "cancelled"
    assert not any(isinstance(event, TextMessageContentEvent) for event in events)


async def test_release_frees_only_its_own_claim(case: Case) -> None:
    agent_runs, client = case
    await _claim(client, agent_runs, SUBJECT, GONE_A, "m1")
    await _release(client, SUBJECT, GONE_B)
    assert await client.get(_current(SUBJECT)) == f"{GONE_A} m1"
    await _release(client, SUBJECT, GONE_A)
    assert await client.get(_current(SUBJECT)) is None
