# Review panel: open findings on Redis Streams over SSE and agent tasks

Date: 2026-11-30

The review panel of 2026-11-24 read the implementation of
[`resumable-streams-sse-design.md`](resumable-streams-sse-design.md): the
uncommitted working tree against `HEAD` on
`topic/tishu/resumable-streams-refactoring`.

This file lists only what is still open: one optional proposal. Every
finding about design and API is closed, and how each was closed is listed
below. Everything that was fixed, accepted as it is, or judged sound has
been removed. The open items were checked against the working tree on
2026-11-30.

The proposal gives a short example, the options, what each option costs,
and a recommendation. No option has been applied.

| # | Item | Recommended |
|---|---|---|
| P3 | A helper for streaming text | Add it |

P1 (create a task without starting it) was dropped with F5, and P4 was
done, so neither has an entry. P7 (let a producer report its own failure
code) was dropped: both ways of doing it would undo the decision of
2026-11-25 to mask a producer's failure, and the third option, to leave it
and correct the triage example, is done. The reason for the masking is in
the tasks guide and in a footnote to B4 of the design. P6 (keep the A2A
models out of the package root) was done with option A: the ten models are
imported from `redis_fastapi.a2a`, and the root no longer exports them. P5
(have the producer return its outcome) was closed with option B: nothing
changes. A producer sets its outcome with `require_input()`,
`require_auth()` or `reject()` and then returns, as the design's B4 has
it; the gain from returning a value was small against a change to the
design, every recipe and every test. P2 (let `respond()` own the
heartbeat) was closed the same way: the code stays as it is. A ping keeps
its meaning, that a read returned nothing, and `respond()` needs no timer
of its own.

## Closed findings

All five were closed on 2026-11-30.

- **F1. `JsonableCoder` was a leftover export.** The class is removed.
- **F2. The package ran Lua scripts two ways.** Closed by removal: tasks run
  no script. Their state changes are watched transactions, an event is a
  plain `XADD`, and `get_task()` is an `HMGET`. The rate limiter's script
  is the only one left.
- **F3. `ReadQuiet` and `ReadHidden` duplicated stream types.** Option A: a
  quiet read is now the stream's own `StreamTick`, and `ReadQuiet` is gone.
  `ReadHidden` stays, because the type it would become is in the HTTP
  module, which a backend must not import.
- **F4. The hand-written SSE encoder was an unrecorded choice.** Option A:
  the docstring of `encode_frame` and the architecture guide now say why
  the SDK does not use `fastapi.sse`.
- **F5. `send()` cannot create a task without starting it.** Closed with no
  API change. The flow it described came from the old API; the design
  starts a producer at once and gives it `reject()`. The incident triage
  example now follows that: its route looks at the engineer's slot and
  answers `409` early, and its producer claims the slot, chooses the
  planner, and rejects a run that lost the claim. The tasks guide has the
  rule under "Checks before a task runs".

## Proposals

All optional.

### P3. A helper for streaming text

`src/redis_fastapi/task_backend.py` (`TaskWriter.artifact`).

Every example tracks a `first` flag and writes an empty closing chunk. The
triage app wrote its own `Answer` class for it.

```python
first = True
async for chunk in model.stream(prompt):
    await task.artifact("answer", [Part(text=chunk)], append=not first)
    first = False
await task.artifact("answer", [Part(text="")], append=True, last_chunk=True)
```

| Option | What changes | Consequences |
|---|---|---|
| A. A context manager: `async with task.text("answer") as out: await out.write(chunk)` | One new method and one small class | The flag and the closing chunk go from four agent recipes, the guide and the triage app. The object can count its chunks, which the triage app's fallback rule needs. One more public name to keep stable. |
| B. One call that takes an iterator: `await task.stream_text("answer", chunks)` | One new method | Shortest at the call. It fits only producers whose text is one iterator; the model planner, which writes text between tool calls, cannot use it. |
| C. Leave it | Nothing | Each application writes the same five lines, and some will forget `last_chunk`. |

**Recommended: A.**

#### Before and after

Both options are sketches: neither method exists yet.

**A producer whose text is one stream.** This is the guide's quick start,
with the closing chunk as the examples write it.

```python
# Before
async def triage(task: TaskWriter, request: TaskRequest) -> None:
    first = True
    async for chunk in model.stream(request.message.text()):
        await task.artifact("answer", [Part(text=chunk)], append=not first)
        first = False
    await task.artifact("answer", [Part(text="")], append=not first, last_chunk=True)

# After, option A
async def triage(task: TaskWriter, request: TaskRequest) -> None:
    async with task.text("answer") as answer:
        async for chunk in model.stream(request.message.text()):
            await answer.write(chunk)

# After, option B
async def triage(task: TaskWriter, request: TaskRequest) -> None:
    await task.stream_text("answer", model.stream(request.message.text()))
```

**A producer that writes text between other events.** This is the shape of
the four agent SDK recipes: text deltas arrive mixed with tool calls.

```python
# Before
first = True
async for event in agent.stream(prompt):
    if event.kind == "text":
        await task.artifact("answer", [Part(text=event.text)], append=not first)
        first = False
    elif event.kind == "tool":
        await task.status([Part(data={"tool": event.name})])
await task.artifact("answer", [Part(text="")], append=not first, last_chunk=True)

# After, option A
async with task.text("answer") as answer:
    async for event in agent.stream(prompt):
        if event.kind == "text":
            await answer.write(event.text)
        elif event.kind == "tool":
            await task.status([Part(data={"tool": event.name})])

# Option B does not fit: the text is not one iterator.  The producer would
# have to wrap its loop in a generator that yields the text and writes the
# tool calls as a side effect.
```

**The triage app.** It wrote the helper itself, because two planners share
one answer and the fallback rule asks how much was written.

```python
# Before: examples/incident_triage_app/planner.py
class Answer:
    def __init__(self, task: TaskWriter) -> None:
        self._task = task
        self.chunks = 0

    async def write(self, text: str) -> None:
        await self._task.artifact("answer", [Part(text=text)], append=self.chunks > 0)
        self.chunks += 1

    async def close(self) -> None:
        await self._task.artifact(
            "answer", [Part(text="")], append=self.chunks > 0, last_chunk=True
        )

answer = Answer(task)
try:
    await planner.run(req, task, answer)
except Exception:
    if answer.chunks:                 # the model wrote some text: fail
        raise PlannerFailed("model_error")
    await triage_scripted(req, task, answer)
await answer.close()

# After, option A: the class goes, and the SDK's object counts
async with task.text("answer") as answer:
    try:
        await planner.run(req, task, answer)
    except Exception:
        if answer.chunks:
            raise PlannerFailed("model_error")
        await triage_scripted(req, task, answer)
```

What the helper settles, which every producer decides by hand today:

- **The first chunk.** It is written without `append`, the rest with it.
- **The closing chunk.** It is written once, when the block ends.
- **An empty answer.** The guide's quick start closes with `append=True`
  even if no chunk was written; the examples use `append=not first`. The
  helper would do the second, always.
- **A failure.** If the block is left by an exception or a cancel, no
  closing chunk is written: the task fails or is cancelled, and the
  artifact is left open. This is a choice to make when it is built.

Where the pattern is written out today: the README, the tasks guide (twice),
the skill file, the four agent SDK examples, and the triage app's `Answer`.
