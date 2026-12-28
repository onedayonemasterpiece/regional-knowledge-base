# Read attempt diagnostics

`ReadTelemetry.begin_attempt(operation, trace_id=...)` creates a fresh attempt ID
and 32-hex request ID before admission. Retries and reconnects create a new
attempt while retaining the logical trace ID. `attempt.correlation()` exposes
only `trace_id`, `attempt_id`, and SHA-256 `request_ref`; raw request IDs do not
enter diagnostics. The public trace can join native events through `request_ref`.

Bind dispatch with the existing controller's `ReadRuntime(run_id,
runtime_incarnation)`, connection generation and turn generation. A different
attachment cannot overwrite this scope. A rejected rebind makes the terminal
diagnostic inconclusive. Call `finish_attempt` exactly once for the actual final
outcome, including refusal or cancellation before dispatch. Repeated finish
calls do not emit another terminal observation.

The existing runtime factory binds `bind_read_runtime(runtime)` around the
native callback. `kaggle_read_completed` retains its historical stage fields but
declares `plane=executor_stage, terminal=false`. The separate
`kaggle_read_adapter_terminal` event reflects the adapter's final typed status
and reason after input validation, serialization and deadline checks. An
invalid identity produces no request reference and a fixed diagnostic reason.
Cancellation describes the consumer outcome and does not prove compute death.

Timing fields are local monotonic durations. `total_ms`, `search_ms` and their
components overlap; `timing_semantics=overlapping_do_not_sum` forbids summing
them. Neither host wall clocks nor separate stage percentiles establish E2E.

The outbound worker adds `transport_ms` to the existing adapter event immediately
before writing its result to the socket. It measures local receive-to-write
duration, including adapter work and waiting behind earlier writes. It overlaps
`adapter_ms`; it excludes socket-send duration and both network legs. The
timestamp travels with the existing outbound queue item, so releasing/pruning a
completed read cannot lose the observation. Missing diagnostics leave the reply
unchanged. This measurement becomes live with the next ordinary worker release;
it is not evidence that latency has improved.

Both collectors remain finite and lossy. They use nonblocking enqueue, never
per-read durable storage or awaited logging. The next successfully enqueued
event carries cumulative `loss_before` counters and becomes `inconclusive`
after any loss. Missing runtime identity is also inconclusive. An observation
is never a durable receipt or proof of complete trace coverage. Labels and
stages use finite allowlists; query text, actor/grant/context data, credentials,
arbitrary exceptions and compute claims are excluded.

Focused local coverage is in `tests/test_query_telemetry.py`: concurrent
identical queries, retry/reconnect isolation, early refusal/cancel, adapter
serialization/deadline outcomes, blocked/full/failed sinks, and a held SQLite
writer. These checks do not establish real WSS/PG latency or deployment.

## Original-page queueing and execution deadline

`original_page_io` is a private owner-book read on this same fair shared admission
path. Its `deadline_ms=30000` is a bounded worker-execution budget, not a maximum
queue wait. The importer passes no absolute queue deadline, and admission keeps
the waiter pending while it waits for one of the eight shared read execution
slots. At `mark_work_sent`, the controller starts the 30-second execution timer.
This deliberately separates backpressure from execution timeout: a saturated
worker delays a book page instead of consuming its execution budget while queued.
If the actual dispatched operation exceeds 30 seconds, the consumer receives a
`SourceReadResult(status=unavailable, reason=deadline_exceeded)` rather than an
unhandled `CancelledError`. The actual worker claim remains held until its exact
terminal resource release. The importer distinguishes an internally cancelled
read-Future from cancellation of the outer MCP task: the former becomes
`OriginalIntakeError` and the public `book_pages` path reports
`native_original_page_unavailable`; the latter propagates as cancellation. An
attachment or runtime-generation change still fences and cancels the waiter.

A transient worker `ready=false` observation in the same generation does not
discard a queued original-page waiter. It remains pending until readiness returns
or the caller/attachment is genuinely withdrawn. The admission controller still
bounds the waiter set in RAM (`max_reads=256`); that is a safety bound, not the
number of productive import streams. In particular, the expected 22 book
streams fit in this queue while no more than eight read operations are executing
on the worker at once. The existing per-person/dialog fairness and document
progress policy continue to select the next read.

`tests/test_bge_admission.py::test_twenty_two_original_page_streams_wait_and_drain_through_eight_read_slots`
holds all eight execution slots, queues 22 unique original-page requests, waits
longer than the old two-second queue-inclusive deadline, toggles worker readiness
off and back on in the same generation, then proves all 22 dispatch and receive
their full execution budget in waves of 8, 8 and 6. This is a local synthetic
admission regression; it does not claim production throughput or deployment.

`tests/test_original_page_read_adapter.py` verifies that internal Future
cancellation becomes an import-domain error while actual MCP task cancellation
remains cancellation.
