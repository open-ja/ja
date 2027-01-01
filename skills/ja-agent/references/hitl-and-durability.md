<!-- @author kongweiguang -->

# Ja 0.3.7 HITL, `EXTERNAL_CALL`, Durable Commands & Hardening

## 1. Unified `RunState` & `SuspensionKind`

- `RunState`: `ACCEPTED`, `RUNNING`, `SUSPENDED`, `PAUSED`, `OUTCOME_UNKNOWN`, `CANCEL_REQUESTED`, `COMPLETED`, `CANCELLED`, `FAILED`.
- `SuspensionKind`: `APPROVAL`, `USER_INPUT`, `CHILD_WAIT`, `EXTERNAL_CALL`.
- `ToolExecutionTarget`: `HOST` (default, JVM execution) | `EXTERNAL` (suspends with `EXTERNAL_CALL` for client/remote worker execution).

## 2. Bounded, Terminal-Aware Approval / External Resume Loop

Never block on `run.result().join()` before answering a suspended batch.

```java
AgentRun<String> run = session.prompt("Refund order ORD-1024 for 128.00");
CompletableFuture<AgentResult<String>> resultFuture = run.result().toCompletableFuture();
Instant deadline = Instant.now().plus(Duration.ofMinutes(2));

while (!resultFuture.isDone() && !run.state().isTerminal()) {
    if (!Instant.now().isBefore(deadline)) {
        run.abort("Timed out waiting for approval");
        throw new TimeoutException("Run did not finish before deadline: " + run.runId());
    }
    boolean handled = false;
    Optional<SuspensionBatch> open = session.openSuspension(run.runId());
    if (open.isPresent() && open.get().state() == SuspensionState.OPEN) {
        SuspensionBatch batch = open.get();
        long revision = batch.revision();
        for (SuspensionItem item : batch.items()) {
            if (item.state() == ItemState.PENDING && item.request() instanceof ApprovalRequest approval) {
                var submitted = session.submitSuspension(
                        run.runId(), batch.batchId(),
                        new SuspensionSubmission(
                                item.itemId(), revision, "approve-" + item.itemId(),
                                "operator-alice", new ApprovalAnswer(true, "Approved " + approval.toolName())));
                revision = submitted.batch().revision();
                handled = true;
            }
        }
    }
    if (!handled) {
        Thread.sleep(50L);
    }
}
long remainMs = Math.max(1L, Duration.between(Instant.now(), deadline).toMillis());
AgentResult<String> result = resultFuture.get(remainMs, TimeUnit.MILLISECONDS);
```

## 3. Unified Durable Active-Run Commands (5-table ACID WAL v2: `ja_session_wal` / `ja_session_index`)

Active-run control commands (`RunCommandKind`: `STEER`, `FOLLOW_UP`, `PAUSE`, `RESUME`) persist durably in the 5-table ACID WAL v2 schema (`ja_session_wal` / `ja_session_index`):
- **Pre-run queues** drain into `initialCheckpoint.queues()` at run start.
- **`enqueueCommand`** validates run state transactionally and rejects invalid `STEER`/`FOLLOW_UP` with zero orphan rows.
- **`AdvancePhase`** consumes processed command IDs atomically.
- **`FinishRun(COMPLETED)`** guards against newly arrived pending `STEER`/`FOLLOW_UP` commands.
- Operator pause/resume API on `AgentSession`:

```java
RunCommandAck pauseAck = session.pause(runId, "operator-alice", "manual inspection");
RunCommandAck resumeAck = session.resume(runId, "operator-alice", "resume after check");
```

Note: `session.resume(runId, ...)` resumes a `PAUSED` run via WAL v2 durable commands (`ja_session_wal` / `ja_session_index`), whereas `session.submitSuspension(...)` answers an `OPEN` `SuspensionBatch` (`APPROVAL`, `USER_INPUT`, `EXTERNAL_CALL`).

## 4. Distributed Recovery & Shared Lease Heartbeats

- **`RunRecoveryScanner`**: adds startup jitter, unshuffled keyset cursor pagination + per-page shuffle, refreshes `clock.instant()` per `claim`, and uses `FOR UPDATE SKIP LOCKED` on `ja_session_index` / `ja_session_wal` (5-table ACID WAL v2) on PostgreSQL and MySQL (no synchronous startup session scan on `AgentRuntime` boot).
- **`SegmentLease`**: uses a shared timer scheduler dispatching virtual-thread renewals with a single-flight guard (`renewInFlight`). On `LeaseStatus.CANCEL_REQUESTED`, renewal continues until cleanup commits; on `LeaseStatus.FENCE_LOST`, execution stops.

## 5. Durable Cancellation, `C0409` & `B0400`

- `session.cancel(runId, CancelRequest)` / `store.requestCancel(...)` returns `CancelResult(runKey, state, newlyRequested, terminal)`.
- **`C0409` (`RUN_ADMISSION_OUTCOME_UNKNOWN`)**: never switch `operationKey`; query the original key.
- **`B0400` (`RUN_OUTCOME_UNKNOWN`)**: never silently replay; verify downstream truth and call `session.resolveUnknownOutcome(OutcomeResolutionRequest)` with `CONFIRM_SUCCEEDED`, `CONFIRM_FAILED`, `AUTHORIZE_RETRY`, or `TERMINATE_RUN`.
- **Two-phase graceful drain**: `runtime.drain(Duration.ofSeconds(15))` transitions `RUNNING -> DRAINING -> CLOSING -> CLOSED`; `ExecutionAdmission.activeLocalRuns()` / `activeLocalTools()` are abstract O(1) methods so drain/health never block on remote brokers.
