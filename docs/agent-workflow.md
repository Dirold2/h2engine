# Agent workflow and anti-loop contract

This document is normative for autonomous and delegated work in h2engine.
`.rules` contains the short execution guardrails; this file defines the full
workflow. If a task prompt conflicts with these rules, stop and ask the user
rather than silently choosing a new scope.

## 1. Before work

1. Read `.rules`, this document, the active roadmap section, and the exact
   design/decision document named by the task.
2. Inspect repository status using the approved Environment/Git integration.
   Preserve unrelated modifications and existing audit artifacts.
3. Confirm required tools are available once. If Environment setup fails twice,
   stop and report; do not switch tools without permission.
4. State the task boundary, allowed files, forbidden files, acceptance tests,
   and stop conditions before editing.
5. Do not infer the current state from old reports when the source tree disagrees.
   Record the discrepancy and ask which source of truth governs.
6. If a task names a required design, audit, or decision artifact and that file
   is absent from the checkout, STOP and request the exact artifact. Do not
   recreate it from memory, start another research cycle, or substitute a new plan.

## 2. Execution transparency

Before each meaningful command, report the exact command, purpose, expected
result, and timeout. After launch, report confirmed status, PID when available,
exit code, duration, and the last useful output. For long-running work, update
every 30–60 seconds. Never report RUNNING unless process state is confirmed.
Do not start a duplicate command until the previous process is known to have
exited or has been explicitly terminated and verified.

## 3. Anti-loop limits

- At most two attempts for the same failing command/operation.
- At most one architecture revision per task without user approval. A revision
  requires new reproducible evidence that invalidates a named invariant.
- Never re-run a completed phase just to regenerate the same plan or report.
- Never spawn a replacement agent while the original agent's state is unknown.
- Never have two agents edit the same implementation surface concurrently.
- If two attempts fail for the same reason, stop and present: exact failure,
  relevant logs, current diff, what was ruled out, and one concrete decision.
- Do not silently downgrade acceptance criteria, change the workload, or replace
  a failed test with a weaker test.

## 4. Subagent ownership

For a multi-agent task, assign exactly one implementation owner. Other agents
are read-only reviewers unless the user explicitly authorizes multiple writers.
Track each agent as NOT STARTED / RUNNING / COMPLETED / FAILED / CANCELLED, based
on observed status. A reviewer must inspect the actual diff and tests, not only
the implementation report. Do not treat a cancelled or unavailable agent as
completed.

## 5. Patch cadence

1. Add the smallest failing test for the next invariant.
2. Make one logical implementation change.
3. Show the exact diff.
4. Run the focused test and relevant type/lint/format checks.
5. If green, continue to the next invariant; if red, diagnose within the two-
   attempt limit and then stop.
6. Run the full regression suite after the logical patch is complete.
7. Run interoperability, conformance, soak, and performance tests only at the
   stages required by the task's acceptance plan.

## 6. Evidence and completion

A plan is not a patch. A source change is not a passing test. A unit test is not
a soak test. A benchmark is not proof of protocol correctness. Report each
claim separately and attach the exact command/result/revision where available.

The final report must list changed files, diff summary, tests and exit codes,
benchmark methodology/results, known failures, deferred findings, and whether
any commit/tag was created. Never create commits, tags, releases, or delete audit
artifacts unless the user explicitly authorizes it.

## 7. WP7-specific guardrails

For the TLS outbound scheduler task:

- The approved direction is a unified per-connection scheduler, not a single
  parked coalesced batch. Do not resurrect the failed WP7-A approach.
- Start with a deterministic fake-socket test for `write() === false` followed
  by `drain`; prove no later HEADERS/DATA can overtake a parked HEADERS-bearing
  batch and prove control-frame ordering against the HPACK encoder state.
- Preserve atomic HEADERS/CONTINUATION blocks, HPACK table-size update order,
  flow-control accounting, payload ownership, WriteSlot lifetime, and teardown
  idempotence.
- One implementation owner edits `src/runtime/node/connection.ts`; independent
  agents review the diff and adversarial test matrix without editing source.
- Do not claim G=8 MiB, per-connection queue caps, TLS/socket bounds, or a total
  memory guarantee until a slow-client soak measures all relevant queues and
  socket/TLS pending bytes.
- Do not change compat, protocol core, cluster, public API, TCP zero-copy, or
  unrelated performance paths.
- If synchronous APIs or ordering invariants cannot be preserved, stop with a
  minimal reproducer and request an architecture decision; do not improvise.
