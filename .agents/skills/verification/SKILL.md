---
name: verification
description: Verify code changes, distributed correctness, API behavior, regressions, or release readiness.
---

# Verification

Review the diff and contracts independently when subagents are available. Prioritize data loss, consistency, concurrency, crash recovery, retry/idempotency, resource leaks and compatibility. Design applicable unit, integration, multi-node, failure injection, property and linearizability tests. Run actual commands and record outcomes; distinguish existing failures, skipped tests and environmental blockers. Never weaken tests to hide failures. Report findings by severity with file references and reproduction evidence, fix or explicitly track blockers, and avoid completion claims until required checks pass.
