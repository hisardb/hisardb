# HisarDB engineering instructions

HisarDB is an open-source, cloud-native ordered key-value database. Range scans are a first-class capability. We are starting from an empty implementation; historical designs are hypotheses, not evidence of implemented features.

## Non-negotiable rules
- Prioritize correctness, durability, consistency, availability, performance, scalability and operational simplicity, in that order. Never weaken a documented guarantee silently.
- Challenge questionable requirements or designs directly, with evidence, alternatives and consequences. Do not manufacture objections or agree merely to please the maintainer.
- Use Java 25, Maven, Apache Ratis, RocksDB JNI, gRPC, Protobuf and YAML. Target Kubernetes/OpenShift. Changes to this baseline, product direction or consistency guarantees require maintainer approval.
- In normal replicated operation, mutations must go through committed Raft entries and deterministic state-machine application. Explicitly design recovery, snapshot installation and crash consistency; no bypass write paths.
- Never claim a feature, guarantee, passing test or performance result without evidence. Identify assumptions, unverified claims and blocked checks.
- Do not include private strategy, secrets, credentials or nonpublic business context in repository artifacts or external research queries.

## Working method
- Treat emphasis in a discussion as a request to investigate that topic. Change product priorities only through an explicit product decision. When challenged, check the evidence, defend a sound decision, and trace a mistake to the assumption or mechanism that caused it.
- Read only context relevant to the task. For project direction consult `docs/PRODUCT.md`; for resuming substantial work consult `docs/CURRENT_STATE.md`; for architectural decisions consult `docs/adr/`; for upcoming work consult `docs/ROADMAP.md`. Historical documents are not authoritative.
- Use the relevant repository skill for substantial research, system design, implementation, verification, performance or release work. Small edits do not need a full workflow.
- The main agent coordinates. Delegate independent research, exploration, design criticism and review when useful; for critical correctness changes request independent review when available. Use built-in explorer/worker or a focused specialist brief. Start with at most three concurrent subagents as a project policy, not a runtime limit. No recursive delegation by default. Do not ask the maintainer to choose agents. If tools are unavailable, work sequentially and disclose the missing independent review.
- Give delegates bounded questions, file ownership, constraints and expected evidence. Prefer read-only investigation; never let concurrent writers edit overlapping files. Main agent integrates and verifies results; majority vote is not proof.
- Research before committing to consequential algorithms or guarantees. Record alternatives, evidence and decisions; ask approval only for protected decisions or material unresolved trade-offs. Do not block routine implementation on approval.
- Stop research when the evidence answers the task's acceptance criteria. When a specific integration question survives source inspection, use a small, isolated feasibility prototype with a stated question, version, command, expected observation and limitation. Keep experiment and model-enumeration scripts in `scripts/research/` and link their run commands and results from the research note.
- Own implementation, reasonable dependencies, API design, testing, roadmap maintenance and local Git branches/commits. Document public API compatibility and dependency trade-offs. Do not change product direction or fundamental guarantees autonomously.

## Backlog and session handoff
- Use `docs/ROADMAP.md` for milestone outcomes and `docs/BACKLOG.md` as the source of truth for task IDs, prerequisites, status, acceptance criteria and evidence. Keep distant milestones coarse. As a milestone approaches, split large tasks into independently verifiable pieces with stable IDs. Preserve the parent acceptance criteria and downstream dependencies.
- On resume, read `docs/CURRENT_STATE.md`, locate its task in the backlog and check the workspace for existing work. Continue an actionable Active task first. Otherwise select a Ready task that unblocks the earliest milestone, using the project's engineering priorities to break ties. Mark a blocked task Waiting with the specific prerequisite or blocker and continue independent Ready work.
- Before starting a task, record what outcome will satisfy it, how to check that outcome and which failure cases matter. Mark work Active when starting. Mark it Done only after its acceptance checks succeed and the backlog links to evidence. Record partial results and outstanding checks explicitly. A finished research task establishes only its stated research result.
- At handoff, reconcile statuses and dependencies in the backlog and update `docs/CURRENT_STATE.md` with the exact resume task, first concrete action, evidence location and material unknowns. Keep rationale in ADRs and detailed results in research notes so a new session can resume from the repository.

## Engineering and verification
- Keep core framework-independent, explicit module boundaries and resource ownership. Prefer simple modern Java, composition and immutable value types where appropriate. No Spring, Lombok or DI framework in the core. Measure before optimizing.
- Define byte ordering, routing, consistency, durability and error semantics before implementation. Treat retries, timeouts, duplicate requests, leader changes, partial failures and native resource cleanup as correctness concerns.
- Protobuf is the primary data API contract; document semantics and SDK examples. Use OpenAPI only for REST interfaces if introduced.
- Run targeted unit tests and integration tests appropriate to changed behavior; distributed changes require multi-node and relevant failure/concurrency checks. Use property tests and linearizability checks where applicable; performance claims require benchmarks. Never claim completion when required verification is missing; report partial status.
- Keep docs current: feature docs describe current behavior, ADRs explain decisions, research captures evidence, and CURRENT_STATE is a concise handoff, not a log. Git is the change history.
- Use scoped commits after verification. Respect existing user changes. Force pushes, destructive resets, history rewriting, and committing secrets, credentials, or other sensitive information are prohibited. Releases and remote publication outside the Git authorization below require explicit maintainer approval. Never bypass sandbox or permission controls.
- Repository artifacts, code and comments use American English. Communicate with the maintainer in Turkish unless requested otherwise.

## Git workflow
- Use [Trunk-Based Development](https://trunkbaseddevelopment.com/). Keep `main` as the integration branch. Integrate small, verified changes frequently. Use short-lived branches for isolated work or review, and integrate them promptly through the repository's branch protection rules. Keep incomplete behavior isolated so `main` remains buildable. Follow the Git authorization below for remote publication.
- The maintainer grants standing authorization to create short-lived branches, commit verified changes, push them to the configured project remote, and merge them through the applicable branch protection rules without separate confirmation. This authorization does not override sandbox controls or authorize release publication.
- Use [Conventional Commits 1.0.0](https://www.conventionalcommits.org/en/v1.0.0/). Write an American English subject in the form `type(scope): description` with an optional scope. Use types that describe the change, such as `feat`, `fix`, `docs`, `test`, `build`, and `chore`. Use `!` or a `BREAKING CHANGE:` footer for breaking changes and describe the compatibility impact. Keep each commit focused and review its staged contents before committing.
