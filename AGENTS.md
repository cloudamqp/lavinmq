LavinMQ: message queue and streaming server (AMQP 0-9-1, MQTT 3.1.1) in Crystal.

## Commands
- While iterating, run one or more spec files in a single process with `make test SPEC='spec/queue_spec.cr spec/message_store_spec.cr'`.
- For code changes, run `make test` once at the end for the full Crystal suite in parallel. Skip it for documentation-only changes.
- `make format` checks Crystal formatting. `crystal tool format <files>` fixes formatting in the specified files.
- `make lint` checks Crystal, `make lint-js` checks JavaScript, and `make lint-openapi` checks the HTTP API documentation.
- `make bin/lavinmq CRYSTAL_FLAGS=` — debug build; `bin/lavinmq --data-dir ./tmp/data --debug` — run
- For frontend changes, run `make views`, then `make test-frontend` against a running server. Use `make test-frontend SPEC=spec/frontend/queue.spec.js` for one file.
- `crystal env CRYSTAL_PATH` — stdlib sources; read them instead of guessing APIs

## Architecture
- One leader replicates to followers. Leader election uses etcd (default) or built-in Raft. Only members of the in-sync replica set (ISR) can be promoted.
- Stream queues retain messages with per-consumer offsets.
- views/ generates static/*.html; HTTP API docs in openapi/ and static/docs/.
- Storage layout and internals: CONTRIBUTING.md.

## Rules
- No allocations, per-message fibers, or polling in hot paths (publish, delivery, MessageStore).
- Message bodies and headers point into mmap'd segments. Reading them after unmapping can segfault. Use the envelope from `MessageStore#shift?` only while holding the store lock. For delivery outside the lock, use `shift_with_lease?` and keep all access to the mapped data inside its block.
- New code and refactors must be thread safe: avoid unprotected shared mutable state. Do not copy the single-thread assumptions that some existing code still has.

## Code style
- Lead with the happy path when the condition does the work: `x = fetch || return`, `do_this_thing || return false`, not `return false unless do_this_thing`. Plain state checks (`return unless @closed`) are fine.
- Don't wire classes together with callbacks. Pass the owner in (`Item.new(self)`) so calls like `@parent.handle_pressure` are easy to trace. Two-way references are fine (Channel ↔ Client, Queue ↔ VHost).
- For unavoidable hooks (C, GC, signals), register a block like `ctx.on_server_name { |hostname| ... }` (`src/stdlib/openssl_on_server_name.cr`). Avoid proc setters. If only the function pointer is kept, raise when `block.closure?` is true.

## Specs
- `make test` runs specs in parallel processes. Avoid fixed ports and paths. Use `with_datadir` or the per-example data dir.
- Use `unused_port` when you need the port number before binding or must rebind the same port after a restart. For a listener you bind once, pass `0` and read `local_address.port` from the open socket.
- For asynchronous assertions, use `wait_for { ... }` or `should_eventually(be_true) { queue.closed? }` from `spec/spec_helper.cr`. Avoid fixed sleeps unless elapsed time is part of the behavior under test.
- When the parallel suite fails, use the rerun command printed by `spec/run_parallel.sh` to repeat the failed process's examples with the same seed.
- Bug fixes get a regression spec that fails before the fix. New behavior gets specs only where it could plausibly break (protocol semantics, persistence/recovery, concurrency).
- Prefer one spec that walks through a scenario and asserts along the way over many specs that each repeat the setup to check one thing; each server start costs time. Extend existing spec files rather than adding new ones.
- To record calls or inject failures, override the method in a spec subclass (see `FailingDropQueue` in `spec/queue_policy_churn_spec.cr`). Keep test-only abstractions and injection points out of `src/`.
- If production code creates the instance, reopen the class in the spec and wrap the method with `previous_def`. Gate failures behind a class-level flag and reset it in `ensure` (see `fail_next_create` in `spec/api/queues_spec.cr`).

## Docs
- Describe user-facing features in docs/.
- Edit `CHANGELOG.md` only when making a release. Order each section by user impact, most impactful first. New features, behaviour changes users must act on, and fixes for data loss, crashes or a stopped broker go before performance tweaks, metrics, management UI polish and build or packaging changes.

## Git
- Branch names describe the change in kebab-case, e.g. `fix-queue-ttl-overflow`; rename a generated branch name with `git branch -m` before the first push.
- Write commits, PR descriptions and comments as the person you work for: never change git `user.name`/`user.email` or pass `--author`, and add no AI attribution (Co-Authored-By trailers for the agent, "Generated with" footers).
- Follow `.github/pull_request_template.md`. The PR description becomes the squash commit message. Put reviewer-only notes in PR comments.
- In the PR's `### Changelog` section, write one user-facing entry starting with `Added`, `Changed`, `Removed` or `Fixed`. Write `None` for internal changes. For a rebase merge, copy the section into one commit message.

## Labels
- `backport-X.Y.x` (e.g. `backport-2.12.x`) on a PR or issue: the fix is planned for a patch release from the `vX.Y.x` branch. It does not mean the fix is released.
- `released-in-X.Y.Z` (e.g. `released-in-2.12.1`) on a PR: that release contains the PR. Only add it when you make the release, with the version bump commit, to every PR in the release; create the label if it is missing.
