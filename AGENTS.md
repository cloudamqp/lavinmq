LavinMQ: message queue and streaming server (AMQP 0-9-1, MQTT 3.1.1) in Crystal.

## Commands
- `make test SPEC=spec/foo_spec.cr` — one spec (iterate with this); `make test` — full suite in parallel processes, once at the end
- `make lint`; `crystal tool format`
- `make bin/lavinmq CRYSTAL_FLAGS=` — debug build; `bin/lavinmq --data-dir ./tmp/data --debug` — run
- Frontend (views/, static/js/): `make views`, then `make test-frontend [SPEC=spec/frontend/foo.spec.js]` against a running server
- `crystal env CRYSTAL_PATH` — stdlib sources; read them instead of guessing APIs

## Architecture
- Clustering: one leader replicates to followers; Raft election; only ISR members can be promoted.
- Stream queues retain messages with per-consumer offsets.
- views/ generates static/*.html; HTTP API docs in openapi/ and static/docs/.
- Storage layout and internals: CONTRIBUTING.md.

## Rules
- No allocations, per-message fibers, or polling in hot paths (publish, delivery, MessageStore).
- Message data is mmap'd segments exposed as raw Pointers; reading after the mmap closes segfaults rather than raising.
- New code and refactors must be thread safe: avoid unprotected shared mutable state. Do not copy the single-thread assumptions that some existing code still has.

## Code style
- Lead with the happy path when the condition does the work: `x = fetch || return`, `do_this_thing || return false`, not `return false unless do_this_thing`. Plain state checks (`return unless @closed`) are fine.
- Don't wire classes together with callbacks, like `item = Item.new; item.on_pressure = ->handle_pressure`. Pass the owner in, `Item.new(self)`, and let `Item` call `@parent.handle_pressure`: a direct call is easier to follow and review than a stored proc. The two-way reference is fine; Channel ↔ Client and Queue ↔ VHost work this way.
- When a hook is unavoidable (C/GC/signal callbacks, where there is no owner to pass), register it with a block, like `ctx.on_server_name { |hostname| ... }` (`src/stdlib/openssl_on_server_name.cr`), not a proc setter like `ctx.on_server_name = ->(hostname : String) { ... }`. If only the function pointer is kept, raise when `block.closure?` is true.

## Specs
- `make test` runs examples in several processes at once: use port 0 and `with_datadir` or the per-example data dir, never fixed ports or paths. `unused_port` picks one for a process that can't take port 0.
- Bug fixes get a regression spec that fails before the fix. New behavior gets specs only where it could plausibly break (protocol semantics, persistence/recovery, concurrency).
- Prefer one spec that walks through a scenario and asserts along the way over many specs that each repeat the setup to check one thing; each server start costs time. Extend existing spec files rather than adding new ones.
- To record calls or inject failures, subclass the real class in the spec, override the method and have the spec create or pass in that instance (see `FailingDropQueue` in `spec/queue_policy_churn_spec.cr`). If the code creates the object itself, reopen the class and wrap the method with `previous_def` instead, with any injected failure behind a class-level flag that the spec resets in an `ensure` (see `fail_next_create` in `spec/api/queues_spec.cr`). Don't add an abstract class, interface or injection point to `src/` only for a spec.

## Docs
- Describe user-facing features in docs/.
- When you write CHANGELOG.md for a release, order each section (Added, Changed, Fixed) by user impact, most impactful first. New features, behaviour changes users must act on, and fixes for data loss, crashes or a stopped broker go before performance tweaks, metrics, management UI polish and build or packaging changes.

## Git
- Branch names describe the change in kebab-case, e.g. `fix-queue-ttl-overflow`; rename a generated branch name with `git branch -m` before the first push.
- Write commits, PR descriptions and comments as the person you work for: never change git `user.name`/`user.email` or pass `--author`, and add no AI attribution (Co-Authored-By trailers for the agent, "Generated with" footers).

## Labels
- `backport-X.Y.x` (e.g. `backport-2.12.x`) on a PR or issue: the fix is planned for a patch release from the `vX.Y.x` branch. It does not mean the fix is released.
- `released-in-X.Y.Z` (e.g. `released-in-2.12.1`) on a PR: that release contains the PR. Only add it when you make the release, with the version bump commit, to every PR in the release; create the label if it is missing.
