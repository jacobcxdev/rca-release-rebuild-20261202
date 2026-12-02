---
name: rca-contribute
description: Change or review Rust Composable Architecture itself. Use for RCA library code, compiler fixtures, public guides, skills, and qualification tooling in the RCA repository. Not for building an application that depends on RCA.
license: MIT OR Apache-2.0
---

# Contribute to RCA

Work from the RCA checkout under review. Read its `AGENTS.md` and `CONTRIBUTING.md`. Paths below are relative to that checkout.
Use its toolchain, lockfiles, and documentation. A skill from another release does not override them.

## Start at the caller

Name the behaviour a caller can observe and find the test that demonstrates it.
The `crates/rca` directory contains the public facade. The Store and reducer integration live in `crates/rca-core`.
Put independent dependency lookup in `crates/rca-dependencies` and shared value ownership in `crates/rca-sharing`. Neither package depends on the Store.
Keep local SQL transactions and live queries in `crates/rca-sqlite`. Its standalone API does not need a Store. Its `rca` feature owns the integration.
Document save, close, and restart belong in `crates/rca-persistence`. The Tokio adapter and test driver have separate crates.
For a maintained fork under `dependencies/`, read its provenance record before editing. For example, `dependencies/rca-diesel/UPSTREAM.md` names the differences and the tests needed to return to upstream.
Keep that record and the original licence notices with the fork.
Before changing a bound, check both shared and owner-thread APIs. Do not require `Send` or `Clone` from callers unless the public contract needs it.
Before changing a receipt, distinguish mailbox admission, committed state, completion of tracked work, and acknowledgement by an external service.

Choose the smallest test that distinguishes the proposed behaviour from the old behaviour:

| Change | First check |
| --- | --- |
| Keyed child lifetime | Remove a child while a reply is pending. Reuse its ID. Reject the old reply and accept the new one. See `crates/rca-test/tests/shared_keyed_composition.rs`. |
| Cancellation inheritance | Hold the child effect pending. Cancel its inherited or explicit key, then release it. See `crates/rca-core/tests/cancellation_handoff.rs`. |
| A borrow or trait bound | Pair a passing caller with a caller that fails at the intended operation. Use the owning suite in `docs/development/compiler-contract-testing.md`. |
| A warning or deprecation | Keep the old caller compiling with the intended warning. Check that its replacement compiles without the warning. |
| A public path, feature flag, or macro | Build an external consumer with the smallest affected feature set. For facade exports or macro paths, check each affected package with its default import and a Cargo alias. |
| A standalone dependency or sharing type | Pass the type from a standalone library to a caller that imports it from `rca`. No wrapper or conversion is necessary. |
| SQLite transactions or observation | Check committed rows and rollback from an independent connection. Use `crates/rca-sqlite/tests/live_queries.rs` for external writers and subscriber delivery. For feature actions, check replacement in `crates/rca-sqlite/tests/rca_slots.rs`. |
| SQLite models, migrations, or optional macros | Use `tests/downstream-sqlite` for models and migrations. `tests/downstream-sqlite-dsl` has only a renamed `rca-sqlite`. Exercise the expansion there, without adding a driver dependency. Run `scripts/verify-packaged-downstream.sh` on an isolated Linux runner with a memory limit: its nested builds cannot use the macOS watchdog. |
| A runtime adapter | Run its conformance suite. In `crates/rca-tokio/tests/async_cleanup_host.rs`, the peer checks that the local socket closed. This does not prove that a remote service released its resource. |
| A guide or skill | Try the changed decision as its intended reader. See below for installed skills. |

For Markdown, use `CONTRIBUTING.md#how-ci-selects-checks`. An edited package README needs an archive check. New files and observed build or test inputs need full CI, whatever their extension.

On macOS, use the repository's Cargo memory watchdog before compiling. If it stops a build, inspect its receipt. Do not bypass it.
After the focused check, test the affected integration boundaries.
For a performance change, choose a public workload from `docs/development/benchmarking.md` that exercises the affected path. Compare the same completed work, including cleanup.
An allocation count alone does not establish lower latency. See `docs/development/qualification.md` for the release gates.
Keep runner profiles and raw measurements out of the public repository. Report any missing release check. A skipped job is not a fresh result; hosted CI alone does not establish native performance or full production coverage.

## Keep guidance with the contract

If a public contract changes, update its rustdoc, guide or example, and the affected agent instructions together.
For a new derive, show the caller which code it replaces and when to use the manual form.
For a deprecation, state the replacement and any change in behaviour. Record migration steps in `CHANGELOG.md`.

For an agent skill, `scripts/check_public_guidance.rb` checks links and source paths. It does not install the plugin or test the advice.
Install the candidate from the checkout and try it from a separate application or contributor checkout. Give a fresh agent an ordinary task without telling it the answer. Check its code or decision against a real caller, test, or release rule.
If you need to know whether the edit helped, give the same task and inputs to a fresh agent using the previous skill. A skill appearing in the catalogue does not mean it was used.

Use `docs/support.md` for compatibility and `docs/development/releasing.md#review-documentation-and-skills` for the release review.
Documentation publication follows `docs/development/documentation-publishing.md`. A passing PR does not authorise merging, tagging, or publishing.
