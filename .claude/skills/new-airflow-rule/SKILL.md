---
name: new-airflow-rule
description: Propose, extend, or implement AIR lint rules for Apache Airflow in Ruff. Use for new AIR rules, changes to an existing Airflow rule, or verification of Airflow migration and Dag diagnostics.
---
<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Author Airflow lint rules in Ruff

Start with one example that should produce a diagnostic and a similar one that should stay clean. Identify the Airflow releases and APIs relevant to those examples. Find the closest merged rule in the Airflow section of [`codes.rs`](https://github.com/astral-sh/ruff/blob/main/crates/ruff_linter/src/codes.rs) and read its implementation and mdtests in your target checkout. Ask for missing information when it changes the rule's scope or expected behavior.

## Choose the route

- **Propose a rule or expand a rule's scope.** Check Ruff issues and closed PRs for prior decisions. Follow the [rule proposal guide](https://github.com/astral-sh/ruff/blob/main/docs/rule-proposals.md) for the name, semantic category and examples. For a migration, use [Migration rules](references/migration.md) to establish when the API changed and whether an existing rule covers it. If maintainers are still deciding the scope, give the contributor the evidence and the question to resolve before implementing. For example, the proposed AIR322 was closed unmerged while Ruff awaited Airflow maintainer input on the exception move. Use the [existing issue](https://github.com/astral-sh/ruff/issues/27472) and [PR discussion](https://github.com/astral-sh/ruff/pull/29459#issuecomment-6269713337) to pick up that decision.
- **Extend an existing rule within its scope.** Preserve its code, semantics and diagnostic contract. Add the smallest case to its existing mdtest that reproduces the gap. If the existing rule's message or fix would be wrong for the new case, establish the scope through the proposal route.
- **Implement an accepted new rule.** Follow Ruff's [new rule instructions](https://github.com/astral-sh/ruff/blob/main/CONTRIBUTING.md#example-adding-a-new-lint-rule). Name the flagged pattern so it reads as something you can ignore. Use the agreed semantic `Category` and `preview_since = "NEXT_RUFF_VERSION"` in `#[violation_metadata(...)]`. If the design calls for an AIR code, check the Airflow entries in `codes.rs` for availability and register it there. Add and re-export the module in `rules/airflow/rules/mod.rs`. Wire the rule at the relevant checker hook behind `checker.is_rule_enabled(...)`.

## Implement and verify

- **API deprecation, removal, move or signature change.** Read [Migration rules](references/migration.md) before changing qualified-name matches, compatibility guards or import fixes.
- **Dag or task behavior.** Read [Dag and task analysis](references/dag-analysis.md) for checker dispatch, execution context, inherited operator arguments and AST traversal.
- **Tests and real-world findings.** Read [Verification](references/verification.md) for the AIR mdtest harness, generated outputs and ecosystem checks.

Search the Airflow rules and `helpers.rs` for an existing predicate or fix before writing one. Follow the neighboring rule's checker and diagnostic APIs. For Airflow-specific AST checks, use the existing `seen_module(Modules::AIRFLOW)` guard before resolving names. Use **Dag** for the workflow and code formatting for `DAG` and `@dag`. Use the rule proposal guide's documentation sections and describe the consequence the user can observe.

Under [Astral's AI policy](https://github.com/astral-sh/.github/blob/main/AI_POLICY.md), help with local investigation, implementation and tests. The human contributor decides what to submit, understands and explains the change in their own words, and writes issues, PR descriptions and maintainer replies.
