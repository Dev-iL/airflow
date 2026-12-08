<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Airflow migration rules

Identify the changed API and the release that removed, moved or deprecated it. Check the public documentation and the relevant Airflow tags or provider changelog. Record the replacement, when it becomes available, and any minimum Task SDK or provider version separate from the Airflow core version.

## Choose the rule and matching paths

Use the current `codes.rs` and the nearest implementation to find an existing diagnostic whose scope and wording fit. The AIR number identifies that rule. For example, [AIR303](https://github.com/astral-sh/ruff/blob/main/crates/ruff_linter/src/rules/airflow/rules/function_signature_change_in_3.rs) is a stable signature-change rule as of Ruff 0.16.0, with semantic category `Pedantic`. [AIR304](https://github.com/astral-sh/ruff/blob/main/crates/ruff_linter/src/rules/airflow/rules/runtime_value_in_dag_or_task.rs) checks dynamic values in Dag and task constructor arguments, including SDK constructors and decorators.

Resolve imported names with `semantic.resolve_qualified_name`. Match the exact path segments for a specific API so aliases work and unrelated objects with the same name stay clean. Use the import paths affected by the change, including SDK paths when the changed behavior applies there. Check the nearest rule's dispatch for the AST forms it needs, such as a bare imported name, an attribute access or a call. [AIR321](https://github.com/astral-sh/ruff/blob/main/crates/ruff_linter/src/rules/airflow/rules/moved_in_3_1.rs) is an exact-name and import-edit example.

## Handle compatibility and fixes

- **Guarded fallbacks.** When the rule supports code that tries a newer API and falls back to the old one, reuse `is_guarded_by_try_except` in [Airflow helpers](https://github.com/astral-sh/ruff/blob/main/crates/ruff_linter/src/rules/airflow/helpers.rs). It checks for the corresponding replacement in the `try` and the old name or attribute in the handler. It recognizes import errors for imported names and `AttributeError` for attribute access. Cover the supported fallback and an unguarded use. See the Compatibility import section in [AIR302's mdtest](https://github.com/astral-sh/ruff/blob/main/crates/ruff_linter/resources/mdtest/airflow/airflow3-moved-to-provider.md).
- **Availability and safety.** Decide independently when a fix exists and whether it preserves behavior in the user's environment. [AIR302](https://github.com/astral-sh/ruff/blob/main/crates/ruff_linter/src/rules/airflow/rules/moved_to_provider_in_3.rs) communicates provider package minimums. AIR321 can offer an unsafe move from `airflow.utils.task_group.TaskGroup` to `airflow.sdk.TaskGroup`, which requires `apache-airflow-task-sdk>=1.1.0`. It gives guidance without an edit when a name moved into an internal module. For import fixes, use the local reference returned by [Ruff's importer](https://github.com/astral-sh/ruff/blob/main/crates/ruff_linter/src/importer/mod.rs). Include a case where the replacement is already imported under an alias, and check that the fix uses that alias. Document what makes an edit unsafe.
