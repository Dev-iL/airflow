<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Verify an AIR change

## Exercise the mdtest

Use `crates/ruff_linter/resources/mdtest/airflow/`. Extend the existing Markdown file for an existing rule. For a new rule, follow the layout of the nearest file and select its code with `lint.select` in the TOML block. Set `preview = true` for a preview rule. Add a section for the behavior you want to distinguish.

Use `# error: [rule-name]` at the diagnostic line and leave a nearby valid case unannotated. The mdtest rejects unexpected diagnostics on such lines. Put `# snapshot: rule-name` at a representative diagnostic to capture its span, message and, when available, fix. For example, [AIR202's mdtest](https://github.com/astral-sh/ruff/blob/main/crates/ruff_linter/resources/mdtest/airflow/airflow-task-implicit-multiple-outputs.md) asserts mapping-annotation cases, shows the decorator edit, and keeps explicit settings and nested returns clean. See Ruff's [rule testing guide](https://github.com/astral-sh/ruff/blob/main/CONTRIBUTING.md#rule-testing-fixtures-and-snapshots) for assertion syntax.

From the Ruff checkout root, run the file by its path relative to `resources/mdtest`. With a regression test for an existing rule, run it before the fix to see the expected failure. Replace the example path below with your file.

```sh
cargo test -p ruff_mdtest --test mdtest -- \
  airflow/airflow-task-implicit-multiple-outputs.md
```

If you need just one Markdown section, prefix the same command with `MDTEST_TEST_FILTER='Mapping annotations'` or the section name reported on failure. Check that the test output includes your file. To write the inline snapshot after checking the diagnostic, prefix the focused command with `MDTEST_UPDATE_SNAPSHOTS=1`. Inspect the Markdown diff, including the range, message, suggested edit and safety note. Rerun with snapshot updates disabled.

## Verify the Ruff change

Run the focused test again after any implementation or fixture repair. After adding a rule or changing its public metadata or documentation, run `cargo dev generate-all` and inspect the generated changes. Use the target checkout's [contributing guide](https://github.com/astral-sh/ruff/blob/main/CONTRIBUTING.md) and [CI checks](https://github.com/astral-sh/ruff/blob/main/.github/workflows/ci.yaml) for the current workspace checks. From the Ruff checkout:

```sh
cargo fmt --all --check
cargo test --workspace --all-features --locked
cargo clippy --workspace --all-targets --all-features --locked
uvx prek run --all-files
```

## Check real Dags

When the check relies on common import styles or assumptions about real Dag code, scan a checkout containing representative Dags. Use the relevant Airflow release or provider revision and a Ruff binary built from your change. For example, from the Ruff checkout:

```sh
cargo run --bin ruff -- check --no-cache --preview --select AIR202 \
  /path/to/airflow
```

When Ruff CI publishes an ecosystem report, review it as you would a local scan. [Ruff's ecosystem report guide](https://github.com/astral-sh/ruff/blob/main/CONTRIBUTING.md#ecosystem-report)

For each new or changed diagnostic, inspect the source, resolve the actual API and determine whether the flagged behavior occurs. Review proposed edits against the supported releases and dependency versions. Reduce a false positive to a clean mdtest case, refine the check, and rerun the focused test and the scan that found it. Report the revision and paths you scanned, representative findings and any coverage limits.
