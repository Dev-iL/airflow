<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# new-airflow-rule

A Claude Code skill for proposing, extending and implementing Airflow lint rules in Ruff.

## Install from the gist

Download the files from the [canonical gist](https://gist.github.com/Dev-iL/3ee77257fff578b884a0f7492d082093), or clone it with Git.

```sh
git clone https://gist.github.com/3ee77257fff578b884a0f7492d082093.git new-airflow-rule-gist
```

From the download or clone directory, copy the flat files into the layout below. Set `skill_dir` to `~/.claude/skills/new-airflow-rule` for personal use or use the target project's `.claude/skills/new-airflow-rule` directory.

```sh
skill_dir="$HOME/.claude/skills/new-airflow-rule"
mkdir -p "$skill_dir/references"
cp SKILL.md "$skill_dir/SKILL.md"
cp _README.md "$skill_dir/README.md"
cp references_migration.md "$skill_dir/references/migration.md"
cp references_dag-analysis.md "$skill_dir/references/dag-analysis.md"
cp references_verification.md "$skill_dir/references/verification.md"
```

In Claude Code, open your Ruff checkout and invoke `/new-airflow-rule` with the change you want to propose or implement. `SKILL.md` is the entry point, and its relative links use the installed paths.

## Maintain the skill

Resolve content edits in the gist. Keep guidance with the decision it serves and link to the Ruff implementation or test that supports it. Verify examples and commands against the upstream checkout you are targeting.

[Dev-iL/airflow PR #1](https://github.com/Dev-iL/airflow/pull/1) presents the canonical revision for review. Its `.claude/skills/new-airflow-rule/` directory uses the installed filenames above.
