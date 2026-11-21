# tools

Repository tooling that is not part of any library.

## hygiene

`tools/hygiene/` holds two git hooks that keep process notes out of the repository. Planning and
review notes live in the gitignored `orchestra` working folders; the code, its comments, the docs
and the commit messages describe the code only.

| File | What it is |
|---|---|
| `pre-commit` | Runs on `git commit` before the message is written. Rejects a staged file whose path is in an `orchestra` folder or is a process file (a change plan, a numbered task note, a brief), and rejects any **added** line that matches a pattern, in the folders listed in `scope`. |
| `commit-msg` | Applies the same patterns to the commit message. Lines starting with `#` are ignored. |
| `patterns` | One extended regular expression per line, each with a comment saying what it catches: tracking ids of the old planning process (question, step, review, task, wave and round numbers, plan references, mutation-test names). Decision ids such as `D-25`, protocol step names and spec references are allowed. |
| `scope` | The folders whose file content is checked, one per line; `./` means files at the repository root. The path rule applies everywhere. |
| `install.sh` | Copies the two hooks into `.git/hooks`. |

### Install

```sh
tools/hygiene/install.sh            # once per clone
tools/hygiene/install.sh --force    # replace hooks that differ
```

It changes no git configuration. Without `--force` it refuses, and installs nothing, if a different
hook is already there.

### When a commit is rejected

The hook prints each hit as `hygiene: <file>:<line>: matches '<pattern>': <text>` (or `commit message
line N`). Reword the line: a comment cites a spec section or a decision in the project's
`internals.md`, never a tracking id. Only removed lines are never checked, so cleaning old text up
always passes.

### Changing the rules

Edit `patterns` or `scope` and commit; the hooks read them at commit time, so no reinstall is needed.
Files under `tools/hygiene/`, `.gitignore` files and `scripts/pack-smoke.mjs` are never content-checked.

### Limits

- A merge without conflicts is not content-checked (git does not run `pre-commit` for it).
- Files git treats as binary are skipped.
- `git commit --no-verify` bypasses both hooks. It is for the repository owner only.
