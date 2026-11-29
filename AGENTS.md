# Working on Verkstad

The root Cargo package builds one executable. Edit `src/cli.rs` for CLI behavior.

- Start with `cargo check -p verkstad --locked`.
- Use `cargo fmt --all` to format edits and `./scripts/ci` to verify the workspace.
- Keep the pinned toolchain and committed lockfile in sync with intentional toolchain or dependency changes.
- Preserve each checkout’s `target/` between edits. If builds slow down, follow the [build timing procedure](.agents/skills/rust-build-performance/SKILL.md).

See the [shared Rust agent skills](.agents/skills/) for Codex and Claude Code references.

## Pull request branches and commits

- Name the source branch `<type>/<slug>`, for example `ci/7-semantic-pr-gate`. Use lowercase letters and digits in the slug, with single hyphens between words.
- Start every incoming commit with a Conventional Commit subject of the form `<type>(<scope>)!: <description>`. The scope and breaking-change marker (`!`) are optional. Use the same slug format for the scope and write a nonblank description. Commit bodies and trailers are allowed. Examples include `ci: add semantic PR gate` and `fix(api)!: reject empty requests`. [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/)
- The allowed types for both branches and commits are `build`, `chore`, `ci`, `docs`, `feat`, `fix`, `perf`, `refactor`, `revert`, `style`, and `test`.
- Reword the latest commit with `git commit --amend` or earlier commits with `git rebase -i`. If the source branch needs a different name, push a compliant branch and open a replacement pull request.
