# Working on Verkstad

The root Cargo package builds one executable. Edit `src/cli.rs` for CLI behavior.

- Start with `cargo check -p verkstad --locked`.
- Use `cargo fmt --all` to format edits and `./scripts/ci` to verify the workspace.
- Keep the pinned toolchain and committed lockfile in sync with intentional toolchain or dependency changes.
- Preserve each checkout’s `target/` between edits. If builds slow down, follow the [build timing procedure](.agents/skills/rust-build-performance/SKILL.md).

See the [shared Rust agent skills](.agents/skills/) for Codex and Claude Code references.
