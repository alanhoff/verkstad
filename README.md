# Verkstad

Verkstad is an autonomous software factory. It runs Codex and Claude turns in local Docker containers for Linear issues, GitHub issues, pull requests, and CSV rows. Each workflow selects and filters its source and names the agent that owns each run. Verkstad runs one agent at a time per issue; the owner uses Verkstad tools to update status, schedule work, or ask a blocking question. Source and Git credentials stay on the host.

```sh
rustup toolchain install
cargo build --locked
target/debug/verkstad --help
./scripts/ci
```

The [setup guide](docs/setup.md) covers workflow configuration, credentials, job images, MCP servers and operator commands.

## License

Verkstad is licensed under the [ISC License](LICENSE).
