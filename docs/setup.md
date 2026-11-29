# Install and operate Verkstad

## Start a foreground installation

Use a Linux account with Git and access to a local Docker Engine Unix socket. Install the Docker Buildx plugin to build the job images. Building the supervisor requires rustup, a C compiler and linker, pkg-config and OpenSSL development headers. On Debian, `build-essential`, `pkg-config` and `libssl-dev` provide the native build dependencies. On WSL2, keep the database and workspaces on the Linux filesystem. The Docker daemon must see the same host paths as the supervisor.

Build the executable and job images from the Verkstad checkout.

```sh
rustup toolchain install
./docker/build-providers
cargo install --path . --locked
```

The provider build compiles the in-image shell helper from this checkout. To check the image with a running local Docker Engine, run `cargo test --locked --test shell_helper shipped_provider_image_runs_helper_as_job_user -- --ignored`.

Verkstad uses `$XDG_CONFIG_HOME/verkstad/verkstad.local.yaml` when `XDG_CONFIG_HOME` is an absolute path, and `~/.config/verkstad/verkstad.local.yaml` otherwise. Use `--config PATH` to select another installation. Run `init`, `run`, and operator commands from any working directory.

Place a private `.env` next to the selected YAML and set its file mode to `0600`, or supply variables through the supervisor's process environment. Use `--env-file PATH` to select a file elsewhere. Process variables take precedence over file values. Relative workflow, agent file, storage and template paths resolve from the main YAML. Agent instruction and skill paths are relative to the agent file. CSV paths are relative to the workflow file. [Example environment file](../.env.example)

| Variable in the shipped configuration | Purpose |
| --- | --- |
| `LINEAR_API_KEY` | Linear source credential and token for the Linear MCP server if listed by an agent. Needs permission to read issues, set statuses and write comments. Repairing missing statuses also needs permission to create workflow states. |
| `LINEAR_TEAM_ID` | Optional team UUID for `init --source linear`. |
| `GITHUB_TOKEN` | Default GitHub source token, GitHub MCP token, and git transport token. Source operations need labels and comments; the Issues source also closes and reopens issues. Repair needs permission to create repository labels. |
| `GITHUB_REPOSITORY` | Optional `owner/repository` for the generated repository hint and the GitHub source. |
| `OPENAI_API_KEY`, `ANTHROPIC_API_KEY` | Credentials for the two shipped agent profiles. The Codex CLI receives its key under `CODEX_API_KEY`. |
| `GIT_AUTHOR_NAME`, `GIT_AUTHOR_EMAIL` | Optional commit identity written into each job's git configuration. |
| `VERKSTAD_MCP_TOKEN` | Optional operator token for the Verkstad MCP server. [Give agents MCP servers](#give-agents-mcp-servers) |

Choose a source when initializing. Init writes configuration and templates, not source data.

```sh
verkstad init --source linear  # or github_issues, github_prs, csv
verkstad config validate
verkstad doctor --fix
verkstad doctor
```

To keep an installation in the previous setup directory, use `--config ~/.local/share/verkstad/verkstad.local.yaml` on supervisor and operator commands. To adopt the new default, stop the supervisor and copy the YAML, `.env` if present, and its workflow, agent and template files into the default configuration directory. In the copied YAML, point `storage.database` and `storage.workspace_root` at their original absolute paths. Update any relative CSV or provider state paths that refer to data left in the previous directory. Restart with `verkstad run`.

Review the generated workflow, repository hints and `runtime.max_active_issues`. List the workflow files to enable in the main YAML:

```yaml
workflows:
  - ./workflows/linear.yaml
```

Each workflow owns its connection settings under `source.config`. These examples show the four shipped sources.

**[Linear](../config/workflows/linear.yaml)**

```yaml
id: linear-delivery
source:
  type: linear
  config:
    endpoint: https://api.linear.app/graphql
    auth: {kind: api_key, env: LINEAR_API_KEY}
    poll_seconds: 30
    reconciliation_seconds: 300
    page_size: 50
    teams:
      - key: ENG
        statuses: {working: In Progress, blocked: Blocked, scheduled: Scheduled, done: Done}
  filter:
    all:
      - {field: team_key, op: eq, value: ENG}
      - {field: label_name, op: eq, value: agent-ready}
orchestrator: delivery-agent
```

Use `source.config.auth.kind: oauth` for a bearer token. Init can discover the team's key and status names if you supply `LINEAR_TEAM_ID` and `LINEAR_API_KEY`. Supply your own team mapping if those values are omitted.

**[GitHub Issues](../config/workflows/github-issues.yaml)**

```yaml
id: github-issues-delivery
source:
  type: github_issues
  config:
    repository: example/repository
    token_env: GITHUB_TOKEN
    poll_seconds: 30
    statuses: {working: "verkstad:working", blocked: "verkstad:blocked", scheduled: "verkstad:scheduled"}
  filter:
    all:
      - {field: label, op: eq, value: agent-ready}
orchestrator: delivery-agent
```

**[GitHub pull requests](../config/workflows/github-prs.yaml)**

```yaml
id: github-prs-delivery
source:
  type: github_prs
  config:
    repository: example/repository
    token_env: GITHUB_TOKEN
    poll_seconds: 30
    statuses: {working: "verkstad:working", blocked: "verkstad:blocked", scheduled: "verkstad:scheduled"}
  filter:
    all:
      - {field: label, op: eq, value: agent-ready}
      - {field: draft, op: eq, value: false}
orchestrator: delivery-agent
```

For either GitHub source, init leaves the placeholder if `GITHUB_REPOSITORY` is unset. Set the actual repository before running doctor. The default endpoint is `https://api.github.com` and the reply needle is `ANSWER:`. Both are configurable under `source.config`. Both sources filter by label, assignee, author, milestone, creation time and update time. Pull requests also support `base`, `head` and `draft`.

**[CSV](../config/workflows/csv.yaml)**

```yaml
id: csv-delivery
source:
  type: csv
  config:
    path: ./work.csv
    poll_seconds: 30
orchestrator: delivery-agent
```

Use a writable CSV file on the supervisor host. It must have `id`, `title`, `status`, `question` and `answer` columns; `body` is optional. IDs are unique and non-empty. Other columns are included in the turn input and preserved. Filters can use any column with `eq` or `in` on strings, or `is_null` for an empty cell. Verkstad changes only `status`, `question` and `answer` on the rows it claims. Saving an old copy from a spreadsheet program can overwrite those changes.

An omitted or empty `workflows` list pauses intake and prevents new turns. A workflow without a filter matches every open item within its source scope. If enabled workflows of the same type on the same remote match an unclaimed item, Verkstad reports the workflow IDs and claims nothing. Reloading does not change a run's owner or agents; polling and source writes use the active workflow settings.

Run `verkstad run` in the foreground. Use `verkstad status` to see issues and their running turns. Press Ctrl-C or send SIGTERM for a supervised shutdown, which interrupts the running turns.

## Configure the workflow sandbox

Add `sandbox.config` to a workflow to prepare its provider images or share host directories with its agent turns.

```yaml
sandbox:
  config:
    setup:
      - file: ./setup/install_rust.sh
        run_as: root
    volumes:
      - type: bind
        source: ./my-local-folder
        target: /usr/share/nginx/html
        read_only: true
```

Both lists are optional. Relative script and source paths resolve from the workflow YAML file. Setup scripts need a shebang identifying an interpreter in the provider image. Verkstad pins the script bytes when it loads the configuration. Reloading a changed script or mount definition applies it to newly claimed issues.

The first turn of an issue run prepares its provider base image by running the setup scripts in order. `run_as: user` is the default and uses the turn's workspace UID and GID. Use `run_as: root` for installation inside the preparation container. Install shared tools in image paths visible to the agent, such as `/usr/local/bin`. Each distinct base image used by the run gets its own preparation. Resumed and retried turns reuse successful steps for that image. Setup uses the profile's resource limits and the configured job timeout. Check `verkstad logs TURN_UUID` for a setup script's stdout and stderr after a failed exit.

Bind sources must be existing folders on the Docker host. Choose an absolute container target outside Verkstad's managed workspace and provider paths. Bind mounts are read-only by default. Set `read_only: false` to let agent turns write to a host folder with the workspace user's permissions. Agent turns receive the configured bind mounts and credentials after preparation finishes. Issue cleanup removes the run's prepared images. A reopened issue whose images were cleaned prepares its images again.

## Status, replies and source health

The run owner calls `verkstad.set_status` with `working` on the first turn and after it resumes. `block`, `schedule` and `finish` set `blocked`, `scheduled` and `done` in the source during the tool call. The run changes state only after a clean exit. Verkstad does not move source statuses on its own.

| Source | How to reply to a blocking question | What done looks like |
| --- | --- | --- |
| Linear | Reply in the question's thread. | The configured done status. |
| GitHub Issues | Post a later conversation comment containing `ANSWER:`, or the configured needle. Matching is case-sensitive. | The issue closes as completed. |
| GitHub pull requests | Post a conversation comment containing the needle. Reviews and their inline comments do not count. | The pull request must already be closed. Verkstad does not merge or close it. |
| CSV | Fill in the row's `answer` cell. Verkstad clears it when it posts a new question. | The `status` cell reads `done`. |

`verkstad doctor` reports source findings before it checks storage or Docker. `verkstad doctor --fix` creates missing Linear statuses, GitHub status labels, or a missing CSV file and its control columns. It does not correct an unknown team, missing token permissions, malformed row IDs or invalid filter columns. Source repairs can run while the supervisor holds the storage lock; any subsequent storage lock error does not undo the repairs.

A supervisor refuses new or changed workflows with source findings. After startup, a workflow with findings stops claiming issues and starting turns; running turns can finish. The supervisor rechecks healthy sources every five minutes and sources with findings every 30 seconds. Inspect holds with `verkstad status`.

## Scope credentials per installation

Keep source and git credentials on the supervisor host. CSV itself needs no token. A workflow only requires its own source credentials; configured profiles, listed MCP servers and git transport require their respective credentials as well. Limit the [Linear API key](https://linear.app/docs/api-and-webhooks#api-keys) to the teams the installation serves and the permissions its agents need. Select only the target repositories and necessary permissions on the [fine-grained GitHub token](https://docs.github.com/en/authentication/keeping-your-account-and-data-secure/managing-your-personal-access-tokens#creating-a-fine-grained-personal-access-token). Require pull requests and passing checks on each base branch. Workflow filters and repository hints don't restrict what a token can access.

Workflows can name different credential variables. If they need separate job or git permissions, run them in separate installations. Give each its own config, private environment file and scoped credentials. Use separate `storage.database` and `storage.workspace_root` paths and separate `gateway.listen` addresses with matching `gateway.container_url` values. Set source scopes and filters so no issue matches both installations. Each supervisor only checks for overlapping workflows within its own installation.

### Codex ChatGPT authentication

Use `auth: {kind: chatgpt}` under a Codex profile to sign in with a ChatGPT account instead of an API key. Codex uses the account's plan and workspace permissions. Generated configurations still default to API-key auth. Verkstad does not use or modify the host's Codex login.

**Upgrading from `bridge`:** Use the previous Verkstad release with the old auth configuration and set `workflows: []` to stop new work. Run it to reconcile any unfinished bridge turns and their cleanup, then stop it before opening the installation with the new binary. If migration reports blocking turn IDs, it has not changed the database; use the previous release to finish reconciliation and cleanup, then retry. Replace `bridge` with `chatgpt` in the YAML, and restore your workflow list before restarting. The upgrade does not import the old login or change any host Codex files.

1. Enable [device code login](https://learn.chatgpt.com/docs/auth#preferred-device-code-authentication-beta) in ChatGPT security settings, or have your workspace admin enable it.
2. Stop the supervisor. Set the profile's auth in the selected configuration:

   ```yaml
   profiles:
     codex:
       auth: {kind: chatgpt}
   ```

3. As the supervisor user, run `verkstad profile login codex`. Use `--config PATH` if needed, and replace `codex` with the profile ID if it differs. The configured Codex image prints a URL and one-time code. Open the URL in a browser and approve the login for the intended account and workspace.
4. Once the command reports that the login was saved, run `verkstad doctor --profile codex` and start the supervisor. To sign in again, stop the supervisor first and repeat `profile login`. An unsuccessful or cancelled sign-in leaves the previous stored login in place.

Each profile has a separate login at `<database-path>.profiles/<profile-id>/auth.json`. Codex writes refreshes there while keeping each issue's configuration and sessions separate. Verkstad queues turns that share a login, while other profiles can run concurrently. Use this mode only for trusted workflows: processes in a turn can read and change that profile's login.

## Commands during a run

| Command | What to inspect or change |
| --- | --- |
| `verkstad status ISSUE` | Source, display identifier and URL; source status, Verkstad state, wake time and recent turns. Omit the issue to list all issues; use `--state waiting` to filter. |
| `verkstad turns ISSUE --state succeeded --limit 1` | Find a previous turn. Use `--before TURN` to page backwards. |
| `verkstad logs TURN` | A turn's final message, retained stdout and stderr, and metadata. Obtain its ID from status or turns. |
| `verkstad logs TURN --tail 20 --follow` | Follow a running turn's provider streams; Ctrl-C stops viewing without stopping the turn. |
| `verkstad shell TURN` | Open a fresh shell in the running turn; exit it to return to your terminal. |
| `verkstad shell-receipt SESSION` | Check whether a shell session's cleanup is confirmed. |
| `verkstad cp --issue ISSUE remote:/workspace/artifacts/report.md ./report.md` | Copy a retained regular file to a new local path. Reverse the operands to import into an idle workspace. |
| `verkstad cp --issue ISSUE -r ./results remote:/workspace/artifacts/results` | Import a directory tree into a new retained workspace path. |
| `verkstad cp --issue ISSUE -r remote:/workspace/artifacts/results ./results` | Export a retained directory tree to a new local path. |
| `verkstad cp-receipt OPERATION` | Check the durable status of an import after a lost response. |
| `verkstad cp-recover OPERATION` | Retry reconciliation of an interrupted import after checking its receipt. |
| `verkstad pause ISSUE_UUID` | Stop the running turn and hold the issue. Its declared step is lost. |
| `verkstad resume ISSUE_UUID` | Resume a paused issue, preserving any outstanding schedule or blocking question. |
| `verkstad cancel ISSUE_UUID` | Stop the running turn and future work for the issue. |
| `verkstad config reload` | Validate and install edits. Existing runs keep their pinned workflow and agent definitions, and use active installation settings. |
| `verkstad cleanup ISSUE_UUID --confirm` | Remove a finished issue's native state, job directories and caches. |

Add `--json` for machine-readable output. Interactive shells require a terminal and do not support `--json`.

An issue can be specified by its UUID, exact source identifier (such as `owner/repo#22`), or source URL. Quote identifiers containing `#` in the shell. Turn commands accept a full UUID or an unambiguous prefix of at least eight characters; ambiguous references list the matching IDs.

A shell runs as the job user in `/workspace`. It needs a running supervisor and a turn started with the current provider image and receipt mount. The client prints a session ID; use `shell-receipt` with the same configuration to check whether cleanup has been confirmed.

Live following requires the supervisor and launch-time redaction history. It supports environment credentials and API-key-only Codex credential files. Refreshable credentials and older turns without launch-time history are rejected for live viewing; use retained logs after the turn ends. Add `--json` with `--follow` for one event per line.

Issue copies accept regular files under `/workspace/artifacts` and `/workspace/repos` and require a new destination by default. `--overwrite` permits atomic replacement of an existing regular file without hard links. Recursive copies with `-r` require a fresh directory destination; they reject symbolic links, hard links, special files, non-UTF-8 names and paths through links or mount points without following them. Trees are limited to 4,096 entries, 64 levels, 12 MiB of file data and a 16 MiB encoded transfer. Live-turn copy is not yet available. Avoid concurrently changing the local source during a copy or a local export destination while replacing it. Imports and recursive exports require a running supervisor and a verified idle workspace. The CLI prints an operation ID before uploading; once it sends the commit message, the import can finish even if the connection drops. Use `cp-receipt` with that ID before retrying. A `preparing` receipt identifies any temporary path that needs inspection before `cp-recover`; keep the reservation until recovery succeeds.

The default `storage.retain_workspaces: true` requires an explicit cleanup. Set it to `false` to reclaim a done or cancelled issue's caches automatically. Both paths keep the repositories, artifacts, scratchpad, session archives and each turn's retained output.

## Define agents

List each agent's YAML file under `agents` in the main configuration.

```yaml
agents:
  - ./agents/delivery-agent.yaml
  - ./agents/code-agent.yaml
  - ./agents/review-agent.yaml
```

Every file defines one agent with a unique `id`. Use that ID in a workflow's `orchestrator` field to assign its owner. An agent can own one run and take ordinary turns in another. Codex receives the instructions file as developer instructions. Claude adds it at the end of its system prompt.

Set `model`, `reasoning` or both in the agent file to override the corresponding profile defaults. Omit a field or set it to `null` to inherit the profile setting. This example configures the Claude-backed agent in `agents/code-agent.yaml`.

```yaml
id: code-agent
description: Make and check a repository change.
profile: claude
instructions_file: ./prompts/code-change.md
skills: []
mcp_servers: [verkstad, github]
model: sonnet
reasoning: high
```

Existing `roles_files` entries still load. To migrate, move each entry from the old `roles` map into its own file and set `id` to the old map key. Keep the agent's relative instruction and skill paths valid from the new file. Move any shared MCP server definitions to `mcp_servers` in the main configuration, list the new paths under `agents`, and remove the migrated `roles_files` entries.

## Give agents MCP servers

The supervisor runs one HTTP listener, the gateway, for its job containers. The `gateway` block in the main YAML configures it.

```yaml
gateway:
  listen: 127.0.0.1:7411
  container_url: http://host.docker.internal:7411
  operator_token_env: VERKSTAD_MCP_TOKEN
```

`listen` is the address the supervisor binds. `container_url` is the same listener as a job container reaches it. Docker Desktop resolves `host.docker.internal` to the host. A container on a native Linux engine cannot reach the host's loopback, so set `listen` to the bridge gateway address there, for example `172.17.0.1:7411`, and keep `host.docker.internal` in `container_url`. Verkstad maps that name to the bridge gateway for every job. A changed `gateway` block takes effect at the next `verkstad run` once no turn is unfinished. Until then the supervisor keeps the old block.

Register shared HTTP MCP servers under `mcp_servers` in the main configuration.

```yaml
mcp_servers:
  linear:
    url: https://mcp.linear.app/mcp
    bearer_token_env: LINEAR_API_KEY
```

List the servers each agent can use under `mcp_servers` in its file, for example `mcp_servers: [verkstad, linear]`.

A server URL uses `https://`, or `http://` on loopback. The gateway sends the value of `bearer_token_env` as `Authorization: Bearer`, and the token stays on the host. Each turn receives its own `VERKSTAD_TOKEN`, which ends when the turn is finalized. The CLI reaches `<container_url>/mcp/<name>` with that token. Of the job's headers the gateway forwards only `Accept`, `Content-Type`, `Last-Event-ID`, `User-Agent` and `Mcp-*`.

`verkstad` names the built-in server. Agents can read status and logs for their own issue. Only its owner can call `set_status` (`status`), `next_turn` (optional `agent` and `prompt`), `schedule` (`at` as a future RFC 3339 timestamp), `block` (`question`), or `finish` (`summary`). The last decision applies after a clean exit. Pause, resume and cancel are operator-only.

Git in every job reaches GitHub through the same listener. A git configuration mounted read-only for each turn rewrites `https://github.com/` to `<container_url>/git/github.com/` and sends the job token, and the gateway adds the host's GitHub token. Only git's smart-HTTP endpoints are forwarded.

To reach the Verkstad server from your own MCP client, set `VERKSTAD_MCP_TOKEN`, the variable `operator_token_env` names, to a long random value before `verkstad run`, and export it in the shell that runs the commands below. Use your `listen` address in them. The operator token also unlocks `cleanup`, `config_validate`, `config_reload` and the issue tools for every issue. Those tools then listen on a TCP port that every local container can reach, and the token is all that stands in front of them. Verkstad speaks plain HTTP. To reach it over `https://` from another machine, put your own TLS proxy or tunnel in front of it.

```sh
claude mcp add --transport http verkstad http://127.0.0.1:7411/mcp/verkstad --header "Authorization: Bearer $VERKSTAD_MCP_TOKEN"
```

```sh
codex mcp add verkstad --url http://127.0.0.1:7411/mcp/verkstad --bearer-token-env-var VERKSTAD_MCP_TOKEN
```

## Recover and troubleshoot

The installation holds a writer lock on the SQLite database and workspace root. Stop the foreground process to run the storage portion of `doctor` against the same installation.

For a backup, stop the supervisor, confirm there are no running turns, and copy the database with any remaining WAL/SHM files, its sibling `.evidence` directory, the full workspace root including hidden directories, and the installation configuration. Keep credentials in private storage. Restore matching paths and the same installation data before starting the supervisor.

| Symptom | Operator action |
| --- | --- |
| Docker unavailable or an unknown container owns the issue | Restore the configured daemon and inspect the container by its recorded ID and labels. Verkstad retains ownership until it can reconcile the container. |
| A run keeps failing turns | Read the failed turn's stdout, stderr and metadata with `verkstad logs`. Consecutive failures increase the delay before the owner runs again. |
| A run stays blocked | Check `verkstad status` and follow the reply instruction in the posted question. A scheduled run wakes on its timer, not on source activity. |
| A workflow is on hold | Run `verkstad doctor` to see the findings. Repair fixable findings with `verkstad doctor --fix`. |
| An agent reports a missing MCP tool | Check that the pinned agent lists the server, its token has a value, and the container reaches `container_url`. Only the run owner sees decision tools. |

Restart with `verkstad run` after an interruption. It inventories labeled containers and makes due waits eligible under the normal capacity limit.

## Optional systemd user service

This example uses the configuration defaults above. Save it as `~/.config/systemd/user/verkstad.service` if the installation should run unattended. Set any custom `XDG_CONFIG_HOME` in the service environment, or add `--config` and `--env-file` to `ExecStart` as needed.

```ini
[Unit]
Description=Verkstad issue supervisor

[Service]
Type=simple
ExecStart=%h/.cargo/bin/verkstad run
Restart=on-failure
RestartSec=10
UMask=0077

[Install]
WantedBy=default.target
```

Stop any foreground owner, then run `systemctl --user daemon-reload` and `systemctl --user enable --now verkstad.service`. Use `journalctl --user -u verkstad.service -f` to follow the supervisor's structured logs. Use `systemctl --user disable --now verkstad.service` to return to foreground operation.

## Add a source

1. Add its config, typed filter fields, and validation in `src/config/source/`, and add a `WorkflowSource` variant.
2. Implement the `Source` trait in `src/integrations/` and dispatch to it from `open` there. Use the shared state functions for claims, observations and replies.
3. Add a sample workflow and an init choice.
