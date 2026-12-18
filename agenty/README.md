# Agenty

Run Claude Code or Codex in a Kubernetes workspace. Use the browser to send prompts, answer questions, approve tools and return to saved sessions.

## Quick start

Follow the [local prerequisites](../kind/README.md#prerequisites). The default [Dex accounts](../kind/README.md#shared-login-with-dex) have public test passwords. Keep the gateway on loopback and use a trusted local cluster. Signed-in users share the configured model credentials.

### Credentials

- **Claude** — Put a Claude Code OAuth token or Anthropic API key in the Git-ignored file `agenty/worker/claude-credential`. Override the path with `CLAUDE_CREDENTIAL_FILE`. Omit this file for a Codex-only installation. Make enables each provider only when it finds its credential file. Helm stores the value in its release metadata and a Kubernetes Secret. Only Claude workers receive the Secret reference, as `CLAUDE_CODE_OAUTH_TOKEN` for OAuth tokens or `ANTHROPIC_API_KEY` for API keys.
- **Codex** — Sign in on the Mac with file-based credentials in the profile selected by [`CODEX_HOST_DIR`](../kind/README.md#create-or-reuse-a-cluster). A worker's init container mounts only `auth.json` from the node, read-only. It copies the current access credential into a private, memory-backed `CODEX_HOME` without a usable refresh token. When the credential expires, renew the host login and start a new worker. Sessions and configuration stay separate from the host profile.

### Install or update

Run this command from the repository root.

```sh
make coordinator_install
```

Make [creates or reuses the cluster](../kind/README.md#create-or-reuse-a-cluster), selects its kubectl context, builds and publishes both images, and installs or upgrades both PostgreSQL instances, API servers and controllers with Helm. Open [Agenty](http://127.0.0.1:8080/agenty/) or the URL printed by Make. Each release references content-based build tags. Existing workers pick up the new image on their next start. Worker builds still install both CLIs from `@latest`. Retain the release images in the registry for rollback.

In-place updates require compatible PostgreSQL schemas. Agenty does not import earlier worker transcripts. For incompatible schemas, start with fresh storage. A local cluster reset deletes sessions, workspaces and history. Save anything you need before resetting.

For coordinator-only changes on an existing installation, run `make coordinator_upgrade`. It builds and pushes the coordinator and upgrades the chart using the worker image from the installed release. It skips the kind, monitoring and logging setup. Run `make coordinator_install` when worker code changes, including the first upgrade that uses the packaged Codex credential initializer.

For a smaller installation, `make coordinator_install_minimal` provisions kind, the registries, Envoy Gateway, Dex and Agenty without installing the monitoring and logging stacks. It leaves existing add-ons in place.

## Use a session

Choose **Sign in** and use a [local account](../kind/README.md#shared-login-with-dex). Select **Interactive developer**, choose a provider, optionally enter a model and click **New session**. The agent asks for tool approvals. Only your own sessions appear in the sidebar.

Use **Stop session** to release the worker and **Start** to resume. Signing out leaves the worker running.

The coordinator uses the first saved prompt as the default title. You can rename the session at any time. The [cost estimate](docs/METRICS.md#session-cost) remains available while the worker is stopped. Select a stopped or failed session to read saved messages. If the read fails, choose **Retry loading history**. The worker stays off until you choose **Start**. **Delete** permanently removes the session, workspace and history.

## Documentation

| Topic | Guide |
| --- | --- |
| Sign-in, agent profiles and current access rules | [Authentication and agent profiles](docs/AUTH.md) |
| Proposed delegated and static permissions, session sharing and network boundaries | [Agent permissions and isolation](docs/AGENT_PERMISSIONS.md) |
| Proposed calls between agents and retrieval of child results | [Child agents](docs/CHILD_AGENTS.md) |
| Request flow, storage ownership and recovery | [Architecture](docs/ARCHITECTURE.md) |
| Package map, local tests and adding providers or storage backends | [Module guide](docs/MODULES.md) |
| Scrape discovery, PromQL, cost estimates and reporting limits | [Metrics](docs/METRICS.md) |
| Shard ownership, failover and capacity measurements | [Scaling](docs/SCALING.md) |
| Helm settings, public session API and job submissions | [Coordinator](orchestrator/README.md) |
| Worker image, environment, tool permissions and internal API | [Worker](worker/README.md) |
