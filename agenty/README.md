# Agenty

Run Claude Code or Codex in a Kubernetes workspace. Use the browser to send prompts, answer questions, approve tools and return to saved sessions.

## Quick start

Follow the [local prerequisites](../kind/README.md#prerequisites). The UI and API have no login. Anyone who can reach them can run agents with your credentials. Keep this deployment on a trusted local cluster.

### Credentials

- **Claude** — Put a Claude Code OAuth token or Anthropic API key in the Git-ignored file `agenty/worker/claude-credential`. Override the path with `CLAUDE_CREDENTIAL_FILE`. Omit this file for a Codex-only installation. Make enables each provider only when it finds its credential file. Helm stores the value in its release metadata and a Kubernetes Secret. Only Claude workers receive the Secret reference, as `CLAUDE_CODE_OAUTH_TOKEN` for OAuth tokens or `ANTHROPIC_API_KEY` for API keys.
- **Codex** — Sign in on the Mac with file-based credentials in the profile selected by [`CODEX_HOST_DIR`](../kind/README.md#create-or-reuse-a-cluster). A worker's init container mounts only `auth.json` from the node, read-only. It copies the current access credential into a private, memory-backed `CODEX_HOME` without a usable refresh token. When the credential expires, renew the host login and start a new worker. Sessions and configuration stay separate from the host profile.

### Install or update

Run this command from the repository root.

```sh
make coordinator_install
```

Make [creates or reuses the cluster](../kind/README.md#create-or-reuse-a-cluster), selects its kubectl context, builds and publishes both images, and installs or upgrades PostgreSQL, API servers and controllers with Helm. Open [Agenty](http://127.0.0.1:8080/agenty/) or the URL printed by Make. Each release references content-based build tags. Existing workers pick up the new image on their next start. Worker builds still install both CLIs from `@latest`. Retain the release images in the registry for rollback.

For coordinator-only changes on an existing installation, run `make coordinator_upgrade`. It builds and pushes the coordinator and upgrades the chart using the worker image from the installed release. It skips the kind, monitoring and logging setup. Run `make coordinator_install` when worker code changes, including the first upgrade to stopped-session history.

For a smaller installation, `make coordinator_install_minimal` provisions kind, the registries, Envoy Gateway and Agenty without installing the monitoring and logging stacks. It leaves existing add-ons in place.

## Use a session

Select a provider, optionally enter a model, and click **New session**. The UI always creates interactive sessions with tool approvals enabled. Create one-shot sessions through the [session API](orchestrator/README.md#session-api). You can open those sessions in the UI and send follow-ups.

| Mode | When to use it | Default tool policy |
| --- | --- | --- |
| **Interactive** | Keep the worker running between prompts. Use **Stop session** to release it and **Start** to resume. | Ask me |
| **One-shot** | Start a worker for each prompt and release it when the turn ends. Send a follow-up in the same session to reuse the workspace. | Bypass permissions |

**Only run trusted tasks with Bypass permissions.** Tools can access the worker’s files, credentials and network without approval. Choose a different [tool policy](worker/README.md#tool-policies) before creating a session to restrict tools. A one-shot job with **Ask me** may pause for input. Follow-ups keep the session’s original policy.

The sidebar uses the first prompt as a title until you rename the session. The [cost estimate](docs/METRICS.md#session-cost) remains available while the worker is stopped. A one-shot result stays visible on the page that received it. On a fresh page, choose **View history** on a stopped session. A credential-free reader mounts its PVC read-only for up to 90 seconds. Starting the session or sending a follow-up takes priority over the reader. **Delete** permanently removes the session, workspace and history.

## Documentation

| Topic | Guide |
| --- | --- |
| Request flow, storage ownership and recovery | [Architecture](docs/ARCHITECTURE.md) |
| Package map, local tests and adding providers or storage backends | [Module guide](docs/MODULES.md) |
| Scrape discovery, PromQL, cost estimates and reporting limits | [Metrics](docs/METRICS.md) |
| Shard ownership, failover and capacity measurements | [Scaling](docs/SCALING.md) |
| Helm settings, public session API and job submissions | [Coordinator](orchestrator/README.md) |
| Worker image, environment, tool permissions and internal API | [Worker](worker/README.md) |
