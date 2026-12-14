FROM node:24-bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends bubblewrap ca-certificates git python3-venv ripgrep \
    && rm -rf /var/lib/apt/lists/*

# npm can report success when a large optional native binary failed to
# download. Check both commands before Docker can cache this layer.
RUN npm install --global --no-audit --no-fund --include=optional --fetch-timeout=600000 \
        @anthropic-ai/claude-code@latest \
        @openai/codex@latest \
    && claude --version && codex --version \
    && npm cache clean --force

RUN install -d -o node -g node /workspace

WORKDIR /opt/agent-worker
RUN python3 -m venv venv
ENV DISABLE_AUTOUPDATER=1 \
    PATH="/opt/agent-worker/venv/bin:$PATH"

COPY pyproject.toml ./
COPY src/ ./src/
# The npm-installed Claude CLI is already on PATH.
RUN python -m pip install --no-cache-dir --no-binary claude-agent-sdk .

USER node
WORKDIR /workspace

# Validate the actual latest CLIs without credentials or a provider request.
RUN --network=none python -I -m agenty_worker.smoke

CMD ["python", "-I", "-m", "agenty_worker"]
