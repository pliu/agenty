FROM node:24-bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends bubblewrap ca-certificates git python3-venv ripgrep \
    && rm -rf /var/lib/apt/lists/*

RUN npm install --global --no-audit --no-fund \
        @anthropic-ai/claude-code@latest \
        @openai/codex@latest \
    && npm cache clean --force

RUN install -d -o node -g node /workspace

COPY requirements.txt /opt/agent-worker/requirements.txt
# The npm-installed Claude CLI is already on PATH.
RUN python3 -m venv /opt/agent-worker/venv \
    && /opt/agent-worker/venv/bin/pip install --no-cache-dir --no-binary claude-agent-sdk \
        -r /opt/agent-worker/requirements.txt
COPY agents/ /opt/agent-worker/agents/
COPY events.py history.py main.py server.py worker.py /opt/agent-worker/

ENV DISABLE_AUTOUPDATER=1 \
    PATH="/opt/agent-worker/venv/bin:$PATH"
USER node
WORKDIR /workspace

CMD ["python", "/opt/agent-worker/main.py"]
