FROM node:24-bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git ripgrep \
    && rm -rf /var/lib/apt/lists/*

RUN npm install --global --no-audit --no-fund \
        @anthropic-ai/claude-code@latest \
        @openai/codex@latest \
    && npm cache clean --force

RUN install -d -o node -g node /workspace

ENV DISABLE_AUTOUPDATER=1
USER node
WORKDIR /workspace

CMD ["bash"]
