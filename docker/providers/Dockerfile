# syntax=docker/dockerfile:1
FROM node:26.13.1-bookworm-slim@sha256:5df79989ed685e09f0a98019db4cebfb22fb9df1a53c0161664a011f7ff6b0f1 AS tools
ENV PLAYWRIGHT_BROWSERS_PATH=/opt/playwright-browsers \
    HOME=/home/verkstad
# Freeze the package indices used both here and by Playwright's dependency installer.
RUN rm -f /etc/apt/sources.list.d/debian.sources \
    && printf '%s\n' \
      'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/20261125T000000Z/ bookworm main' \
      'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian-security/20261125T000000Z/ bookworm-security main' \
      > /etc/apt/sources.list \
    && apt-get -o Acquire::Retries=3 update \
    && apt-get install -y --no-install-recommends ca-certificates curl git jq ripgrep python3-reportlab poppler-utils qpdf \
    && npm install --global --no-audit --no-fund playwright@1.65.1 \
    && playwright install --with-deps --only-shell chromium \
    && chmod -R a+rX "$PLAYWRIGHT_BROWSERS_PATH" \
    && rm -rf /var/lib/apt/lists/* /home/verkstad/.npm \
    && usermod --login verkstad --home /home/verkstad node \
    && groupmod --new-name verkstad node \
    && install -d -m 1777 -o verkstad -g verkstad /home/verkstad /workspace \
    && install -d -m 0755 -o verkstad -g verkstad /home/verkstad/.agents/skills
COPY --chmod=0555 verkstad-stdin /usr/local/bin/verkstad-stdin
WORKDIR /workspace

FROM tools AS codex
RUN npm install --global --no-audit --no-fund @openai/codex@0.172.0 \
    && rm -rf /home/verkstad/.npm
USER verkstad
RUN export CODEX_HOME="$(mktemp -d)" \
    && test "$(codex --version)" = "codex-cli 0.172.0" \
    && rm -r "$CODEX_HOME"
LABEL verkstad.provider="codex" verkstad.cli-version="0.172.0"
CMD ["codex","--version"]

FROM tools AS claude
RUN npm install --global --no-audit --no-fund @anthropic-ai/claude-code@2.1.332 \
    && rm -rf /home/verkstad/.npm
USER verkstad
RUN test "$(claude --version)" = "2.1.332 (Claude Code)"
LABEL verkstad.provider="claude" verkstad.cli-version="2.1.332"
ENV DISABLE_AUTOUPDATER=1
CMD ["claude","--version"]
