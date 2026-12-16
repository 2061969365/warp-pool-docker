# syntax=docker/dockerfile:1.7
#
# warp-pool — zen-node warp-pool single-file deployment (opencode2api + WARP pool)
# Self-contained linux/amd64 image:
#   - wireproxy / wgcf from zen-node-assets release v2026.12.02
#   - opencode2api from release o2a-gw-v1.5.2-o2a.1

ARG ASSETS_BASE_URL=https://github.com/2061969365/zen-node-assets/releases/download/v2026.12.02
ARG O2A_TAR_URL=https://github.com/2061969365/zen-node-assets/releases/download/o2a-gw-v1.5.2-o2a.1/opencode2api-v1.5.2-o2a.1-linux-amd64.tar.gz

FROM node:22-bookworm-slim AS assets
ARG ASSETS_BASE_URL
ARG O2A_TAR_URL
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /out
RUN set -eux; \
    curl -fsSL "$ASSETS_BASE_URL/sha256sums.txt" -o sha256sums.raw; \
    tr -d '\r' < sha256sums.raw > sha256sums.txt; \
    for b in wireproxy wgcf; do \
      curl -fsSL "$ASSETS_BASE_URL/$b" -o "$b"; \
    done; \
    grep -E ' (wireproxy|wgcf)$' sha256sums.txt > checksums.txt; \
    sha256sum -c checksums.txt; \
    curl -fsSL "$O2A_TAR_URL" -o o2a.tar.gz; \
    echo "6a3b0dbfcd649b668248296a65ea1b605358cd59565f4d4827788f3142f9d709  o2a.tar.gz" | sha256sum -c -; \
    tar -xzf o2a.tar.gz; \
    cp opencode2api_v1.5.2-o2a.1_linux_amd64/opencode2api ./opencode2api; \
    echo "817c5620b4faecb7c30a700c29ee85efade09a06cde6b4aea75058a29bb38f87  opencode2api" | sha256sum -c -; \
    chmod 0755 wireproxy wgcf opencode2api

FROM node:22-bookworm-slim
ENV NODE_ENV=production \
    PORT=8080 \
    LOG_DIR=/data/.zen \
    WIREPROXY_PATH=/opt/zen-assets/wireproxy \
    WGCF_PATH=/opt/zen-assets/wgcf \
    OPENCODE2API_BIN=/opt/zen-assets/opencode2api
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tini \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY index.js /app/index.js
COPY --from=assets /out/wireproxy /out/wgcf /out/opencode2api /opt/zen-assets/

RUN mkdir -p /data/.zen \
    && chown -R node:node /data

USER node
EXPOSE 8080
VOLUME ["/data"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD node -e "fetch('http://127.0.0.1:'+(process.env.PORT||8080)+'/healthz').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["node", "/app/index.js"]
