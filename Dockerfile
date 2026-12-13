FROM node:24-trixie-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git \
    && rm -rf /var/lib/apt/lists/*
RUN npm install -g --no-audit --no-fund @earendil-works/pi-coding-agent@1.5.2 \
    && npm cache clean --force

# The build context is the unpacked release for this platform.
COPY --chmod=755 beehive beehive-qq /usr/local/bin/
RUN install -d -o node -g node /workspace /home/node/.local/share /home/node/.pi
WORKDIR /workspace
USER node
CMD ["beehive", "serve"]
