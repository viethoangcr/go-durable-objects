FROM node:26.15.0-bookworm-slim@sha256:4a5807762790d6e489c993634938788d597859e636be4c5219f4f3690119ba2f
WORKDIR /home/node
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
# workerd expects system roots even when all requests stay in the cluster.
RUN mkdir -p /etc/ssl/certs && node -p 'require("node:tls").rootCertificates.join("\n")' > /etc/ssl/certs/ca-certificates.crt
COPY fixture.mjs barrier.mjs ./
USER 1000:1000
CMD ["node", "fixture.mjs", "--serve"]
