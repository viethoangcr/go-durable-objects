FROM node:24.24.0-bookworm-slim@sha256:115c0283a4266dd3efe6c0cd3841738842d8fd66fb8b4fd2eebbaee2ff7d27b8
WORKDIR /home/node
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
# workerd expects system roots even when all requests stay in the cluster.
RUN mkdir -p /etc/ssl/certs && node -p 'require("node:tls").rootCertificates.join("\n")' > /etc/ssl/certs/ca-certificates.crt
COPY fixture.mjs barrier.mjs netem.mjs ./
USER 1000:1000
CMD ["node", "fixture.mjs", "--serve"]
