FROM node:24.24.0-bookworm-slim@sha256:57701ab7c5e907b8a28c043c4ae5dad66156fc2016bc05602f07d688cf2c0202
WORKDIR /home/node
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
# workerd expects system roots even when all requests stay in the cluster.
RUN mkdir -p /etc/ssl/certs && node -p 'require("node:tls").rootCertificates.join("\n")' > /etc/ssl/certs/ca-certificates.crt
COPY fixture.mjs barrier.mjs netem.mjs ./
USER 1000:1000
CMD ["node", "fixture.mjs", "--serve"]
