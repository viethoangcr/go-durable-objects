FROM node:24.24.0-bookworm-slim@sha256:115c0283a4266dd3efe6c0cd3841738842d8fd66fb8b4fd2eebbaee2ff7d27b8
WORKDIR /app
ENV NODE_ENV=production HOST=0.0.0.0 PORT=8081
COPY package.json server.ts events.ts ./
USER 65532:65532
CMD ["node", "server.ts"]
