FROM node:26.15.0-bookworm-slim@sha256:4a5807762790d6e489c993634938788d597859e636be4c5219f4f3690119ba2f
WORKDIR /app
ENV NODE_ENV=production HOST=0.0.0.0 PORT=8081
COPY examples/chat/ examples/chat/
COPY examples/chat-upstream/package.json examples/chat-upstream/server.ts examples/chat-upstream/ws.ts examples/chat-upstream/
USER 65532:65532
CMD ["node", "examples/chat-upstream/server.ts"]
