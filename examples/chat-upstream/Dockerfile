FROM node:24.24.0-bookworm-slim@sha256:57701ab7c5e907b8a28c043c4ae5dad66156fc2016bc05602f07d688cf2c0202
WORKDIR /app
ENV NODE_ENV=production HOST=0.0.0.0 PORT=8081
COPY client/ts/godo.ts client/ts/
COPY examples/chat/ examples/chat/
COPY examples/chat-upstream/package.json examples/chat-upstream/chatroom.ts examples/chat-upstream/server.ts examples/chat-upstream/ws.ts examples/chat-upstream/
USER 65532:65532
CMD ["node", "examples/chat-upstream/server.ts"]
