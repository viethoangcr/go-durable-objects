FROM node:24.24.0-bookworm-slim@sha256:115c0283a4266dd3efe6c0cd3841738842d8fd66fb8b4fd2eebbaee2ff7d27b8
WORKDIR /app
ENV NODE_ENV=production HOST=0.0.0.0 PORT=8081
COPY examples/chat/ examples/chat/
COPY examples/chat-upstream/package.json examples/chat-upstream/server.ts examples/chat-upstream/ws.ts examples/chat-upstream/godo_client.ts examples/chat-upstream/chatroom.ts examples/chat-upstream/
USER 65532:65532
CMD ["node", "examples/chat-upstream/server.ts"]
