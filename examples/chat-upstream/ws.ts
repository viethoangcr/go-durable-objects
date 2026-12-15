// Minimal RFC 6455 server-side WebSocket for text frames (no dependencies).
import { createHash } from "node:crypto";
import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";

const GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_MESSAGE = 2 << 20;
const utf8 = new TextDecoder("utf-8", { fatal: true });

export interface WebSocketHandlers {
  onMessage(text: string): void;
  onClose(code: number, reason: string): void;
}

export interface WebSocketPeer {
  send(text: string): void;
  close(code?: number, reason?: string): void;
}

function closePayload(code: number, reason: string): Buffer {
  let reasonBytes = Buffer.from(reason, "utf8");
  if (reasonBytes.length > 123) {
    let end = 123;
    while (end > 0 && (reasonBytes[end] & 0xc0) === 0x80) end--;
    reasonBytes = reasonBytes.subarray(0, end);
  }
  const payload = Buffer.alloc(2 + reasonBytes.length);
  payload.writeUInt16BE(code, 0);
  reasonBytes.copy(payload, 2);
  return payload;
}

export function acceptWebSocket(
  req: IncomingMessage,
  socket: Duplex,
  head: Buffer,
  handlers: WebSocketHandlers,
): WebSocketPeer | null {
  const key = req.headers["sec-websocket-key"];
  const upgrade = req.headers.upgrade;
  if (
    req.method !== "GET" ||
    typeof key !== "string" ||
    typeof upgrade !== "string" ||
    upgrade.toLowerCase() !== "websocket" ||
    req.headers["sec-websocket-version"] !== "13"
  ) {
    socket.end("HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
    return null;
  }

  const accept = createHash("sha1").update(key + GUID).digest("base64");
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\n" +
      "Upgrade: websocket\r\n" +
      "Connection: Upgrade\r\n" +
      `Sec-WebSocket-Accept: ${accept}\r\n\r\n`,
  );
  socket.setNoDelay(true);

  let buffer = head.length > 0 ? Buffer.from(head) : Buffer.alloc(0);
  let fragments: Buffer[] = [];
  let fragmentBytes = 0;
  let fragmentOpcode = 0;
  let closing = false;
  let closed = false;
  let statusCode = 1006;
  let statusReason = "";

  function writeFrame(opcode: number, payload: Buffer) {
    if (closed || socket.destroyed) return;
    const length = payload.length;
    let header: Buffer;
    if (length < 126) {
      header = Buffer.from([0x80 | opcode, length]);
    } else if (length < 65536) {
      header = Buffer.alloc(4);
      header[0] = 0x80 | opcode;
      header[1] = 126;
      header.writeUInt16BE(length, 2);
    } else {
      header = Buffer.alloc(10);
      header[0] = 0x80 | opcode;
      header[1] = 127;
      header.writeBigUInt64BE(BigInt(length), 2);
    }
    socket.write(Buffer.concat([header, payload]));
  }

  function close(code: number, reason: string, destroyAfter: boolean) {
    if (closing || closed) return;
    closing = true;
    statusCode = code;
    statusReason = reason;
    writeFrame(8, closePayload(code, reason));
    socket.end();
    if (destroyAfter) {
      const timer = setTimeout(() => socket.destroy(), 1000);
      timer.unref();
    }
  }

  function fail(code: number, reason: string) {
    close(code, reason, true);
  }

  function deliver(payload: Buffer) {
    let text: string;
    try {
      text = utf8.decode(payload);
    } catch {
      fail(1007, "invalid UTF-8");
      return;
    }
    handlers.onMessage(text);
  }

  function parseFrames() {
    while (!closing && !closed && buffer.length >= 2) {
      const first = buffer[0];
      const second = buffer[1];
      if ((first & 0x70) !== 0) return fail(1002, "reserved bits");
      const fin = (first & 0x80) !== 0;
      const opcode = first & 0x0f;
      const masked = (second & 0x80) !== 0;
      let length = second & 0x7f;
      let offset = 2;
      if (length === 126) {
        if (buffer.length < 4) return;
        length = buffer.readUInt16BE(2);
        offset = 4;
      } else if (length === 127) {
        if (buffer.length < 10) return;
        const big = buffer.readBigUInt64BE(2);
        if (big > BigInt(MAX_MESSAGE)) return fail(1009, "message too large");
        length = Number(big);
        offset = 10;
      }
      if (!masked) return fail(1002, "client frames must be masked");
      if (length > MAX_MESSAGE) return fail(1009, "message too large");
      if (buffer.length < offset + 4 + length) return;
      const mask = buffer.subarray(offset, offset + 4);
      const payload = Buffer.allocUnsafe(length);
      for (let i = 0; i < length; i++) payload[i] = buffer[offset + 4 + i] ^ mask[i & 3];
      buffer = buffer.subarray(offset + 4 + length);

      if (opcode >= 0x8) {
        if (!fin || length > 125) return fail(1002, "invalid control frame");
        if (opcode === 0x8) {
          if (length === 1) return fail(1002, "invalid close frame");
          let code = 1005;
          let reason = "";
          if (length >= 2) {
            code = payload.readUInt16BE(0);
            try {
              reason = utf8.decode(payload.subarray(2));
            } catch {
              return fail(1007, "invalid close reason");
            }
          }
          if (!closing) {
            closing = true;
            statusCode = code;
            statusReason = reason;
            writeFrame(8, payload);
            socket.end();
          }
          return;
        }
        if (opcode === 0x9) {
          writeFrame(0xa, payload);
          continue;
        }
        if (opcode === 0xa) continue;
        return fail(1002, "unknown control opcode");
      }

      if (opcode === 0x2) return fail(1003, "binary frames unsupported");
      if (opcode === 0x0) {
        if (fragmentOpcode === 0) return fail(1002, "unexpected continuation");
        fragmentBytes += length;
        if (fragmentBytes > MAX_MESSAGE) return fail(1009, "message too large");
        fragments.push(payload);
        if (fin) {
          const message = Buffer.concat(fragments);
          fragments = [];
          fragmentBytes = 0;
          fragmentOpcode = 0;
          deliver(message);
        }
      } else if (opcode === 0x1) {
        if (fragmentOpcode !== 0) return fail(1002, "interleaved data frame");
        if (fin) deliver(payload);
        else {
          fragmentOpcode = opcode;
          fragments = [payload];
          fragmentBytes = length;
        }
      } else {
        return fail(1002, "unknown opcode");
      }
    }
  }

  socket.on("data", (chunk: Buffer) => {
    if (closing || closed) return;
    buffer = buffer.length > 0 ? Buffer.concat([buffer, chunk]) : chunk;
    parseFrames();
  });
  socket.on("error", () => socket.destroy());
  socket.on("close", () => {
    if (closed) return;
    closed = true;
    handlers.onClose(statusCode, statusReason);
  });

  // Frames coalesced with the handshake arrive before the caller receives the
  // peer, so defer them until the returned object is installed.
  if (buffer.length > 0) {
    queueMicrotask(() => {
      if (!closing && !closed) parseFrames();
    });
  }

  return {
    send(text: string) {
      if (closing || closed) return;
      writeFrame(0x1, Buffer.from(text, "utf8"));
    },
    close(code = 1000, reason = "") {
      close(code, reason, false);
    },
  };
}
