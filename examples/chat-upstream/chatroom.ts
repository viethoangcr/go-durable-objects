// Typed actor facade for the "chatroom" namespace.
import type { GodoClient } from "./godo_client.ts";

export const CHATROOM_NAMESPACE = "chatroom";

export class ChatroomActor {
  private readonly client: GodoClient;
  private readonly roomId: string;

  constructor(client: GodoClient, roomId: string) {
    this.client = client;
    this.roomId = roomId;
  }

  /** Appends one message payload to the room timeline and returns the sequence bytes. */
  sendMessage(payload: Buffer, idempotencyKey: string, signal?: AbortSignal): Promise<Buffer> {
    return this.client.invokeBytes(CHATROOM_NAMESPACE, this.roomId, "send_message", payload, idempotencyKey, signal);
  }

  /** Returns the resumable WebSocket stream URL for this room. */
  streamURL(): URL {
    return this.client.streamURL(CHATROOM_NAMESPACE, this.roomId);
  }
}
