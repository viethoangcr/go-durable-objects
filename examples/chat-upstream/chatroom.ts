// Typed facade for the "chatroom" actor. Retries, deadlines and connections
// belong to the shared client.
import type { Client } from "../../client/ts/godo.ts";

export const CHATROOM_NAMESPACE = "chatroom";

/** One chat room. */
export class ChatroomActor {
  readonly #client: Client;
  readonly #roomId: string;

  constructor(client: Client, roomId: string) {
    this.#client = client;
    this.#roomId = roomId;
  }

  /**
   * Appends a message and returns the raw reply. Reuse the key and bytes to
   * retry. Rejects with the client's GodoError.
   *
   * Drops the provisional marker, which is set only when the service enables
   * write-behind for this namespace. Use `Client.call` if you need it.
   */
  async sendMessage(payload: Uint8Array, idempotencyKey: string, signal?: AbortSignal): Promise<Buffer> {
    const result = await this.#client.call(
      { namespace: CHATROOM_NAMESPACE, actorId: this.#roomId, method: "send_message", key: idempotencyKey, payload },
      { signal },
    );
    return result.payload;
  }

  /** Opens a raw WebSocket for relaying frames. */
  openSocket(): Promise<WebSocket> {
    return this.#client.openSocket({ namespace: CHATROOM_NAMESPACE, actorId: this.#roomId });
  }
}
