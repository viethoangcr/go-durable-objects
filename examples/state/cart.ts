// A shopping cart whose rules live here, not in the Go service.
import { update } from "./state.ts";

const MAX_QUANTITY = 10;

export interface Cart {
  lines: Record<string, { sku: string; quantity: number }>; // by operation ID
}

/** Adds a line. The operation ID finds a line that an earlier attempt saved. */
export const addLine = (baseUrl: string, cartId: string, operationId: string, sku: string, quantity: number) =>
  update<Cart>(baseUrl, cartId, operationId, (cart) => {
    const lines = cart?.lines ?? {};
    if (Object.hasOwn(lines, operationId)) return undefined;
    const total = Object.values(lines).reduce((sum, line) => sum + line.quantity, quantity);
    if (total > MAX_QUANTITY) throw new Error(`a cart holds at most ${MAX_QUANTITY} items`);
    return { state: { ...cart, lines: { ...lines, [operationId]: { sku, quantity } } }, event: { added: sku, quantity } };
  });

if (import.meta.main) {
  const [cartId, operationId, sku, quantity] = process.argv.slice(2);
  if (!sku || !(Number(quantity) > 0)) {
    console.error("usage: node cart.ts CART OPERATION SKU QUANTITY");
    process.exit(2);
  }
  const url = process.env.GODO_URL ?? "http://127.0.0.1:8080";
  console.log(JSON.stringify(await addLine(url, cartId, operationId, sku, Number(quantity))));
}
