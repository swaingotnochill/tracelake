// A span's attributes as a flat table: one row per leaf value, with the path
// that leads to it, and the JSON tree's addresses for what is folded.

export interface AttributeRow {
  /** "customer.tier", "items[0].name", `["space key"]`. */
  path: string;
  /** The value as JSON text: "enterprise" with its quotes, 42, true, null. */
  value: string;
  /** "string", "number", "boolean", "null", "empty object" or "empty list". */
  type: string;
  /** A text value as it is, without JSON's quotes and escapes, for the filter; absent for other values. */
  plain?: string;
}

const PLAIN_KEY = /^[A-Za-z_][A-Za-z0-9_-]*$/;

function step(path: string, key: string | number): string {
  if (typeof key === "number") return `${path}[${key}]`;
  if (!PLAIN_KEY.test(key)) return `${path}[${JSON.stringify(key)}]`;
  return path === "" ? key : `${path}.${key}`;
}

function typeOf(value: unknown): string {
  if (value === null) return "null";
  if (Array.isArray(value)) return "empty list";
  if (typeof value === "object") return "empty object";
  return typeof value;
}

/**
 * Every leaf of a JSON value with its path, in the value's own order. An
 * empty object or list is a leaf too, so nothing that was sent goes unlisted.
 * Attributes that are not an object (unusual, but the API allows any JSON)
 * give one row with the path "(value)".
 */
export function flattenAttributes(attributes: unknown): AttributeRow[] {
  if (attributes === null || attributes === undefined) return [];
  // Attributes that are an empty object are no attributes.
  if (typeof attributes === "object" && !Array.isArray(attributes) && Object.keys(attributes).length === 0) return [];
  const rows: AttributeRow[] = [];
  const stack: { path: string; value: unknown }[] = [{ path: "", value: attributes }];
  while (stack.length > 0) {
    const { path, value } = stack.pop() as { path: string; value: unknown };
    const entries: [string | number, unknown][] | null = Array.isArray(value) ? value.map((item, index) => [index, item]) : typeof value === "object" && value !== null ? Object.entries(value) : null;
    if (entries === null || entries.length === 0) {
      const row: AttributeRow = { path: path === "" ? "(value)" : path, value: JSON.stringify(value) ?? "", type: typeOf(value) };
      if (typeof value === "string") row.plain = value;
      rows.push(row);
      continue;
    }
    // Pushed in reverse so that they come off the stack in their own order.
    for (let index = entries.length - 1; index >= 0; index -= 1) {
      const [key, item] = entries[index] as [string | number, unknown];
      stack.push({ path: step(path, key), value: item });
    }
  }
  return rows;
}

/**
 * The rows whose path or value holds the typed text, in any letter case. A
 * text value is matched as it is shown (with JSON's quotes and escapes) and
 * as it is (a line break is a line break). All rows for an empty text.
 */
export function filterAttributes(rows: AttributeRow[], text: string): AttributeRow[] {
  const needle = text.trim().toLowerCase();
  if (needle === "") return rows;
  return rows.filter((row) => row.path.toLowerCase().includes(needle) || row.value.toLowerCase().includes(needle) || (row.plain !== undefined && row.plain.toLowerCase().includes(needle)));
}

/**
 * The address of a node of a payload's JSON tree, as kept in the URL for the
 * nodes that were opened or closed by hand: the payload's label, then each key
 * or index after a "/". A "/" or "~" inside a key is written "~1" or "~0".
 */
export function jsonKey(parent: string, key: string | number): string {
  return `${parent}/${String(key).replaceAll("~", "~0").replaceAll("/", "~1")}`;
}

/** UTF-8 bytes of a text. */
export function byteLength(text: string): number {
  return new TextEncoder().encode(text).length;
}

/** The beginning of a text that fits in `limit` UTF-8 bytes, never ending inside a character. */
export function firstBytes(text: string, limit: number): string {
  // A character is at most 3 bytes per UTF-16 unit, so a short enough text needs no encoding.
  if (text.length * 3 <= limit) return text;
  const encoded = new TextEncoder().encode(text);
  if (encoded.length <= limit) return text;
  let end = limit;
  // Step back over the continuation bytes (10xxxxxx) of a character that would be cut.
  while (end > 0 && ((encoded[end] as number) & 0xc0) === 0x80) end -= 1;
  return new TextDecoder().decode(encoded.subarray(0, end));
}
