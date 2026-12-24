/** An integer that stayed a number when safe and a bigint when it did not. */
export type Int64 = number | bigint;

/**
 * Response shape used by the facade. Generated schemas still describe JSON
 * integers as numbers; this type also admits the bigint preservation path.
 */
export type Lossless<T> = T extends number
  ? Int64
  : T extends Array<infer Item>
    ? Array<Lossless<Item>>
    : T extends object
      ? { [Key in keyof T]: Lossless<T[Key]> }
      : T;

export type LosslessResponses<T> = {
  [Status in keyof T]: Lossless<T[Status]>;
};

/** Parse JSON without rounding integer literals outside the safe range. */
export function parseLosslessJson(text: string): unknown {
  return new LosslessParser(text).parse();
}

/** Serialize JSON with bigint values as unquoted integer literals. */
export function stringifyLosslessJson(value: unknown): string | undefined {
  return serialize(value, new Set());
}

function serialize(value: unknown, ancestors: Set<object>): string | undefined {
  if (
    value !== null &&
    typeof value === 'object' &&
    'toJSON' in value &&
    typeof value.toJSON === 'function'
  ) {
    value = value.toJSON();
  }
  if (value === null) return 'null';
  if (typeof value === 'string' || typeof value === 'boolean') {
    return JSON.stringify(value);
  }
  if (typeof value === 'number') {
    return Number.isFinite(value) ? JSON.stringify(value) : 'null';
  }
  if (typeof value === 'bigint') return value.toString();
  if (typeof value !== 'object') return undefined;
  if (ancestors.has(value)) throw new TypeError('Converting circular structure to JSON');

  ancestors.add(value);
  try {
    if (Array.isArray(value)) {
      const items = value.map((item) => serialize(item, ancestors) ?? 'null');
      return `[${items.join(',')}]`;
    }
    const fields: string[] = [];
    for (const [key, item] of Object.entries(value)) {
      const encoded = serialize(item, ancestors);
      if (encoded !== undefined) fields.push(`${JSON.stringify(key)}:${encoded}`);
    }
    return `{${fields.join(',')}}`;
  } finally {
    ancestors.delete(value);
  }
}

const losslessMarker = '__tracelake_lossless_json__';

/** Decode the transport envelope produced by withLosslessJsonResponses. */
export async function losslessResponseTransformer(data: unknown): Promise<unknown> {
  if (
    data !== null &&
    typeof data === 'object' &&
    Object.keys(data).length === 1 &&
    losslessMarker in data
  ) {
    const raw = (data as Record<string, unknown>)[losslessMarker];
    if (typeof raw === 'string') return parseLosslessJson(raw);
  }
  return data;
}

/**
 * Adapt fetch so Hey API's JSON.parse receives a lossless transport envelope.
 * Non-success responses are left untouched for its normal error handling.
 */
export function withLosslessJsonResponses(baseFetch: typeof fetch): typeof fetch {
  return async (input, init) => {
    const response = await baseFetch(input, init);
    const contentType = response.headers.get('content-type')?.toLowerCase() ?? '';
    const isJson = contentType.startsWith('application/json') || contentType.includes('+json');
    if (!response.ok || !isJson) return response;
    return new Proxy(response, {
      get(target, property) {
        if (property === 'text') {
          return async () => {
            const raw = await target.text();
            return raw ? JSON.stringify({ [losslessMarker]: raw }) : raw;
          };
        }
        const value = Reflect.get(target, property, target) as unknown;
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
  };
}

class LosslessParser {
  private offset = 0;

  constructor(private readonly source: string) {}

  parse(): unknown {
    this.whitespace();
    const value = this.value();
    this.whitespace();
    if (this.offset !== this.source.length) this.fail('unexpected trailing input');
    return value;
  }

  private value(): unknown {
    const char = this.source[this.offset];
    if (char === '{') return this.object();
    if (char === '[') return this.array();
    if (char === '"') return this.string();
    if (char === 't') return this.keyword('true', true);
    if (char === 'f') return this.keyword('false', false);
    if (char === 'n') return this.keyword('null', null);
    if (char === '-' || (char !== undefined && char >= '0' && char <= '9')) {
      return this.number();
    }
    this.fail('expected a JSON value');
  }

  private object(): Record<string, unknown> {
    const result: Record<string, unknown> = {};
    this.offset += 1;
    this.whitespace();
    if (this.take('}')) return result;
    while (this.offset < this.source.length) {
      if (this.source[this.offset] !== '"') this.fail('expected an object key');
      const key = this.string();
      this.whitespace();
      this.expect(':');
      const value = this.value();
      Object.defineProperty(result, key, {
        configurable: true,
        enumerable: true,
        value,
        writable: true,
      });
      this.whitespace();
      if (this.take('}')) return result;
      this.expect(',');
      this.whitespace();
    }
    this.fail('unterminated object');
  }

  private array(): unknown[] {
    const result: unknown[] = [];
    this.offset += 1;
    this.whitespace();
    if (this.take(']')) return result;
    while (this.offset < this.source.length) {
      result.push(this.value());
      this.whitespace();
      if (this.take(']')) return result;
      this.expect(',');
      this.whitespace();
    }
    this.fail('unterminated array');
  }

  private string(): string {
    const start = this.offset;
    this.offset += 1;
    while (this.offset < this.source.length) {
      const char = this.source[this.offset];
      if (char === '\\') {
        this.offset += 2;
      } else if (char === '"') {
        this.offset += 1;
        return JSON.parse(this.source.slice(start, this.offset)) as string;
      } else {
        this.offset += 1;
      }
    }
    this.fail('unterminated string');
  }

  private number(): number | bigint {
    const match = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/.exec(
      this.source.slice(this.offset),
    );
    if (!match) this.fail('invalid number');
    const literal = match[0];
    this.offset += literal.length;
    const value = Number(literal);
    if (!/[.eE]/.test(literal) && !Number.isSafeInteger(value)) return BigInt(literal);
    return value;
  }

  private keyword<T>(keyword: string, value: T): T {
    if (!this.source.startsWith(keyword, this.offset)) this.fail(`expected ${keyword}`);
    this.offset += keyword.length;
    return value;
  }

  private whitespace(): void {
    while ([' ', '\t', '\r', '\n'].includes(this.source[this.offset] ?? '')) {
      this.offset += 1;
    }
  }

  private take(char: string): boolean {
    if (this.source[this.offset] !== char) return false;
    this.offset += 1;
    return true;
  }

  private expect(char: string): void {
    if (!this.take(char)) this.fail(`expected '${char}'`);
    this.whitespace();
  }

  private fail(message: string): never {
    throw new SyntaxError(`${message} at JSON offset ${this.offset}`);
  }
}
