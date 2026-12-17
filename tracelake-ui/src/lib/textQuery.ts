// Turning what someone typed into the search box into the query the server
// understands. The server's text_query is a query language (quotes, AND, OR,
// NOT, -word, field:word, brackets), and text pasted from a log — "apply-patch:
// upstream returned HTTP 503", "it's" — is not valid in it. So the viewer does
// not pass the text through: it reads the words, the "quoted phrases", the
// operators AND, OR and NOT written in capitals, a leading "-" (exclude) and
// brackets, and writes a query of its own that is always valid and within the
// server's limits. Everything else is punctuation, and an unmatched bracket or
// quote is dropped.
//
// Precedence is the usual one: NOT (or -) binds tightest, then AND, then OR;
// words side by side are AND-ed; brackets group. So `refund policy OR invoice`
// is `(refund AND policy) OR invoice`, and `refund -policy` finds text with
// refund and without policy.

/** A run of letters and digits: what the server's index treats as one word. */
const WORD = /[\p{Alphabetic}\p{N}]+/gu;
/** A quoted part with both of its quotes, a bracket, or a run of anything else but spaces. A lone quote is ordinary punctuation. */
const PIECE = /"([^"]*)"|[()]|[^\s"()]+|"/g;
/** Words that are operators of the server's query language when written in capitals. */
const OPERATORS = new Set(["AND", "OR", "NOT", "IN", "TO"]);

/** The parsed text: words and "phrases", combined. */
export type TextNode = { term: string } | { not: TextNode } | { and: TextNode[] } | { or: TextNode[] };

type Token = { kind: "term"; terms: string[] } | { kind: "and" | "or" | "not" | "open" | "close" };

function words(text: string): string[] {
  // The server lower-cases words itself, after splitting them; doing it here
  // would break letters whose lower case is two characters (İ). Operator words
  // that are not operators here are looked for as plain words.
  return (text.match(WORD) ?? []).map((word) => (OPERATORS.has(word) ? word.toLowerCase() : word));
}

/** A quoted part: one word, a "phrase", or nothing. */
function phraseTerms(inside: string): string[] {
  const found = words(inside);
  return found.length > 1 ? [`"${found.join(" ")}"`] : found;
}

/** One piece of the typed text as tokens; `glued` says the next piece follows without a space. */
function pieceTokens(piece: string, quoted: string | undefined, glued: boolean): Token[] {
  if (piece === "(") return [{ kind: "open" }];
  if (piece === ")") return [{ kind: "close" }];
  if (piece === "AND" || piece === "OR" || piece === "NOT") return [{ kind: piece === "AND" ? "and" : piece === "OR" ? "or" : "not" }];
  if (quoted !== undefined) return [{ kind: "term", terms: phraseTerms(quoted) }];
  const found = words(piece);
  // A leading dash excludes what follows it: -word, -"a phrase", -(a group).
  const excluded = piece.startsWith("-") && (found.length > 0 || glued);
  const term: Token[] = found.length > 0 ? [{ kind: "term", terms: found }] : [];
  return excluded ? [{ kind: "not" }, ...term] : term;
}

/** The typed text as tokens, with the closing brackets that close nothing left out. */
function tokens(typed: string): Token[] {
  const result: Token[] = [];
  const pieces = [...typed.matchAll(PIECE)];
  pieces.forEach((match, index) => {
    const next = pieces[index + 1];
    const glued = next !== undefined && next.index === match.index + match[0].length;
    result.push(...pieceTokens(match[0], match[1], glued));
  });
  let depth = 0;
  return result.filter((token) => {
    if (token.kind === "open") depth += 1;
    if (token.kind !== "close") return true;
    if (depth === 0) return false;
    depth -= 1;
    return true;
  });
}

/** A node without empty groups, groups of one, groups inside groups of the same kind, or a double NOT. */
function simplify(node: TextNode | undefined): TextNode | undefined {
  if (node === undefined || "term" in node) return node;
  if ("not" in node) {
    const inner = simplify(node.not);
    if (inner === undefined) return undefined;
    return "not" in inner ? inner.not : { not: inner };
  }
  const kind = "and" in node ? "and" : "or";
  const children = ("and" in node ? node.and : node.or).map(simplify).filter((child): child is TextNode => child !== undefined);
  const flat = children.flatMap((child) => (kind in child ? (child as Record<string, TextNode[]>)[kind] ?? [] : [child]));
  if (flat.length === 0) return undefined;
  if (flat.length === 1) return flat[0];
  return kind === "and" ? { and: flat } : { or: flat };
}

/** Recursive descent over the tokens, never failing: what cannot be read is left out. */
class Parser {
  private at = 0;
  constructor(private readonly list: Token[]) {}

  private peek(): Token | undefined {
    return this.list[this.at];
  }

  /** Everything: parts left over after a stray bracket are AND-ed on. */
  all(): TextNode | undefined {
    const parts: TextNode[] = [];
    while (this.at < this.list.length) {
      const part = this.or();
      if (part) parts.push(part);
      if (this.peek()?.kind === "close") this.at += 1;
    }
    return simplify({ and: parts });
  }

  private or(): TextNode | undefined {
    const items: (TextNode | undefined)[] = [this.and()];
    while (this.peek()?.kind === "or") {
      this.at += 1;
      items.push(this.and());
    }
    return simplify({ or: items.filter((item): item is TextNode => item !== undefined) });
  }

  private and(): TextNode | undefined {
    const items: TextNode[] = [];
    for (let token = this.peek(); token && token.kind !== "or" && token.kind !== "close"; token = this.peek()) {
      if (token.kind === "and") {
        this.at += 1;
        continue;
      }
      const item = this.unary();
      if (item) items.push(item);
    }
    return simplify({ and: items });
  }

  private unary(): TextNode | undefined {
    const token = this.peek();
    if (token?.kind !== "not") return this.atom();
    this.at += 1;
    const next = this.peek();
    if (!next || next.kind === "or" || next.kind === "close" || next.kind === "and") return undefined;
    const inner = this.unary();
    return inner ? { not: inner } : undefined;
  }

  private atom(): TextNode | undefined {
    const token = this.peek();
    this.at += 1;
    if (!token) return undefined;
    if (token.kind === "open") {
      const inner = this.or();
      // A bracket left open by the text closes at its end.
      if (this.peek()?.kind === "close") this.at += 1;
      return inner;
    }
    if (token.kind === "term") return simplify({ and: token.terms.map((term) => ({ term })) });
    return undefined;
  }
}

/** The typed text as a tree of terms, or undefined when it holds nothing to search for. */
export function parseText(typed: string): TextNode | undefined {
  return new Parser(tokens(typed)).all();
}

/**
 * Whether the text combines terms in a way that depends on the server
 * judging one span at a time: several words AND-ed, or an exclusion.
 */
export function combinesTerms(typed: string): boolean {
  const has = (node: TextNode | undefined): boolean => node !== undefined && !("term" in node) && ("not" in node || "and" in node || node.or.some(has));
  return has(parseText(typed));
}

/** The terms in the tree, in order, each with whether it is excluded (under an odd number of NOTs). */
function leaves(node: TextNode | undefined, negated = false): { term: string; negated: boolean }[] {
  if (node === undefined) return [];
  if ("term" in node) return [{ term: node.term, negated }];
  if ("not" in node) return leaves(node.not, !negated);
  return ("and" in node ? node.and : node.or).flatMap((child) => leaves(child, negated));
}

/** The words and "phrases" of the typed text that are looked for (not the excluded ones), in order. */
export function textTerms(typed: string): string[] {
  return leaves(parseText(typed))
    .filter((leaf) => !leaf.negated)
    .map((leaf) => leaf.term);
}

/** A long paste is cut to its first words: enough to pin a message down, and within what the server accepts. */
export const MAX_TERMS = 32;
/** The server's index leaves out words of this many bytes or more, so they can never be found. */
export const UNINDEXED_WORD_BYTES = 40;
const MAX_QUERY_BYTES = 900;
/** The server accepts at most 16 opening brackets, nested at most 8 deep. */
const MAX_BRACKETS = 16;
const MAX_DEPTH = 8;
/** What the server reads as "every span": the positive side of a search made only of exclusions. */
const EVERYTHING = "*";
const bytes = (text: string) => new TextEncoder().encode(text).length;
const tooLong = (term: string) => (term.match(WORD) ?? []).some((word) => bytes(word) >= UNINDEXED_WORD_BYTES);

/** The tree without the terms the server cannot hold (they can never match). */
function withoutUnindexed(node: TextNode | undefined): TextNode | undefined {
  if (node === undefined) return undefined;
  if ("term" in node) return tooLong(node.term) ? undefined : node;
  if ("not" in node) return simplify({ not: withoutUnindexed(node.not) as TextNode });
  const children = ("and" in node ? node.and : node.or).map(withoutUnindexed).filter((child): child is TextNode => child !== undefined);
  return simplify("and" in node ? { and: children } : { or: children });
}

/** The tree with only its first `count` terms. */
function firstTerms(node: TextNode | undefined, count: number): TextNode | undefined {
  let left = count;
  const keep = (item: TextNode): TextNode | undefined => {
    if (left <= 0) return undefined;
    if ("term" in item) {
      left -= 1;
      return item;
    }
    if ("not" in item) return simplify({ not: keep(item.not) as TextNode });
    const children = ("and" in item ? item.and : item.or).map(keep).filter((child): child is TextNode => child !== undefined);
    return simplify("and" in item ? { and: children } : { or: children });
  };
  return node ? keep(node) : undefined;
}

/** The tree without its last term. */
function withoutLast(node: TextNode): TextNode | undefined {
  if ("term" in node) return undefined;
  if ("not" in node) return simplify({ not: withoutLast(node.not) as TextNode });
  const children = "and" in node ? [...node.and] : [...node.or];
  const last = children.pop();
  const rest = last ? withoutLast(last) : undefined;
  if (rest) children.push(rest);
  return simplify("and" in node ? { and: children } : { or: children });
}

const grouped = (node: TextNode) => ("term" in node ? node.term : `(${render(node)})`);

/**
 * The query text for a tree, with explicit operators and brackets wherever
 * AND and OR meet. An exclusion needs something to exclude from: a group of
 * only exclusions, and one standing alone, is "* AND NOT …".
 */
export function render(node: TextNode): string {
  if ("term" in node) return node.term;
  if ("not" in node) return render({ and: [node] });
  if ("or" in node) return node.or.map((child) => ("not" in child ? `(${render({ and: [child] })})` : "and" in child ? `(${render(child)})` : render(child))).join(" OR ");
  // What is looked for first, then what is excluded: "a AND NOT b".
  const ordered = [...node.and.filter((child) => !("not" in child)), ...node.and.filter((child) => "not" in child)];
  const parts = ordered.map((child) => ("not" in child ? `NOT ${grouped(child.not)}` : "or" in child ? `(${render(child)})` : render(child)));
  const positive = node.and.some((child) => !("not" in child));
  return [...(positive ? [] : [EVERYTHING]), ...parts].join(" AND ");
}

function withinLimits(query: string): boolean {
  let depth = 0;
  let deepest = 0;
  for (const char of query.replace(/"[^"]*"/g, "")) {
    if (char === "(") depth += 1;
    if (char === ")") depth -= 1;
    deepest = Math.max(deepest, depth);
  }
  return bytes(query) <= MAX_QUERY_BYTES && (query.match(/\(/g) ?? []).length <= MAX_BRACKETS && deepest <= MAX_DEPTH;
}

export interface SentTerms {
  /** The terms looked for (not the excluded ones) in what is sent. */
  terms: string[];
  /** How many further terms of the typed text are left out because the text is too long. */
  leftOut: number;
  /** Terms left out because the server does not index words that long (a 64-character id, say). */
  unindexed: string[];
  /** The text_query sent, or undefined when there is nothing to search for. */
  query: string | undefined;
}

/** What of the typed text is searched for, within the server's limits. */
export function sentTerms(typed: string): SentTerms {
  const parsed = parseText(typed);
  const unindexed = leaves(parsed).map((leaf) => leaf.term).filter(tooLong);
  const searchable = withoutUnindexed(parsed);
  const all = leaves(searchable).length;
  let kept = firstTerms(searchable, MAX_TERMS);
  while (kept && !withinLimits(render(kept))) kept = withoutLast(kept);
  const sent = leaves(kept);
  return {
    terms: sent.filter((leaf) => !leaf.negated).map((leaf) => leaf.term),
    leftOut: all - sent.length,
    unindexed,
    query: kept ? render(kept) : undefined,
  };
}

/**
 * The server's text_query for the typed text, or undefined when the text holds
 * no letters or digits and so cannot be searched for.
 */
export function toTextQuery(typed: string): string | undefined {
  return sentTerms(typed).query;
}
