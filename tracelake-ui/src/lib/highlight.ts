// Marking the words of a text search in the text shown on screen (a root
// span's name and its input and output previews), the way the server matches
// them: whole words of letters and digits, in any letter case; the words of a
// "phrase" only where they stand next to each other in that order.

const WORD = /[\p{Alphabetic}\p{N}]+/gu;

/** A piece of the shown text, marked when it is part of a match. */
export interface TextPart {
  text: string;
  hit: boolean;
}

interface Word {
  start: number;
  end: number;
  folded: string;
}

const fold = (word: string) => word.toLowerCase();

function wordsOf(text: string): Word[] {
  return [...text.matchAll(WORD)].map((match) => ({ start: match.index, end: match.index + match[0].length, folded: fold(match[0]) }));
}

/** The words each term stands for: one for a word, several for a "phrase". */
function termWords(terms: readonly string[]): string[][] {
  return terms.map((term) => (term.match(WORD) ?? []).map(fold)).filter((words) => words.length > 0);
}

function matchesAt(words: Word[], index: number, phrase: string[]): boolean {
  return phrase.every((word, offset) => words[index + offset]?.folded === word);
}

/** Character ranges of the matches, in order, overlapping ones merged. */
function hitRanges(words: Word[], phrases: string[][]): [number, number][] {
  const ranges: [number, number][] = [];
  words.forEach((word, index) => {
    for (const phrase of phrases) {
      if (!matchesAt(words, index, phrase)) continue;
      const last = words[index + phrase.length - 1] ?? word;
      ranges.push([word.start, last.end]);
    }
  });
  ranges.sort((left, right) => left[0] - right[0]);
  const merged: [number, number][] = [];
  for (const range of ranges) {
    const previous = merged.at(-1);
    if (previous && range[0] <= previous[1]) previous[1] = Math.max(previous[1], range[1]);
    else merged.push([range[0], range[1]]);
  }
  return merged;
}

/**
 * Splits `text` into plain and matching parts for the search terms (as
 * textTerms returns them: words and "quoted phrases"). Joined, the parts are
 * the text itself.
 */
export function highlightParts(text: string, terms: readonly string[]): TextPart[] {
  const phrases = termWords(terms);
  if (text === "" || phrases.length === 0) return text === "" ? [] : [{ text, hit: false }];
  const parts: TextPart[] = [];
  let at = 0;
  for (const [start, end] of hitRanges(wordsOf(text), phrases)) {
    if (start > at) parts.push({ text: text.slice(at, start), hit: false });
    parts.push({ text: text.slice(start, end), hit: true });
    at = end;
  }
  if (at < text.length) parts.push({ text: text.slice(at), hit: false });
  return parts;
}
