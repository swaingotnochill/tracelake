//! Synthetic text for prompts, completions, and tool payloads.
//!
//! Text is built from small per-shape word lists, so a text index has real
//! terms to tokenize, and no real logs or model outputs are involved.

use crate::config::Shape;
use crate::rng::Rng;

const MIN_WORDS_PER_SENTENCE: u64 = 6;
const MAX_WORDS_PER_SENTENCE: u64 = 14;
const FILLER_SHARE: f64 = 0.35;
/// Room for one more sentence past the target size.
const LONGEST_WORD_BYTES: usize = 16;

const FILLER: &[&str] = &[
    "the", "a", "to", "and", "of", "for", "with", "on", "is", "was", "please", "can", "we", "this",
    "that", "it", "be", "will", "not", "after", "before", "when", "if", "our",
];

const SUPPORT_WORDS: &[&str] = &[
    "order",
    "refund",
    "shipping",
    "delivery",
    "account",
    "password",
    "invoice",
    "charge",
    "subscription",
    "address",
    "package",
    "tracking",
    "warranty",
    "return",
    "exchange",
    "discount",
    "billing",
    "customer",
    "policy",
    "days",
    "label",
    "carrier",
    "payment",
    "card",
    "plan",
    "upgrade",
    "cancel",
    "receipt",
    "store",
    "credit",
];

const CODING_WORDS: &[&str] = &[
    "function",
    "test",
    "compile",
    "module",
    "parser",
    "error",
    "handler",
    "struct",
    "trait",
    "buffer",
    "index",
    "query",
    "cache",
    "config",
    "request",
    "response",
    "branch",
    "commit",
    "patch",
    "assert",
    "fixture",
    "timeout",
    "iterator",
    "lifetime",
    "borrow",
    "schema",
    "migration",
    "endpoint",
    "retry",
    "logger",
];

const RAG_WORDS: &[&str] = &[
    "document",
    "policy",
    "section",
    "report",
    "quarter",
    "revenue",
    "contract",
    "clause",
    "guideline",
    "handbook",
    "employee",
    "benefit",
    "security",
    "compliance",
    "audit",
    "vendor",
    "summary",
    "appendix",
    "table",
    "figure",
    "regulation",
    "procedure",
    "manual",
    "release",
    "notes",
    "architecture",
    "incident",
    "review",
    "budget",
    "forecast",
];

/// The domain word list for a shape.
pub fn vocabulary(shape: Shape) -> &'static [&'static str] {
    match shape {
        Shape::Support => SUPPORT_WORDS,
        Shape::Coding => CODING_WORDS,
        Shape::Rag | Shape::Mixed => RAG_WORDS,
    }
}

/// Returns about `bytes` bytes of sentence-like ASCII text (never more).
pub fn sentences(rng: &mut Rng, words: &[&str], bytes: usize) -> String {
    let mut text =
        String::with_capacity(bytes + MAX_WORDS_PER_SENTENCE as usize * LONGEST_WORD_BYTES);
    while text.len() < bytes {
        push_sentence(rng, words, &mut text);
    }
    text.truncate(bytes);
    while text.ends_with(' ') {
        text.pop();
    }
    text
}

/// Returns `count` distinct-looking words joined by spaces, for short labels.
pub fn phrase(rng: &mut Rng, words: &[&str], count: usize) -> String {
    (0..count)
        .map(|_| *rng.pick(words))
        .collect::<Vec<_>>()
        .join(" ")
}

fn push_sentence(rng: &mut Rng, words: &[&str], text: &mut String) {
    let count = rng.range(MIN_WORDS_PER_SENTENCE, MAX_WORDS_PER_SENTENCE);
    for position in 0..count {
        let word = if rng.chance(FILLER_SHARE) {
            *rng.pick(FILLER)
        } else {
            *rng.pick(words)
        };
        if position == 0 {
            push_capitalized(text, word);
        } else {
            text.push(' ');
            text.push_str(word);
        }
    }
    text.push_str(". ");
}

fn push_capitalized(text: &mut String, word: &str) {
    let mut characters = word.chars();
    if let Some(first) = characters.next() {
        text.push(first.to_ascii_uppercase());
        text.push_str(characters.as_str());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sentences_hit_the_requested_size() {
        let mut rng = Rng::new(1);
        for bytes in [0, 1, 17, 512, 10_000] {
            let text = sentences(&mut rng, SUPPORT_WORDS, bytes);
            assert!(text.len() <= bytes);
            assert!(text.len() + 1 >= bytes, "{} for {bytes}", text.len());
            assert!(text.is_ascii());
        }
    }

    #[test]
    fn sentences_are_deterministic() {
        let first = sentences(&mut Rng::new(8), CODING_WORDS, 300);
        let second = sentences(&mut Rng::new(8), CODING_WORDS, 300);
        assert_eq!(first, second);
    }

    #[test]
    fn phrase_has_the_requested_word_count() {
        let text = phrase(&mut Rng::new(2), RAG_WORDS, 3);
        assert_eq!(text.split(' ').count(), 3);
    }

    #[test]
    fn every_shape_has_a_vocabulary() {
        for shape in Shape::CONCRETE {
            assert!(!vocabulary(shape).is_empty());
        }
    }
}
