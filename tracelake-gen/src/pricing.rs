//! Model pricing and the weighted model mix.
//!
//! Prices are illustrative list prices in USD. They make cost fields
//! realistic in size; they are not a billing reference.

use crate::error::GenError;
use crate::rng::Rng;
use serde::{Deserialize, Serialize};
use std::path::Path;

/// Model used for query embeddings in RAG traces.
pub const EMBEDDING_MODEL: &str = "text-embedding-3-small";
/// Model used for reranking in RAG traces.
pub const RERANK_MODEL: &str = "rerank-v3.5";
/// Default chat-model mix as (model, weight) pairs.
pub const DEFAULT_MODEL_WEIGHTS: &[(&str, u32)] = &[
    ("gpt-4o", 4),
    ("claude-sonnet-4-5", 3),
    ("gemini-2.5-flash", 2),
    ("llama-3.1-70b", 1),
];

const TOKENS_PER_PRICE_UNIT: f64 = 1_000_000.0;
const COST_DECIMALS: f64 = 100_000_000.0;

/// Price of one model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelPrice {
    pub model: String,
    pub provider: String,
    /// USD per million prompt tokens.
    pub input_usd_per_mtok: f64,
    /// USD per million completion tokens.
    pub output_usd_per_mtok: f64,
    /// Flat USD per call, for per-search priced models such as rerankers.
    #[serde(default)]
    pub usd_per_call: f64,
}

impl ModelPrice {
    /// Cost of one call, rounded to 1e-8 USD so it prints compactly.
    pub fn cost_usd(&self, prompt_tokens: u32, completion_tokens: u32) -> f64 {
        let tokens_cost = f64::from(prompt_tokens) * self.input_usd_per_mtok
            + f64::from(completion_tokens) * self.output_usd_per_mtok;
        let raw = tokens_cost / TOKENS_PER_PRICE_UNIT + self.usd_per_call;
        (raw * COST_DECIMALS).round() / COST_DECIMALS
    }
}

/// The models the generator can use, sorted by name.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PricingTable {
    pub models: Vec<ModelPrice>,
}

impl PricingTable {
    /// The built-in table.
    pub fn builtin() -> Self {
        let entries = [
            ("claude-haiku-4-5", "anthropic", 1.0, 5.0, 0.0),
            ("claude-sonnet-4-5", "anthropic", 3.0, 15.0, 0.0),
            ("gemini-2.5-flash", "google", 0.3, 2.5, 0.0),
            ("gpt-4o", "openai", 2.5, 10.0, 0.0),
            ("gpt-4o-mini", "openai", 0.15, 0.6, 0.0),
            ("llama-3.1-70b", "together", 0.88, 0.88, 0.0),
            (RERANK_MODEL, "cohere", 0.0, 0.0, 0.002),
            (EMBEDDING_MODEL, "openai", 0.02, 0.0, 0.0),
        ];
        let models = entries
            .iter()
            .map(|(model, provider, input, output, call)| ModelPrice {
                model: (*model).to_string(),
                provider: (*provider).to_string(),
                input_usd_per_mtok: *input,
                output_usd_per_mtok: *output,
                usd_per_call: *call,
            })
            .collect();
        let mut table = Self { models };
        table.sort();
        table
    }

    /// Reads a JSON array of `ModelPrice` entries.
    pub fn read_overrides(path: &Path) -> Result<Vec<ModelPrice>, GenError> {
        let bytes = std::fs::read(path).map_err(|source| GenError::io(path, source))?;
        serde_json::from_slice(&bytes).map_err(|source| GenError::Json {
            context: path.display().to_string(),
            source,
        })
    }

    /// Adds entries, replacing built-in entries with the same model name.
    pub fn merge(&mut self, overrides: Vec<ModelPrice>) {
        for entry in overrides {
            self.models.retain(|existing| existing.model != entry.model);
            self.models.push(entry);
        }
        self.sort();
    }

    /// Looks up one model.
    pub fn get(&self, model: &str) -> Option<&ModelPrice> {
        self.models.iter().find(|entry| entry.model == model)
    }

    /// Checks that prices are finite and non-negative.
    pub fn validate(&self) -> Result<(), GenError> {
        for entry in &self.models {
            let prices = [
                entry.input_usd_per_mtok,
                entry.output_usd_per_mtok,
                entry.usd_per_call,
            ];
            if entry.model.is_empty() || prices.iter().any(|p| !p.is_finite() || *p < 0.0) {
                return Err(GenError::invalid_setting(
                    "pricing",
                    format!("entry {:?} needs a name and prices >= 0", entry.model),
                ));
            }
        }
        Ok(())
    }

    fn sort(&mut self) {
        self.models
            .sort_by(|left, right| left.model.cmp(&right.model));
    }
}

/// One model and its relative weight in the mix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModelWeight {
    pub model: String,
    pub weight: u32,
}

/// Weighted choice of chat models.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModelMix {
    pub weights: Vec<ModelWeight>,
}

impl ModelMix {
    /// The default mix, `DEFAULT_MODEL_WEIGHTS`.
    pub fn default_mix() -> Self {
        let weights = DEFAULT_MODEL_WEIGHTS
            .iter()
            .map(|(model, weight)| ModelWeight {
                model: (*model).to_string(),
                weight: *weight,
            })
            .collect();
        Self { weights }
    }

    /// The mix in `--models` syntax: `name=weight,name=weight`.
    pub fn spec(&self) -> String {
        let parts: Vec<String> = self
            .weights
            .iter()
            .map(|entry| format!("{}={}", entry.model, entry.weight))
            .collect();
        parts.join(",")
    }

    /// Parses `name=weight,name=weight`; a bare name has weight 1.
    pub fn parse(spec: &str) -> Result<Self, GenError> {
        let mut weights = Vec::new();
        for part in spec
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty())
        {
            let (model, weight) = match part.split_once('=') {
                Some((model, weight)) => (model.trim(), weight.trim()),
                None => (part, "1"),
            };
            let weight: u32 = weight.parse().map_err(|_| {
                GenError::invalid_value("--models", spec, "weights are whole numbers")
            })?;
            if model.is_empty() || weight == 0 {
                return Err(GenError::invalid_value(
                    "--models",
                    spec,
                    "each entry needs a name and a weight > 0",
                ));
            }
            weights.push(ModelWeight {
                model: model.to_string(),
                weight,
            });
        }
        if weights.is_empty() {
            return Err(GenError::invalid_value(
                "--models",
                spec,
                "name at least one model",
            ));
        }
        Ok(Self { weights })
    }

    /// Checks that every model has a price.
    pub fn validate(&self, pricing: &PricingTable) -> Result<(), GenError> {
        match self
            .weights
            .iter()
            .find(|entry| pricing.get(&entry.model).is_none())
        {
            Some(missing) => Err(GenError::UnknownModel {
                model: missing.model.clone(),
            }),
            None => Ok(()),
        }
    }

    /// Picks a model according to the weights.
    pub fn pick(&self, rng: &mut Rng) -> &str {
        let total: u64 = self
            .weights
            .iter()
            .map(|entry| u64::from(entry.weight))
            .sum();
        let mut ticket = rng.below(total);
        for entry in &self.weights {
            let weight = u64::from(entry.weight);
            if ticket < weight {
                return &entry.model;
            }
            ticket -= weight;
        }
        &self.weights[self.weights.len() - 1].model
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cost_follows_the_price_formula() {
        let table = PricingTable::builtin();
        let gpt = table.get("gpt-4o").expect("built-in model");
        // 1000 * 2.5 / 1e6 + 500 * 10 / 1e6 = 0.0025 + 0.005
        assert_eq!(gpt.cost_usd(1_000, 500), 0.0075);
        let rerank = table.get(RERANK_MODEL).expect("built-in model");
        assert_eq!(rerank.cost_usd(900, 0), 0.002);
    }

    #[test]
    fn builtin_table_covers_the_default_mix_and_fixed_models() {
        let table = PricingTable::builtin();
        let mix = ModelMix::default_mix();
        mix.validate(&table).expect("default mix is priced");
        assert_eq!(ModelMix::parse(&mix.spec()).expect("spec parses"), mix);
        assert!(table.get(EMBEDDING_MODEL).is_some());
        assert!(table.get(RERANK_MODEL).is_some());
        table.validate().expect("built-in prices are valid");
    }

    #[test]
    fn mix_parses_weights_and_bare_names() {
        let mix = ModelMix::parse("gpt-4o=3, gpt-4o-mini").expect("mix parses");
        assert_eq!(mix.weights[0].weight, 3);
        assert_eq!(mix.weights[1].model, "gpt-4o-mini");
        assert_eq!(mix.weights[1].weight, 1);
    }

    #[test]
    fn mix_rejects_bad_entries() {
        assert!(ModelMix::parse("").is_err());
        assert!(ModelMix::parse("gpt-4o=0").is_err());
        assert!(ModelMix::parse("gpt-4o=x").is_err());
        assert!(ModelMix::parse("=3").is_err());
    }

    #[test]
    fn unknown_models_are_reported() {
        let mix = ModelMix::parse("made-up-model").expect("mix parses");
        let error = mix
            .validate(&PricingTable::builtin())
            .expect_err("model is unknown");
        assert!(matches!(error, GenError::UnknownModel { .. }));
    }

    #[test]
    fn pick_follows_the_weights() {
        let mix = ModelMix::parse("a=3,b=1").expect("mix parses");
        let mut rng = Rng::new(5);
        let a_count = (0..4_000).filter(|_| mix.pick(&mut rng) == "a").count();
        assert!((2_800..3_200).contains(&a_count), "got {a_count}");
    }

    #[test]
    fn merge_replaces_and_adds_entries() {
        let mut table = PricingTable::builtin();
        let before = table.models.len();
        table.merge(vec![
            ModelPrice {
                model: "gpt-4o".to_string(),
                provider: "openai".to_string(),
                input_usd_per_mtok: 1.0,
                output_usd_per_mtok: 1.0,
                usd_per_call: 0.0,
            },
            ModelPrice {
                model: "house-model".to_string(),
                provider: "self-hosted".to_string(),
                input_usd_per_mtok: 0.1,
                output_usd_per_mtok: 0.1,
                usd_per_call: 0.0,
            },
        ]);
        assert_eq!(table.models.len(), before + 1);
        assert_eq!(table.get("gpt-4o").map(|p| p.input_usd_per_mtok), Some(1.0));
        assert!(
            table
                .models
                .windows(2)
                .all(|pair| pair[0].model < pair[1].model)
        );
    }
}
