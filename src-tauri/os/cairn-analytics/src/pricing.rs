use cairn_models_types::identity;

pub(crate) const PRICE_SOURCE_DATE: &str = "2026-12-07";

// WHY: Changing this threshold requires re-folding persisted prompt-tier components.
pub(crate) const LONG_PROMPT_TOKENS: i64 = 100_000;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Components {
    pub input: i64,
    pub cache_read: i64,
    pub cache_create: i64,
    pub output: i64,
}

impl Components {
    pub(crate) fn prompt(&self) -> i64 {
        self.input + self.cache_read + self.cache_create
    }

    fn minus(self, other: Self) -> Self {
        Self {
            input: self.input - other.input,
            cache_read: self.cache_read - other.cache_read,
            cache_create: self.cache_create - other.cache_create,
            output: self.output - other.output,
        }
    }

    fn without_output(self) -> Self {
        Self { output: 0, ..self }
    }

    fn output_only(self) -> Self {
        Self {
            output: self.output,
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TieredUsage {
    pub all: Components,
    pub long_prompt: Components,
}

impl TieredUsage {
    pub(crate) fn input_side(&self) -> Self {
        Self {
            all: self.all.without_output(),
            long_prompt: self.long_prompt.without_output(),
        }
    }

    pub(crate) fn output_side(&self) -> Self {
        Self {
            all: self.all.output_only(),
            long_prompt: self.long_prompt.output_only(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Rates {
    input: f64,
    cache_read: f64,
    cache_write: f64,
    output: f64,
}

impl Rates {
    fn cost(&self, tokens: Components) -> f64 {
        (tokens.input as f64 * self.input
            + tokens.cache_read as f64 * self.cache_read
            + tokens.cache_create as f64 * self.cache_write
            + tokens.output as f64 * self.output)
            / 1_000_000.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ModelPrice {
    base: Rates,
    long_prompt: Option<Rates>,
}

impl ModelPrice {
    const fn new(input: f64, cache_read: f64, cache_write: f64, output: f64) -> Self {
        Self {
            base: Rates {
                input,
                cache_read,
                cache_write,
                output,
            },
            long_prompt: None,
        }
    }

    const fn above_long_prompt(
        self,
        input: f64,
        cache_read: f64,
        cache_write: f64,
        output: f64,
    ) -> Self {
        Self {
            long_prompt: Some(Rates {
                input,
                cache_read,
                cache_write,
                output,
            }),
            ..self
        }
    }

    fn cost(&self, usage: &TieredUsage) -> f64 {
        match self.long_prompt {
            Some(long) => {
                self.base.cost(usage.all.minus(usage.long_prompt)) + long.cost(usage.long_prompt)
            }
            None => self.base.cost(usage.all),
        }
    }
}

const FABLE: ModelPrice = ModelPrice::new(10.0, 1.0, 12.50, 50.0);
const FABLE_5_1: ModelPrice = ModelPrice::new(10.0, 0.25, 12.50, 50.0);
const FABLE_5_2: ModelPrice = ModelPrice::new(8.0, 0.20, 10.0, 40.0);
const OPUS_5_6: ModelPrice = ModelPrice::new(4.0, 0.20, 5.0, 20.0);
const OPUS_5_5: ModelPrice = ModelPrice::new(4.0, 0.20, 5.0, 20.0);
const OPUS_4_5: ModelPrice = ModelPrice::new(5.0, 0.50, 6.25, 25.0);
const OPUS_LEGACY: ModelPrice = ModelPrice::new(15.0, 1.50, 18.75, 75.0);
const SONNET_5_6: ModelPrice = ModelPrice::new(2.0, 0.10, 2.50, 10.0);
const SONNET_5_5: ModelPrice = ModelPrice::new(2.0, 0.10, 2.50, 10.0);
const SONNET_5: ModelPrice = ModelPrice::new(2.0, 0.20, 2.50, 10.0);
const SONNET_4: ModelPrice = ModelPrice::new(3.0, 0.30, 3.75, 15.0);
const HAIKU_5_5: ModelPrice =
    ModelPrice::new(0.10, 0.01, 0.125, 0.50).above_long_prompt(0.50, 0.05, 0.625, 2.50);
const HAIKU_4_5: ModelPrice = ModelPrice::new(1.0, 0.10, 1.25, 5.0);

const GPT_6_2_ASTRA: ModelPrice = ModelPrice::new(8.0, 0.40, 10.0, 40.0);
const GPT_6_2_SOL: ModelPrice = ModelPrice::new(2.0, 0.10, 2.50, 10.0);
const GPT_6_ASTRA: ModelPrice = ModelPrice::new(10.0, 1.0, 12.50, 50.0);
const GPT_6_1_SOL: ModelPrice = ModelPrice::new(2.0, 0.10, 2.50, 10.0);
const GPT_6_SOL: ModelPrice = ModelPrice::new(2.0, 0.20, 2.50, 10.0);
const GPT_6_LUNA: ModelPrice = ModelPrice::new(0.10, 0.01, 0.125, 0.50);
const GPT_5_6_SOL: ModelPrice = ModelPrice::new(5.0, 0.50, 6.25, 30.0);
const GPT_5_6_TERRA: ModelPrice = ModelPrice::new(2.0, 0.20, 2.50, 12.0);
const GPT_5_6_LUNA: ModelPrice = ModelPrice::new(0.20, 0.02, 0.25, 1.20);
const GPT_5_5: ModelPrice = ModelPrice::new(5.0, 0.50, 5.0, 30.0);
const GPT_5_4: ModelPrice = ModelPrice::new(2.50, 0.25, 2.50, 15.0);
const GPT_5_4_MINI: ModelPrice = ModelPrice::new(0.75, 0.075, 0.75, 4.50);

pub(crate) const ALIAS_GENERATIONS: [(&str, &str); 4] = [
    ("haiku", "claude-haiku-5-5"),
    ("sonnet", "claude-sonnet-5-6"),
    ("opus", "claude-opus-5-6"),
    ("fable", "claude-fable-5-2"),
];

const HAIKU_3_5: ModelPrice = ModelPrice::new(0.80, 0.08, 1.0, 4.0);
const GPT_5: ModelPrice = ModelPrice::new(1.25, 0.125, 1.25, 10.0);
const CODEX_MINI: ModelPrice = ModelPrice::new(1.50, 0.375, 1.50, 6.0);
const GPT_5_3_CODEX: ModelPrice = ModelPrice::new(1.75, 0.175, 1.75, 14.0);
const GPT_6_1_TERRA: ModelPrice = ModelPrice::new(1.0, 0.05, 1.25, 5.0);

const GEMINI_4_NEON: ModelPrice = ModelPrice::new(3.0, 0.15, 3.0, 15.0);
const GEMINI_4_CARBON: ModelPrice = ModelPrice::new(4.0, 0.20, 4.0, 20.0);
const GEMINI_4_HYDROGEN: ModelPrice = ModelPrice::new(1.50, 0.075, 1.50, 7.50);
const GEMINI_HELIUM: ModelPrice = ModelPrice::new(1.50, 0.075, 1.50, 7.50);

const PRICES: &[(&str, ModelPrice)] = &[
    ("gemini-4-neon", GEMINI_4_NEON),
    ("gemini-4-carbon", GEMINI_4_CARBON),
    ("gemini-4-hydrogen", GEMINI_4_HYDROGEN),
    ("gemini-helium", GEMINI_HELIUM),
    ("claude-fable-5", FABLE),
    ("claude-fable-5.1", FABLE_5_1),
    ("claude-fable-5.2", FABLE_5_2),
    ("claude-opus-5.6", OPUS_5_6),
    ("claude-opus-5.5", OPUS_5_5),
    ("claude-opus-4.5", OPUS_4_5),
    ("claude-opus-4.6", OPUS_4_5),
    ("claude-opus-4.7", OPUS_4_5),
    ("claude-opus-4.8", OPUS_4_5),
    ("claude-opus-5", OPUS_4_5),
    ("claude-opus-4", OPUS_LEGACY),
    ("claude-opus-4.1", OPUS_LEGACY),
    ("claude-sonnet-5.6", SONNET_5_6),
    ("claude-sonnet-5.5", SONNET_5_5),
    ("claude-sonnet-4", SONNET_4),
    ("claude-sonnet-4.5", SONNET_4),
    ("claude-sonnet-4.6", SONNET_4),
    ("claude-sonnet-5", SONNET_5),
    ("claude-haiku-5.5", HAIKU_5_5),
    ("claude-haiku-4.5", HAIKU_4_5),
    ("claude-haiku-3.5", HAIKU_3_5),
    ("gpt-6.2-astra", GPT_6_2_ASTRA),
    ("gpt-6.2-sol", GPT_6_2_SOL),
    ("gpt-6-astra", GPT_6_ASTRA),
    ("gpt-6.1-sol", GPT_6_1_SOL),
    ("gpt-6.1-terra", GPT_6_1_TERRA),
    ("gpt-6-sol", GPT_6_SOL),
    ("gpt-6-luna", GPT_6_LUNA),
    ("gpt-5.6-sol", GPT_5_6_SOL),
    ("gpt-5.6-terra", GPT_5_6_TERRA),
    ("gpt-5.6-luna", GPT_5_6_LUNA),
    ("gpt-5.5", GPT_5_5),
    ("gpt-5.4", GPT_5_4),
    ("gpt-5.4-mini", GPT_5_4_MINI),
    ("gpt-5.3-codex", GPT_5_3_CODEX),
    ("gpt-5", GPT_5),
    ("gpt-5-codex", GPT_5),
    ("codex-mini-latest", CODEX_MINI),
];

fn canonical_for(backend: &str, model: &str) -> Option<&'static str> {
    let model = model.trim().to_ascii_lowercase();
    let model = model.strip_suffix("[1m]").unwrap_or(&model);
    if let Some((_, concrete)) = ALIAS_GENERATIONS
        .iter()
        .find(|(alias, _)| alias.eq_ignore_ascii_case(model))
    {
        return identity::for_offer("claude", concrete, None);
    }
    identity::for_offer(backend, model, None).or_else(|| identity::for_offer("claude", model, None))
}

fn price_for(backend: &str, model: Option<&str>) -> Option<ModelPrice> {
    let canonical = canonical_for(backend, model?)?;
    PRICES
        .iter()
        .find_map(|(id, price)| (*id == canonical).then_some(*price))
}

pub(crate) fn canonical_model(backend: &str, model: &str) -> Option<&'static str> {
    canonical_for(backend, model)
}

pub(crate) fn base_rates(canonical: &str) -> Option<[f64; 4]> {
    PRICES.iter().find_map(|(id, price)| {
        (*id == canonical).then_some([
            price.base.input,
            price.base.cache_read,
            price.base.cache_write,
            price.base.output,
        ])
    })
}

pub(crate) fn component_costs_usd(
    backend: &str,
    model: Option<&str>,
    usage: &TieredUsage,
) -> Option<[f64; 4]> {
    let price = price_for(backend, model)?;
    let only = |pick: fn(&Components) -> Components| {
        price.cost(&TieredUsage {
            all: pick(&usage.all),
            long_prompt: pick(&usage.long_prompt),
        })
    };
    Some([
        only(|c| Components {
            input: c.input,
            ..Components::default()
        }),
        only(|c| Components {
            cache_read: c.cache_read,
            ..Components::default()
        }),
        only(|c| Components {
            cache_create: c.cache_create,
            ..Components::default()
        }),
        only(|c| Components {
            output: c.output,
            ..Components::default()
        }),
    ])
}

pub(crate) fn cost_usd(backend: &str, model: Option<&str>, usage: &TieredUsage) -> f64 {
    price_for(backend, model).map_or(0.0, |price| price.cost(usage))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn short(input: i64, cache_read: i64, cache_create: i64, output: i64) -> TieredUsage {
        TieredUsage {
            all: Components {
                input,
                cache_read,
                cache_create,
                output,
            },
            long_prompt: Components::default(),
        }
    }

    #[test]
    fn antigravity_prices_families_and_every_declared_effort() {
        for (family, rates) in [
            ("gemini-4-neon", [3.0, 0.15, 3.0, 15.0]),
            ("gemini-4-carbon", [4.0, 0.20, 4.0, 20.0]),
            ("gemini-4-hydrogen", [1.50, 0.075, 1.50, 7.50]),
            ("gemini-helium", [1.50, 0.075, 1.50, 7.50]),
        ] {
            let spec = cairn_models_types::catalog::agy_model_spec(family).unwrap();
            for slug in std::iter::once(family.to_string()).chain(
                spec.efforts
                    .iter()
                    .map(|effort| format!("{family}-{effort}")),
            ) {
                assert_eq!(canonical_model("agy", &slug), Some(family));
                let usage = short(1_000_000, 1_000_000, 1_000_000, 1_000_000);
                assert_eq!(component_costs_usd("agy", Some(&slug), &usage), Some(rates));
                let long = TieredUsage {
                    long_prompt: usage.all,
                    ..usage
                };
                assert_eq!(
                    cost_usd("agy", Some(&slug), &long),
                    rates.iter().sum::<f64>()
                );
            }
        }
        for unknown in [
            "gemini-4-neon-ultra",
            "gemini-4-carbon-xhigh",
            "gemini-99-high",
        ] {
            assert_eq!(canonical_model("agy", unknown), None);
            assert_eq!(
                component_costs_usd("agy", Some(unknown), &short(1, 2, 3, 4)),
                None
            );
        }
    }

    #[test]
    fn haiku_five_five_prices_each_request_at_its_prompt_tier() {
        let a = Components {
            input: 1_000,
            cache_read: 99_000,
            cache_create: 0,
            output: 500,
        };
        let b = Components {
            input: 1,
            cache_read: 90_000,
            cache_create: 10_000,
            output: 500,
        };
        let usage = TieredUsage {
            all: Components {
                input: a.input + b.input,
                cache_read: a.cache_read + b.cache_read,
                cache_create: a.cache_create + b.cache_create,
                output: a.output + b.output,
            },
            long_prompt: b,
        };
        let a_cost = (100.0 + 990.0 + 250.0) / 1e6;
        let b_cost = (0.5 + 4_500.0 + 6_250.0 + 1_250.0) / 1e6;
        {
            let model = "haiku";
            let cost = cost_usd("claude", Some(model), &usage);
            assert!((cost - (a_cost + b_cost)).abs() < 1e-12, "{model}: {cost}");
        }
        let sides = cost_usd("claude", Some("haiku"), &usage.input_side())
            + cost_usd("claude", Some("haiku"), &usage.output_side());
        assert!((sides - (a_cost + b_cost)).abs() < 1e-12, "sides {sides}");
    }

    #[test]
    fn models_without_a_long_tier_ignore_the_split() {
        let all = Components {
            input: 1_000,
            cache_read: 200_000,
            cache_create: 0,
            output: 1_000,
        };
        let split = TieredUsage {
            all,
            long_prompt: all,
        };
        {
            let model = "sonnet";
            assert_eq!(
                cost_usd("claude", Some(model), &split),
                cost_usd("claude", Some(model), &short(1_000, 200_000, 0, 1_000)),
                "{model}"
            );
        }
    }

    #[test]
    fn alias_generations_cover_every_claude_alias() {
        let mut aliases: Vec<String> = cairn_models_types::catalog::claude_models()
            .into_iter()
            .map(|model| model.id)
            .collect();
        let mut covered: Vec<String> = ALIAS_GENERATIONS
            .iter()
            .map(|(alias, _)| alias.to_string())
            .collect();
        aliases.sort();
        covered.sort();
        assert_eq!(covered, aliases);
    }

    #[test]
    fn price_keys_are_unique_canonical_ids() {
        let mut seen = std::collections::BTreeSet::new();
        for (id, _) in PRICES {
            assert!(identity::canonical(id).is_some(), "{id}");
            assert!(seen.insert(id), "duplicate price for {id}");
        }
        for (_, concrete) in ALIAS_GENERATIONS {
            let id = identity::for_offer("claude", concrete, None).expect(concrete);
            assert!(PRICES.iter().any(|(key, _)| *key == id), "{concrete}");
        }
    }

    #[test]
    fn aliases_are_backend_independent_and_normalized() {
        for backend in ["claude", "openrouter"] {
            for model in ["opus", "  OPUS[1M]  ", "claude-opus-5-6"] {
                assert_eq!(price_for(backend, Some(model)), Some(OPUS_5_6));
            }
            for model in ["sonnet", "claude-sonnet-5-6"] {
                assert_eq!(price_for(backend, Some(model)), Some(SONNET_5_6));
            }
            assert_eq!(price_for(backend, Some("claude-opus-5-5")), Some(OPUS_5_5));
            assert_eq!(
                price_for(backend, Some("claude-sonnet-5-5")),
                Some(SONNET_5_5)
            );
            assert_eq!(
                price_for(backend, Some("claude-sonnet-4-5-20250929")),
                Some(SONNET_4)
            );
        }
        assert_eq!(
            price_for("openrouter", Some("anthropic/claude-opus-4.6")),
            Some(OPUS_4_5)
        );
        assert_eq!(
            price_for("openrouter", Some("anthropic/claude-sonnet-5.6")),
            Some(SONNET_5_6)
        );
    }

    #[test]
    fn substrings_and_unknown_versions_never_inherit_prices() {
        for model in [
            "my-opus-model",
            "not-gpt-5.4",
            "codex",
            "claude-opus-99-7",
            "claude-opus-4-6-20990101",
            "gpt-5.4-unlisted",
            "gpt-6.1",
            "gpt-6-1-sol",
            "someone/claude-opus-4.6",
            "gpt-oss-20b",
        ] {
            assert_eq!(price_for("openrouter", Some(model)), None, "{model}");
        }
    }

    #[test]
    fn unknown_models_are_unpriced() {
        assert_eq!(price_for("claude", Some("mystery-model")), None);
        assert_eq!(price_for("claude", None), None);
    }
}
