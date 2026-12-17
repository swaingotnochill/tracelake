//! Deterministic pseudo-random numbers for plans.
//!
//! A run's plan must be rebuilt exactly from its seed, on any machine and
//! after any dependency update, so the harness carries its own SplitMix64
//! (the same generator `tracelake-gen` uses) instead of depending on `rand`,
//! whose seeded generators may change between versions. Only integer
//! arithmetic is used.

const GOLDEN_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;
const STREAM_MULTIPLIER: u64 = 0xD1B5_4A32_D192_ED03;
const MIX_MULTIPLIER_1: u64 = 0xBF58_476D_1CE4_E5B9;
const MIX_MULTIPLIER_2: u64 = 0x94D0_49BB_1331_11EB;

/// A deterministic random source (SplitMix64).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rng {
    state: u64,
}

impl Rng {
    /// Starts a stream from a raw seed.
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Starts an independent stream for one (seed, stream, index) triple.
    pub fn derive(seed: u64, stream: u64, index: u64) -> Self {
        Self::new(derive_seed(seed, stream, index))
    }

    /// Returns the next 64 random bits.
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(GOLDEN_GAMMA);
        mix(self.state)
    }

    /// Returns a number in `0..bound`; returns 0 when `bound` is 0.
    pub fn below(&mut self, bound: u64) -> u64 {
        ((u128::from(self.next_u64()) * u128::from(bound)) >> 64) as u64
    }

    /// Returns a number in `low..=high`; returns `low` when `high <= low`.
    pub fn range(&mut self, low: u64, high: u64) -> u64 {
        if high <= low {
            self.next_u64();
            return low;
        }
        low + self.below(high - low + 1)
    }

    /// Returns true `percent` times out of 100.
    pub fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    /// Returns an index into a list of `len` items; 0 when the list is empty.
    pub fn index(&mut self, len: usize) -> usize {
        self.below(len as u64) as usize
    }

    /// Returns one item of a non-empty slice.
    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.index(items.len())]
    }

    /// Returns the index of one weight, chosen in proportion to the weights;
    /// 0 when every weight is 0.
    pub fn weighted(&mut self, weights: &[u64]) -> usize {
        let total: u64 = weights.iter().sum();
        let mut point = self.below(total);
        for (index, weight) in weights.iter().enumerate() {
            if point < *weight {
                return index;
            }
            point -= *weight;
        }
        0
    }

    /// Returns a number in `0..=max` whose order of magnitude is uniform:
    /// as likely to be below 10 as between 1,000 and 10,000. Kill delays use
    /// it so that very early moments of a request are hit as often as late
    /// ones.
    pub fn log_uniform(&mut self, max: u64) -> u64 {
        let bits = u64::BITS - max.leading_zeros();
        let chosen = self.range(0, u64::from(bits));
        if chosen == 0 {
            return 0;
        }
        let high = if chosen >= u64::from(u64::BITS) {
            u64::MAX
        } else {
            (1u64 << chosen) - 1
        };
        self.range(high >> 1, high.min(max))
    }
}

/// The seed of stream `stream`, item `index`, under a parent seed. Run seeds
/// are derived from the command's seed with it.
pub fn derive_seed(seed: u64, stream: u64, index: u64) -> u64 {
    let stream_seed = mix(seed ^ mix(stream.wrapping_mul(GOLDEN_GAMMA)));
    mix(stream_seed ^ index.wrapping_mul(STREAM_MULTIPLIER))
}

/// A hash of a text (64-bit FNV-1a): the same number on every machine and
/// in every version, unlike the standard library's hashers.
pub fn hash_text(text: &str) -> u64 {
    const OFFSET: u64 = 0xCBF2_9CE4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01B3;
    text.bytes().fold(OFFSET, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(PRIME)
    })
}

fn mix(mut value: u64) -> u64 {
    value = (value ^ (value >> 30)).wrapping_mul(MIX_MULTIPLIER_1);
    value = (value ^ (value >> 27)).wrapping_mul(MIX_MULTIPLIER_2);
    value ^ (value >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_seeds_give_equal_streams() {
        let mut left = Rng::new(42);
        let mut right = Rng::new(42);
        for _ in 0..100 {
            assert_eq!(left.next_u64(), right.next_u64());
        }
    }

    #[test]
    fn the_stream_is_the_published_splitmix64() {
        // Reference values of SplitMix64 for seed 0; a change here would
        // silently change every plan.
        let mut rng = Rng::new(0);
        assert_eq!(rng.next_u64(), 0xE220_A839_7B1D_CDAF);
        assert_eq!(rng.next_u64(), 0x6E78_9E6A_A1B9_65F4);
    }

    #[test]
    fn derived_streams_differ_by_stream_and_index() {
        let base = derive_seed(7, 1, 0);
        assert_ne!(base, derive_seed(7, 1, 1));
        assert_ne!(base, derive_seed(7, 2, 0));
        assert_ne!(base, derive_seed(8, 1, 0));
        assert_eq!(base, derive_seed(7, 1, 0));
    }

    #[test]
    fn ranges_stay_inside_their_bounds() {
        let mut rng = Rng::new(1);
        for _ in 0..1000 {
            assert!((3..=9).contains(&rng.range(3, 9)));
            assert!(rng.below(5) < 5);
            assert!(rng.log_uniform(60_000) <= 60_000);
        }
        assert_eq!(rng.range(4, 4), 4);
        assert_eq!(rng.below(0), 0);
        assert_eq!(rng.log_uniform(0), 0);
    }

    #[test]
    fn log_uniform_reaches_small_and_large_values() {
        let mut rng = Rng::new(3);
        let values: Vec<u64> = (0..2000).map(|_| rng.log_uniform(500_000)).collect();
        assert!(values.contains(&0));
        assert!(values.iter().any(|value| (1..100).contains(value)));
        assert!(values.iter().any(|value| *value > 100_000));
    }

    #[test]
    fn weighted_never_picks_a_zero_weight() {
        let mut rng = Rng::new(9);
        for _ in 0..1000 {
            assert_ne!(rng.weighted(&[5, 0, 3]), 1);
        }
    }
}
