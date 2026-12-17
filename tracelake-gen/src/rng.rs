//! Deterministic pseudo-random numbers.
//!
//! The generator carries its own SplitMix64 instead of depending on `rand`:
//! seeded generators in `rand` may change their output between versions,
//! and the generator promises byte-identical output for equal seeds and
//! flags. Only integer arithmetic and exactly rounded float operations are
//! used, so the stream is the same on every platform.

const GOLDEN_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;
const STREAM_MULTIPLIER: u64 = 0xD1B5_4A32_D192_ED03;
const MIX_MULTIPLIER_1: u64 = 0xBF58_476D_1CE4_E5B9;
const MIX_MULTIPLIER_2: u64 = 0x94D0_49BB_1331_11EB;
const FLOAT_MANTISSA_BITS: u32 = 53;
const PERCENT: f64 = 100.0;
const FNV_OFFSET: u64 = 0xCBF2_9CE4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01B3;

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

    /// Starts an independent stream for one (seed, stream, index) triple,
    /// so trace 7 gets the same numbers however many traces are generated.
    pub fn derive(seed: u64, stream: u64, index: u64) -> Self {
        let stream_seed = mix(seed ^ mix(stream.wrapping_mul(GOLDEN_GAMMA)));
        Self::new(mix(stream_seed ^ index.wrapping_mul(STREAM_MULTIPLIER)))
    }

    /// Starts an independent stream for a text key, such as a span's ids.
    pub fn keyed(seed: u64, stream: u64, key: &str) -> Self {
        let hash = key.bytes().fold(FNV_OFFSET, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(FNV_PRIME)
        });
        Self::derive(seed, stream, hash)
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

    /// Returns a number in `low..=high`; returns `low` when `high < low`.
    pub fn range(&mut self, low: u64, high: u64) -> u64 {
        if high <= low {
            self.next_u64();
            return low;
        }
        low + self.below(high - low + 1)
    }

    /// Returns `range(low, high) / 100`, for scores and confidences.
    pub fn percent(&mut self, low: u64, high: u64) -> f64 {
        self.range(low, high) as f64 / PERCENT
    }

    /// Returns a float in `[0, 1)`.
    pub fn unit(&mut self) -> f64 {
        let bits = self.next_u64() >> (64 - FLOAT_MANTISSA_BITS);
        bits as f64 / (1_u64 << FLOAT_MANTISSA_BITS) as f64
    }

    /// Returns true with probability `probability`.
    pub fn chance(&mut self, probability: f64) -> bool {
        self.unit() < probability
    }

    /// Picks one item. The slice must not be empty.
    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

fn mix(value: u64) -> u64 {
    let mut z = value;
    z = (z ^ (z >> 30)).wrapping_mul(MIX_MULTIPLIER_1);
    z = (z ^ (z >> 27)).wrapping_mul(MIX_MULTIPLIER_2);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_seeds_give_equal_streams() {
        let mut left = Rng::derive(42, 1, 7);
        let mut right = Rng::derive(42, 1, 7);
        for _ in 0..100 {
            assert_eq!(left.next_u64(), right.next_u64());
        }
    }

    #[test]
    fn streams_and_indexes_are_independent() {
        let first = Rng::derive(42, 1, 7).next_u64();
        assert_ne!(first, Rng::derive(42, 1, 8).next_u64());
        assert_ne!(first, Rng::derive(42, 2, 7).next_u64());
        assert_ne!(first, Rng::derive(43, 1, 7).next_u64());
    }

    #[test]
    fn known_output_is_stable_across_releases() {
        // Pinned values: if these change, every generated corpus changes.
        let mut rng = Rng::new(0);
        assert_eq!(rng.next_u64(), 0xE220_A839_7B1D_CDAF);
        assert_eq!(rng.next_u64(), 0x6E78_9E6A_A1B9_65F4);
    }

    #[test]
    fn keyed_streams_depend_on_the_key() {
        assert_eq!(Rng::keyed(1, 2, "a/b"), Rng::keyed(1, 2, "a/b"));
        assert_ne!(Rng::keyed(1, 2, "a/b"), Rng::keyed(1, 2, "a/c"));
        assert_ne!(Rng::keyed(1, 2, "a/b"), Rng::keyed(1, 3, "a/b"));
    }

    #[test]
    fn bounded_helpers_stay_in_range() {
        let mut rng = Rng::new(9);
        for _ in 0..1_000 {
            assert!(rng.below(10) < 10);
            let value = rng.range(3, 5);
            assert!((3..=5).contains(&value));
            let unit = rng.unit();
            assert!((0.0..1.0).contains(&unit));
        }
        assert_eq!(rng.below(0), 0);
        assert_eq!(rng.range(4, 4), 4);
        assert_eq!(rng.range(5, 1), 5);
    }

    #[test]
    fn chance_respects_the_extremes() {
        let mut rng = Rng::new(3);
        for _ in 0..1_000 {
            assert!(!rng.chance(0.0));
            assert!(rng.chance(1.0));
        }
    }

    #[test]
    fn pick_returns_every_item_eventually() {
        let mut rng = Rng::new(11);
        let items = ["a", "b", "c"];
        let mut seen = [false; 3];
        for _ in 0..100 {
            let item = *rng.pick(&items);
            let position = items.iter().position(|candidate| *candidate == item);
            seen[position.expect("picked item comes from the slice")] = true;
        }
        assert_eq!(seen, [true; 3]);
    }
}
