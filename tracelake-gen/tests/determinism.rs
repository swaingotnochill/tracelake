//! Same seed and flags give identical bytes; a different seed does not.

mod common;

use common::{files, fnv1a, write};
use tracelake_gen::{GenConfig, Shape};

fn config() -> GenConfig {
    GenConfig {
        traces: 40,
        twins: 3,
        error_rate: 0.05,
        timeout_rate: 0.05,
        ..GenConfig::default()
    }
}

#[test]
fn same_seed_and_flags_give_identical_bytes() {
    for out_of_order in [false, true] {
        let (first, _) = write(&config(), |output| {
            output.out_of_order = out_of_order;
            output.batch_spans = 50;
            output.late_rate = 0.2;
        });
        let (second, _) = write(&config(), |output| {
            output.out_of_order = out_of_order;
            output.batch_spans = 50;
            output.late_rate = 0.2;
        });
        let first = files(&first.path().join("out"));
        let second = files(&second.path().join("out"));
        assert!(first.len() > 2, "expected several batches");
        assert_eq!(first, second);
    }
}

#[test]
fn a_different_seed_gives_different_bytes() {
    let (first, _) = write(&config(), |_| {});
    let (second, _) = write(
        &GenConfig {
            seed: 43,
            ..config()
        },
        |_| {},
    );
    let first = files(&first.path().join("out"));
    let second = files(&second.path().join("out"));
    assert_ne!(first[0].1, second[0].1);
}

#[test]
fn every_shape_is_deterministic() {
    for shape in [Shape::Support, Shape::Coding, Shape::Rag] {
        let config = GenConfig { shape, ..config() };
        let (first, _) = write(&config, |_| {});
        let (second, _) = write(&config, |_| {});
        assert_eq!(
            files(&first.path().join("out")),
            files(&second.path().join("out"))
        );
    }
}

/// Pins the exact output of one small run. If this fails after a deliberate
/// change to the generator, every corpus generated before changes too:
/// update the value and say so in the change.
#[test]
fn output_bytes_are_pinned() {
    let (dir, _) = write(&config(), |output| {
        output.out_of_order = true;
        output.late_rate = 0.2;
    });
    let mut hash = 0xCBF2_9CE4_8422_2325;
    for (name, bytes) in files(&dir.path().join("out")) {
        hash = fnv1a(name.as_bytes(), hash);
        hash = fnv1a(&bytes, hash);
    }
    assert_eq!(hash, PINNED_HASH, "output changed: {hash:#018x}");
}

const PINNED_HASH: u64 = 0x265A_C2A1_186C_A78E;
