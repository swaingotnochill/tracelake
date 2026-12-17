//! The self-test: the harness damages a data directory on purpose and must
//! notice.
//!
//! A check that cannot fail is worth nothing, so `--only selftest` runs the
//! same machinery as a random run over a fixed plan, and while the server
//! is down it does to the data directory what a storage bug would: it loses
//! the hot store, loses the last log file, removes or corrupts a segment
//! file, cuts a manifest in half, or rolls the whole directory back so that
//! a deleted trace returns. A self-test run passes when the checks report
//! the invariant that the damage breaks, and fails when they report nothing.
//! One more run does no damage and must pass untouched.
//!
//! Damage to a manifest or its files must be reported as such (invariant
//! d), and not only as a server that does not answer: the harness reads the
//! manifests while the server is down, before every restart, and once more
//! when a run stops because the server did not come back.

use crate::check::{Invariant, Violation};
use crate::exec::{RunOutcome, RunSettings, Sabotage, execute};
use crate::plan::Plan;
use crate::report::describe_violation;

/// One kind of damage and what must notice it.
#[derive(Debug, Clone, Copy)]
pub struct Case {
    /// What is done to the data directory, in words.
    pub damage: &'static str,
    pub sabotage: Option<Sabotage>,
    /// The run must report at least one of these. Empty: the run must pass.
    pub expected: &'static [Invariant],
}

/// Every case of the self-test.
pub static CASES: [Case; 8] = [
    Case {
        damage: "no damage (control)",
        sabotage: None,
        expected: &[],
    },
    Case {
        damage: "the hot store is removed while the server is down",
        sabotage: Some(Sabotage::DropHotStore),
        expected: &[Invariant::RecognisedSpans],
    },
    Case {
        damage: "the newest log file of the hot store is removed",
        sabotage: Some(Sabotage::DropNewestWalFile),
        expected: &[Invariant::RecognisedSpans],
    },
    Case {
        damage: "a file the manifest names is removed",
        sabotage: Some(Sabotage::RemoveSegmentFile),
        expected: &[Invariant::Manifest],
    },
    Case {
        damage: "one byte of a file the manifest names is changed",
        sabotage: Some(Sabotage::CorruptSegmentFile),
        expected: &[Invariant::Manifest],
    },
    Case {
        damage: "the manifest is cut in half",
        sabotage: Some(Sabotage::TruncateManifest),
        expected: &[Invariant::Manifest],
    },
    Case {
        damage: "the manifest is cut in half after the harness looked at the disk, and the server starts on it",
        sabotage: Some(Sabotage::TruncateManifestLate),
        expected: &[Invariant::Manifest],
    },
    Case {
        damage: "the data directory is rolled back to before a delete",
        sabotage: Some(Sabotage::RollBack),
        expected: &[Invariant::DeletedStaysDeleted],
    },
];

/// The case a run seed stands for, so that a replay by seed repeats it.
pub fn case_of(seed: u64) -> &'static Case {
    &CASES[(seed % CASES.len() as u64) as usize]
}

/// The seed nearest below `seed` that stands for case number `case`.
pub fn seed_for_case(seed: u64, case: usize) -> u64 {
    let cases = CASES.len() as u64;
    (seed - seed % cases).saturating_add(case as u64 % cases)
}

/// Runs one self-test case. Returns its outcome, what it observed, and the
/// number of steps of its plan. The outcome holds violations only when the
/// harness failed the test: it missed the damage, or found fault where
/// there was none.
pub async fn run(seed: u64, settings: &RunSettings) -> (RunOutcome, Vec<String>, usize) {
    let case = case_of(seed);
    let plan = Plan::self_test(seed);
    let settings = RunSettings {
        sabotage: case.sabotage,
        ..settings.clone()
    };
    let mut outcome = execute(&plan, &settings).await;
    let mut notes = vec![format!("damage: {}", case.damage)];
    if case.expected.is_empty() {
        notes.push("the checks found nothing, as they must".to_string());
        return (outcome, notes, plan.steps.len());
    }
    let noticed = outcome
        .violations
        .iter()
        .find(|violation| case.expected.contains(&violation.invariant));
    match noticed {
        Some(violation) => {
            notes.push(format!(
                "noticed ({} violations), first: {}",
                outcome.violations.len(),
                describe_violation(violation)
            ));
            outcome.violations.clear();
        }
        None => outcome.violations.push(Violation::general(
            Invariant::Harness,
            format!(
                "the checks did not notice the damage ({}); they must report one of {:?}",
                case.damage, case.expected
            ),
        )),
    }
    (outcome, notes, plan.steps.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_seed_stands_for_one_case_and_every_case_has_a_seed() {
        for (number, case) in CASES.iter().enumerate() {
            for seed in [0, 7, 1_000_003, u64::MAX - 20] {
                let chosen = seed_for_case(seed, number);
                assert!(std::ptr::eq(case_of(chosen), case));
            }
        }
    }

    #[test]
    fn only_the_control_case_does_no_damage() {
        let harmless: Vec<&Case> = CASES
            .iter()
            .filter(|case| case.sabotage.is_none())
            .collect();
        assert_eq!(harmless.len(), 1);
        assert!(harmless[0].expected.is_empty());
        assert!(
            CASES
                .iter()
                .filter(|case| case.sabotage.is_some())
                .all(|case| !case.expected.is_empty())
        );
    }
}
