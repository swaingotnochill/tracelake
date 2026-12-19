//! Command-line runner for the compaction lifecycle deterministic simulator.
//!
//! `cargo run -p tracelake-compact --example lifecycle_sim -- --seed 42 --ticks-max 160`
//! `cargo run -p tracelake-compact --example lifecycle_sim -- --seeds 256 --ticks-max 160`

#[path = "../tests/common/lifecycle_sim.rs"]
mod lifecycle_sim;

use lifecycle_sim::{SimResult, run_checked, run_seed_twice};

struct Flags {
    seed: Option<u64>,
    seeds: Option<u32>,
    ticks_max: u32,
}

fn next_value(args: &mut impl Iterator<Item = String>, flag: &str) -> String {
    args.next().unwrap_or_else(|| {
        eprintln!("missing value for {flag}");
        std::process::exit(2);
    })
}

fn parse_flags() -> Flags {
    let mut flags = Flags {
        seed: None,
        seeds: None,
        ticks_max: 160,
    };
    let mut args = std::env::args().skip(1);
    while let Some(argument) = args.next() {
        match argument.as_str() {
            "--seed" => {
                let value = next_value(&mut args, "--seed");
                flags.seed = Some(value.parse().unwrap_or_else(|error| {
                    eprintln!("invalid --seed {value}: {error}");
                    std::process::exit(2);
                }));
            }
            "--seeds" => {
                let value = next_value(&mut args, "--seeds");
                flags.seeds = Some(value.parse().unwrap_or_else(|error| {
                    eprintln!("invalid --seeds {value}: {error}");
                    std::process::exit(2);
                }));
            }
            "--ticks-max" => {
                let value = next_value(&mut args, "--ticks-max");
                flags.ticks_max = value.parse().unwrap_or_else(|error| {
                    eprintln!("invalid --ticks-max {value}: {error}");
                    std::process::exit(2);
                });
            }
            "--help" | "-h" => {
                println!(
                    "usage: lifecycle_sim [--seed <u64>] [--seeds <count>] [--ticks-max <u32>]"
                );
                std::process::exit(0);
            }
            other => {
                eprintln!("unknown argument: {other}");
                std::process::exit(2);
            }
        }
    }
    assert!(flags.ticks_max > 0);
    if flags.seed.is_some() && flags.seeds.is_some() {
        eprintln!("--seed and --seeds are mutually exclusive");
        std::process::exit(2);
    }
    flags
}

fn print_result(result: &SimResult) {
    println!(
        "ok seed={} phase={} converged_tick={} trace_hash=0x{:016x} records={} passes={} \
         crashes={} retries={} duplicates={} stale_publish={} early_delete={} hot_deletes={}",
        result.seed,
        result.final_phase.name(),
        result.converged_tick,
        result.trace_hash,
        result.records,
        result.passes,
        result.crashes,
        result.retries,
        result.duplicate_checks,
        result.stale_publish_checks,
        result.early_delete_checks,
        result.hot_delete_effects,
    );
}

fn main() {
    let flags = parse_flags();
    assert!(flags.ticks_max >= 96);
    if let Some(count) = flags.seeds {
        if count == 0 {
            eprintln!("--seeds must be at least 1");
            std::process::exit(2);
        }
        let mut crashes = 0u64;
        for seed in 0..u64::from(count) {
            let first = run_checked(seed, flags.ticks_max);
            let second = run_checked(seed, flags.ticks_max);
            assert_eq!(first, second, "seed={seed} is non-deterministic");
            crashes += u64::from(first.crashes);
            print_result(&first);
        }
        assert!(crashes > 0, "simulation injected no crash");
        println!("ok seeds={count} ticks_max={}", flags.ticks_max);
    } else {
        let seed = flags.seed.unwrap_or(0);
        let result = run_seed_twice(seed, flags.ticks_max);
        assert_eq!(result.seed, seed);
        assert!(result.final_phase.is_quiescent());
        print_result(&result);
    }
}
