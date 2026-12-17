//! Property-based tests for the span storage key codec in `tracelake_core::key`.

use proptest::prelude::*;
use tracelake_core::{
    SpanKey, decode_key_namespace, decode_namespace_stats_key, decode_span_key,
    encode_namespace_stats_key, encode_record_key, encode_record_tombstone_key, encode_span_key,
    encode_trace_tombstone_key, namespace_prefix, namespace_stats_marker_key,
    namespace_stats_prefix, namespaced_key_prefixes, tenant_prefix, trace_prefix,
};

/// Small fixed alphabet for id segments: printable, no '/', deterministic.
const SEGMENT_ALPHABET: &[char] = &['a', 'b', 'z', '0', '9', '-', '_'];

/// One admissible id segment: non-empty, no '/', 1..=16 chars.
fn segment() -> impl Strategy<Value = String> {
    prop::collection::vec(proptest::sample::select(SEGMENT_ALPHABET), 1..=16)
        .prop_map(|chars| chars.into_iter().collect())
}

/// Any non-negative i64 encodes: the widest value (19 digits) still fits the
/// zero-padded width-20 timestamp segment.
fn timestamp() -> impl Strategy<Value = i64> {
    0i64..=i64::MAX
}

/// Which of the four namespaced key shapes to build.
const KEY_KINDS: usize = 4;

/// Builds one namespaced key of the given kind: span, record, trace
/// tombstone, or record tombstone. `leaf` fills the trace, table, span, and
/// record ids.
fn namespaced_key(kind: usize, tenant: &str, namespace: &str, leaf: &str, ts: i64) -> Vec<u8> {
    match kind % KEY_KINDS {
        0 => encode_span_key(tenant, namespace, leaf, ts, leaf),
        1 => encode_record_key(tenant, namespace, leaf, leaf),
        2 => encode_trace_tombstone_key(tenant, namespace, leaf),
        _ => encode_record_tombstone_key(tenant, namespace, leaf, leaf),
    }
    .expect("admissible segments should encode")
}

/// First kind that lives under the tombstone root; the kinds after it do too.
const TOMBSTONE_KIND: usize = 2;

/// A kind under the same key root as `kind`: spans and records each have their
/// own root, trace and record tombstones share one.
fn same_root_kind(kind: usize, pick: usize) -> usize {
    if kind % KEY_KINDS >= TOMBSTONE_KIND {
        TOMBSTONE_KIND + pick % (KEY_KINDS - TOMBSTONE_KIND)
    } else {
        kind % KEY_KINDS
    }
}

/// How `neighbour` derives an id: equal, extended, shortened, or unrelated.
const NEIGHBOUR_MODES: u8 = 4;

/// An id that sorts near `base`: `base` itself, `base` plus `suffix`,
/// `base` minus its last character, or `fresh`.
fn neighbour(base: &str, fresh: &str, suffix: &str, mode: u8) -> String {
    match mode % NEIGHBOUR_MODES {
        0 => base.to_string(),
        1 => format!("{base}{suffix}"),
        2 if base.len() > 1 => base[..base.len() - 1].to_string(),
        _ => fresh.to_string(),
    }
}

proptest! {
    /// K-RT: decode(encode(components)) recovers every component.
    #[test]
    fn encode_decode_round_trips_all_admissible_keys(
        tenant in segment(),
        namespace in segment(),
        trace in segment(),
        span in segment(),
        ts in timestamp(),
    ) {
        let key = encode_span_key(&tenant, &namespace, &trace, ts, &span)
            .expect("admissible segments should encode");
        let decoded = decode_span_key(&key)
            .expect("encoded keys should decode");

        prop_assert_eq!(
            decoded,
            SpanKey {
                tenant_id: tenant,
                namespace,
                trace_id: trace,
                start_time_ns: ts,
                span_id: span,
            }
        );
    }

    /// K-ORD: equal-width zero padding keeps byte order equal to
    /// (timestamp, span_id) order within one trace.
    #[test]
    fn keys_order_by_timestamp_then_span_id(
        tenant in segment(),
        namespace in segment(),
        trace in segment(),
        span_a in segment(),
        span_b in segment(),
        ts_a in timestamp(),
        ts_b in timestamp(),
    ) {
        let key_a = encode_span_key(&tenant, &namespace, &trace, ts_a, &span_a)
            .expect("admissible segments should encode");
        let key_b = encode_span_key(&tenant, &namespace, &trace, ts_b, &span_b)
            .expect("admissible segments should encode");

        if ts_a < ts_b {
            prop_assert!(key_a < key_b);
        } else if ts_a > ts_b {
            prop_assert!(key_b < key_a);
        } else if span_a < span_b {
            prop_assert!(key_a < key_b);
        } else if span_b < span_a {
            prop_assert!(key_b < key_a);
        } else {
            prop_assert_eq!(key_a, key_b);
        }
    }

    /// K-ISO: a span key never falls under another trace's prefix — the
    /// guarantee SlateDB prefix scans rely on for trace isolation.
    #[test]
    fn trace_prefixes_never_cross_into_other_traces(
        tenant in segment(),
        namespace in segment(),
        trace_a in segment(),
        trace_b in segment(),
        ts in timestamp(),
        span in segment(),
    ) {
        prop_assume!(trace_a != trace_b);

        let key_a = encode_span_key(&tenant, &namespace, &trace_a, ts, &span)
            .expect("admissible segments should encode");
        let key_b = encode_span_key(&tenant, &namespace, &trace_b, ts, &span)
            .expect("admissible segments should encode");
        let prefix_a = trace_prefix(&tenant, &namespace, &trace_a)
            .expect("admissible segments should encode");
        let prefix_b = trace_prefix(&tenant, &namespace, &trace_b)
            .expect("admissible segments should encode");

        prop_assert!(!key_a.starts_with(&prefix_b));
        prop_assert!(!key_b.starts_with(&prefix_a));
        prop_assert!(key_a.starts_with(&prefix_a));
        prop_assert!(key_b.starts_with(&prefix_b));
    }

    /// K-PFX: prefixes nest — every span key carries its tenant, namespace,
    /// and trace prefixes, and the trace prefix nests inside the namespace
    /// prefix, which nests inside the tenant prefix.
    #[test]
    fn encoded_keys_nest_tenant_namespace_and_trace_prefixes(
        tenant in segment(),
        namespace in segment(),
        trace in segment(),
        ts in timestamp(),
        span in segment(),
    ) {
        let key = encode_span_key(&tenant, &namespace, &trace, ts, &span)
            .expect("admissible segments should encode");
        let tenant_pfx = tenant_prefix(&tenant).expect("admissible segments should encode");
        let namespace_pfx = namespace_prefix(&tenant, &namespace)
            .expect("admissible segments should encode");
        let trace_pfx = trace_prefix(&tenant, &namespace, &trace)
            .expect("admissible segments should encode");

        prop_assert!(key.starts_with(&trace_pfx));
        prop_assert!(trace_pfx.starts_with(&namespace_pfx));
        prop_assert!(namespace_pfx.starts_with(&tenant_pfx));
    }

    /// K-REJ: the decoder is total — arbitrary bytes return Ok or Err, never
    /// panic — and any key it accepts is a fixpoint of encode/decode.
    #[test]
    fn decode_never_panics_and_reaccepts_what_it_returns(
        bytes in prop::collection::vec(any::<u8>(), 0..=64),
    ) {
        if let Ok(decoded) = decode_span_key(&bytes) {
            let re_encoded = encode_span_key(
                &decoded.tenant_id,
                &decoded.namespace,
                &decoded.trace_id,
                decoded.start_time_ns,
                &decoded.span_id,
            )
            .expect("decoded segments re-encode");
            prop_assert_eq!(
                decode_span_key(&re_encoded).expect("re-encoded keys decode"),
                decoded
            );
        }
    }

    /// K-NS: every span, record, and tombstone key decodes to the tenant and
    /// namespace it was encoded with.
    #[test]
    fn every_namespaced_key_decodes_its_tenant_and_namespace(
        kind in 0..KEY_KINDS,
        tenant in segment(),
        namespace in segment(),
        leaf in segment(),
        ts in timestamp(),
    ) {
        let key = namespaced_key(kind, &tenant, &namespace, &leaf, ts);
        let owner = decode_key_namespace(&key).expect("encoded keys should decode");

        prop_assert_eq!(owner.tenant_id, tenant);
        prop_assert_eq!(owner.namespace, namespace);
    }

    /// K-SEEK: the seek key sorts after every key of its own namespace, and a
    /// key of any other namespace under the same root sorts before it exactly
    /// when it sorts before the decoded key — so seeking never skips the next
    /// namespace. Neighbouring ids (equal, extended, shortened) are generated
    /// on purpose: they are the ones that sort next to each other.
    #[test]
    fn the_seek_key_skips_exactly_its_own_namespace(
        kind in 0..KEY_KINDS,
        other_pick in 0..KEY_KINDS,
        tenant in segment(),
        namespace in segment(),
        tenant_mode in 0..NEIGHBOUR_MODES,
        namespace_mode in 0..NEIGHBOUR_MODES,
        fresh_tenant in segment(),
        fresh_namespace in segment(),
        suffix in segment(),
        leaf in segment(),
        same_leaf in segment(),
        other_leaf in segment(),
        ts in timestamp(),
        other_ts in timestamp(),
    ) {
        let key = namespaced_key(kind, &tenant, &namespace, &leaf, ts);
        let seek = decode_key_namespace(&key)
            .expect("encoded keys should decode")
            .next_namespace_key;
        prop_assert!(seek > key);

        let same = namespaced_key(kind, &tenant, &namespace, &same_leaf, other_ts);
        prop_assert!(same < seek);

        let other_tenant = neighbour(&tenant, &fresh_tenant, &suffix, tenant_mode);
        let other_namespace = neighbour(&namespace, &fresh_namespace, &suffix, namespace_mode);
        prop_assume!((&tenant, &namespace) != (&other_tenant, &other_namespace));
        let other_kind = same_root_kind(kind, other_pick);
        let other = namespaced_key(other_kind, &other_tenant, &other_namespace, &other_leaf, other_ts);
        prop_assert_eq!(other < seek, other < key);
    }

    /// K-NSPFX: a tenant's prefixes match exactly the keys of that tenant, and
    /// the unscoped prefixes match every namespaced key.
    #[test]
    fn namespaced_prefixes_match_exactly_their_tenants_keys(
        kind in 0..KEY_KINDS,
        tenant in segment(),
        asked in segment(),
        namespace in segment(),
        leaf in segment(),
        ts in timestamp(),
    ) {
        let key = namespaced_key(kind, &tenant, &namespace, &leaf, ts);
        let scoped = namespaced_key_prefixes(Some(&asked)).expect("admissible tenant");
        let all = namespaced_key_prefixes(None).expect("no tenant is always valid");

        prop_assert_eq!(scoped.iter().any(|prefix| key.starts_with(prefix)), tenant == asked);
        prop_assert!(all.iter().any(|prefix| key.starts_with(prefix)));
    }

    /// K-NSREJ: decoding arbitrary bytes never panics, and an accepted key
    /// starts with its seek key minus the final byte, which it sorts below.
    #[test]
    fn decode_key_namespace_is_total(
        bytes in prop::collection::vec(any::<u8>(), 0..=64),
    ) {
        if let Ok(owner) = decode_key_namespace(&bytes) {
            let (_, stem) = owner
                .next_namespace_key
                .split_last()
                .expect("seek keys are never empty");
            prop_assert!(bytes.starts_with(stem));
            prop_assert!(owner.next_namespace_key > bytes);
        }
    }

    /// K-STRT: a namespace statistics key decodes to the tenant and namespace
    /// it was encoded with.
    #[test]
    fn namespace_stats_keys_round_trip(
        tenant in segment(),
        namespace in segment(),
    ) {
        let key = encode_namespace_stats_key(&tenant, &namespace)
            .expect("admissible segments should encode");

        prop_assert_eq!(
            decode_namespace_stats_key(&key).expect("encoded keys should decode"),
            (tenant, namespace)
        );
    }

    /// K-STPFX: a tenant's statistics prefix matches exactly that tenant's
    /// statistics keys, the unscoped prefix matches all of them, and neither
    /// matches the marker key. Neighbouring tenant ids are generated on
    /// purpose: one id being a prefix of the other is the case that could leak.
    #[test]
    fn namespace_stats_prefixes_match_exactly_their_tenants_keys(
        tenant in segment(),
        fresh in segment(),
        suffix in segment(),
        mode in 0..NEIGHBOUR_MODES,
        namespace in segment(),
    ) {
        let asked = neighbour(&tenant, &fresh, &suffix, mode);
        let key = encode_namespace_stats_key(&tenant, &namespace)
            .expect("admissible segments should encode");
        let scoped = namespace_stats_prefix(Some(&asked)).expect("admissible tenant");
        let all = namespace_stats_prefix(None).expect("no tenant is always valid");

        prop_assert_eq!(key.starts_with(&scoped), tenant == asked);
        prop_assert!(key.starts_with(&all));
        prop_assert!(!namespace_stats_marker_key().starts_with(&scoped));
        prop_assert!(!namespace_stats_marker_key().starts_with(&all));
    }

    /// K-STISO: statistics keys and data keys never meet. No span, record, or
    /// tombstone prefix matches a statistics key, no statistics prefix matches
    /// a data key, and neither decoder accepts the other family.
    #[test]
    fn namespace_stats_keys_are_disjoint_from_data_keys(
        kind in 0..KEY_KINDS,
        tenant in segment(),
        namespace in segment(),
        leaf in segment(),
        ts in timestamp(),
    ) {
        let stats_key = encode_namespace_stats_key(&tenant, &namespace)
            .expect("admissible segments should encode");
        let data_key = namespaced_key(kind, &tenant, &namespace, &leaf, ts);
        let data_prefixes = namespaced_key_prefixes(None).expect("no tenant is always valid");
        let stats_prefix = namespace_stats_prefix(None).expect("no tenant is always valid");

        prop_assert!(!data_prefixes.iter().any(|prefix| stats_key.starts_with(prefix)));
        prop_assert!(!data_key.starts_with(&stats_prefix));
        prop_assert!(decode_key_namespace(&stats_key).is_err());
        prop_assert!(decode_namespace_stats_key(&data_key).is_err());
    }

    /// K-STREJ: decoding arbitrary bytes never panics, and an accepted key is
    /// exactly the encoding of what it decoded to.
    #[test]
    fn decode_namespace_stats_key_is_total(
        bytes in prop::collection::vec(any::<u8>(), 0..=64),
        tenant in segment(),
        namespace in segment(),
        cut in 0usize..=64,
    ) {
        let mut truncated = encode_namespace_stats_key(&tenant, &namespace)
            .expect("admissible segments should encode");
        truncated.truncate(cut);

        for candidate in [bytes, truncated] {
            if let Ok((tenant, namespace)) = decode_namespace_stats_key(&candidate) {
                prop_assert_eq!(
                    encode_namespace_stats_key(&tenant, &namespace).expect("decoded ids encode"),
                    candidate
                );
            }
        }
    }
}
