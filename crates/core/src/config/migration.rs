use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::{DataClientSpec, DataSubscription, RunSpec, SpecHash};

/// Computes a stable digest for a domain spec without mutating the caller's value.
/// Client, instrument, subscription vectors, and strategy parameter object keys are
/// order-insensitive here and are sorted; repeated instrument/subscription values are collapsed.
/// Scalar fields remain significant. Opaque secret references are included as identifiers,
/// but never resolved or dereferenced.
pub fn canonical_spec_hash(spec: &RunSpec) -> SpecHash {
    let mut normalized = spec.clone();
    normalized.strategy_parameters = canonicalize_json_value(&normalized.strategy_parameters);
    normalized
        .data_clients
        .sort_by(|left, right| left.id.0.cmp(&right.id.0));
    for client in &mut normalized.data_clients {
        normalize_client(client);
    }
    let bytes = serde_json::to_vec(&normalized)
        .expect("RunSpec consists only of deterministic serializable domain values");
    let digest = Sha256::digest(bytes);
    let mut hash = [0_u8; 32];
    hash.copy_from_slice(&digest);
    SpecHash(hash)
}

pub(crate) fn canonicalize_json_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by_key(|(a, _)| *a);
            let mut sorted = Map::with_capacity(entries.len());
            for (k, v) in entries {
                sorted.insert(k.clone(), canonicalize_json_value(v));
            }
            Value::Object(sorted)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize_json_value).collect()),
        other => other.clone(),
    }
}

fn normalize_client(client: &mut DataClientSpec) {
    client
        .instruments
        .sort_by(|left, right| left.0.cmp(&right.0));
    client.instruments.dedup();
    client.subscriptions.sort_by_key(subscription_order);
    client.subscriptions.dedup();
    if let Some(ref mut discovery) = client.polymarket_discovery {
        discovery.event_slugs.sort();
        discovery.event_slugs.dedup();
        discovery.market_slugs.sort();
        discovery.market_slugs.dedup();
        discovery.series_ids.sort_unstable();
        discovery.series_ids.dedup();
        if let Some(ref mut updown) = discovery.updown {
            for asset in &mut updown.assets {
                *asset = asset.trim().to_ascii_lowercase();
            }
            updown.assets.sort();
            updown.assets.dedup();
        }
        if discovery.is_empty() {
            client.polymarket_discovery = None;
        }
    }
}

fn subscription_order(value: &DataSubscription) -> u8 {
    match value {
        DataSubscription::Quotes => 0,
        DataSubscription::Trades => 1,
        DataSubscription::BookDeltas => 2,
        DataSubscription::Bars(interval) => 3 + interval.sort_order(),
    }
}
