use sha2::{Digest, Sha256};

use crate::{DataClientSpec, DataSubscription, RunSpec, SpecHash};

/// Computes a stable digest for a domain spec without mutating the caller's value.
/// Client, instrument, and subscription vectors are order-insensitive here and are sorted;
/// repeated instrument/subscription values are collapsed. Scalar fields remain significant.
/// Opaque secret references are included as identifiers, but never resolved or dereferenced.
pub fn canonical_spec_hash(spec: &RunSpec) -> SpecHash {
    let mut normalized = spec.clone();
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

fn normalize_client(client: &mut DataClientSpec) {
    client
        .instruments
        .sort_by(|left, right| left.0.cmp(&right.0));
    client.instruments.dedup();
    client.subscriptions.sort_by_key(subscription_order);
    client.subscriptions.dedup();
}

fn subscription_order(value: &DataSubscription) -> u8 {
    match value {
        DataSubscription::Quotes => 0,
        DataSubscription::Trades => 1,
    }
}
