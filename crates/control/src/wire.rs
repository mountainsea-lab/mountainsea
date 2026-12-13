//! Versioned wire contracts. These types intentionally do not reuse local TOML DTOs.
//! Convert between these DTOs and domain `RunSpec` through explicit, validated mappings.
use mountainsea_core::{SpecHash, TradingProfile};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Public submission payload. It accepts identifiers/references only, never secret values or URLs.
pub struct ApiSubmitRunRequestV1 {
    pub api_schema_version: u32,
    pub idempotency_key: String,
    pub requested_run: ApiRunInputV1,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Run fields accepted by API v1 before authorization and domain validation.
pub struct ApiRunInputV1 {
    pub run_id: String,
    pub trading_profile: TradingProfile,
    pub strategy: ApiStrategyRefV1,
    pub data_clients: Vec<ApiDataClientInputV1>,
    pub execution: ApiPaperExecutionInputV1,
    pub risk_profile: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiStrategyRefV1 {
    pub key: String,
    pub version: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiDataClientInputV1 {
    pub client_id: String,
    pub venue: String,
    pub product: String,
    pub instruments: Vec<String>,
    pub subscriptions: Vec<String>,
    pub credential_reference_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiPaperExecutionInputV1 {
    pub client_id: String,
    pub mode: String,
    pub venue: String,
    pub product: String,
    pub account_binding_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Control-to-worker envelope. Generation fences stale commands; hash binds the command to a spec.
pub struct WorkerCommandEnvelopeV1 {
    pub protocol_version: u32,
    pub command_id: String,
    pub idempotency_key: String,
    pub run_id: String,
    pub generation: u64,
    pub expires_at_unix_ms: u64,
    pub spec_hash: SpecHash,
    pub command: WorkerCommandV1,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
/// Commands available in protocol v1. Live execution is intentionally not an executable variant.
pub enum WorkerCommandV1 {
    StartPaperRun {
        run_spec: WorkerRunSpecV1,
        authorization_refs: Vec<String>,
    },
    StopRun {
        stop_policy: WorkerStopPolicyV1,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Minimal worker-owned run payload. Authorization references are resolved through worker ports;
/// credentials and Nautilus config are not part of this wire representation.
pub struct WorkerRunSpecV1 {
    pub spec_schema_version: u32,
    pub trading_profile: TradingProfile,
    pub strategy: ApiStrategyRefV1,
    pub data_clients: Vec<ApiDataClientInputV1>,
    pub execution: ApiPaperExecutionInputV1,
    pub risk_profile: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerStopPolicyV1 {
    Graceful,
    Immediate,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn api_schema_cannot_represent_secret_material_or_arbitrary_endpoint() {
        let json = r#"{"api_schema_version":1,"idempotency_key":"i1","requested_run":{"run_id":"r1","trading_profile":"paper","strategy":{"key":"s","version":"1"},"data_clients":[],"execution":{"client_id":"e","mode":"sandbox","venue":"binance","product":"usd_m","account_binding_id":"acct"},"risk_profile":"r"}}"#;
        let mut value: serde_json::Value = serde_json::from_str(json).unwrap();
        value["requested_run"]["provider_uri"] = "https://example".into();
        assert!(serde_json::from_value::<ApiSubmitRunRequestV1>(value).is_err());
    }

    #[test]
    fn worker_command_wire_has_fencing_and_never_serializes_credentials() {
        let envelope = WorkerCommandEnvelopeV1 {
            protocol_version: 1,
            command_id: "c1".into(),
            idempotency_key: "i1".into(),
            run_id: "r1".into(),
            generation: 7,
            expires_at_unix_ms: 42,
            spec_hash: SpecHash([9; 32]),
            command: WorkerCommandV1::StartPaperRun {
                run_spec: WorkerRunSpecV1 {
                    spec_schema_version: 1,
                    trading_profile: TradingProfile::Paper,
                    strategy: ApiStrategyRefV1 {
                        key: "s".into(),
                        version: "1".into(),
                    },
                    data_clients: vec![],
                    execution: ApiPaperExecutionInputV1 {
                        client_id: "e".into(),
                        mode: "sandbox".into(),
                        venue: "binance".into(),
                        product: "usd_m".into(),
                        account_binding_id: "acct".into(),
                    },
                    risk_profile: "r".into(),
                },
                authorization_refs: vec!["auth-ref-1".into()],
            },
        };
        let json = serde_json::to_string(&envelope).unwrap();
        assert!(json.contains("generation"));
        assert!(json.contains("spec_hash"));
        assert!(json.contains("auth-ref-1"));
        for forbidden in [
            "api_key",
            "secret_bytes",
            "provider_uri",
            "credential_value",
        ] {
            assert!(!json.contains(forbidden));
        }
    }
}
