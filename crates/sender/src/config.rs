//! Bind each network and dedicated account to operator-supplied configuration.
use alloy::primitives;
use eyre::{OptionExt, WrapErr};
use std::collections;

mod startup;
pub use startup::{RestoredLane, RestoredLanes, Running};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    name: String,
    chain_id: u64,
    rpc_env: String,
    finality: Finality,
    retry_heads: u64,
    #[serde(default = "default_transaction_gas_limit")]
    transaction_gas_limit: u64,
    #[serde(default = "default_window")]
    send_window_ms: u32,
    #[serde(default = "default_calls")]
    max_broadcast_calls: i32,
    #[serde(default, with = "crate::model::wei")]
    surcharge_estimate_wei: primitives::U256,
    senders: Vec<Account>,
}
fn default_window() -> u32 {
    90_000
}
fn default_transaction_gas_limit() -> u64 {
    1 << 24
}
fn default_calls() -> i32 {
    4
}
#[derive(serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum Finality {
    FinalizedHead,
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Account {
    address: primitives::Address,
    key_env: String,
    #[serde(default = "default_max_outstanding_requests")]
    max_outstanding_requests: u32,
    #[serde(with = "crate::model::wei")]
    fee_ceiling_wei: primitives::U256,
}
fn default_max_outstanding_requests() -> u32 {
    131_072
}

/// Runtime capabilities for one chain/account pair. The signer and RPC URL stay private.
///
/// ```compile_fail,E0308
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// fn extract_key(profile: &config::Lane) -> &secp256k1::SecretKey {
///     &profile.signer
/// }
/// # fn main() {}
/// ```
pub(crate) struct Lane {
    pub(crate) name: String,
    pub(crate) chain: u64,
    pub(crate) address: primitives::Address,
    pub(crate) signer: crate::store::signing::Signer,
    pub(crate) rpc: crate::rpc::Client,
    pub(crate) ceiling: primitives::U256,
    pub(crate) surcharge: primitives::U256,
    pub(crate) retry_heads: u64,
    pub(crate) transaction_gas_limit: u64,
    pub(crate) send_window_ms: u32,
    pub(crate) max_broadcast_calls: i32,
    pub(crate) max_outstanding_requests: u32,
}

/// Validated profiles awaiting reconciliation with a specific sender database.
///
/// ```compile_fail,E0599
/// use transaction_sender::config;
/// fn skip_restore(configured: config::ConfiguredLanes) {
///     configured.start();
/// }
/// ```
pub struct ConfiguredLanes(Vec<Lane>);

impl ConfiguredLanes {
    /// Inspect the validated identities before restoring the complete set.
    pub(crate) fn profiles(&self) -> &[Lane] {
        &self.0
    }
}

/// Parse profiles and resolve only the environment entries they name.
///
/// # Errors
/// Returns an error for invalid profiles, missing values or mismatched signer addresses.
pub fn lanes(
    profiles: &str,
    env: impl Fn(&str) -> Option<String>,
) -> eyre::Result<ConfiguredLanes> {
    let profiles: Vec<Profile> =
        serde_json::from_str(profiles).wrap_err("invalid network profiles")?;
    eyre::ensure!(!profiles.is_empty(), "configure a network");
    let mut chains = collections::HashSet::new();
    let mut names = collections::HashSet::new();
    let mut lanes = Vec::new();
    for p in profiles {
        let Finality::FinalizedHead = p.finality;
        eyre::ensure!(
            !p.name.is_empty() && chains.insert(p.chain_id) && names.insert(p.name.clone()),
            "network names and chain IDs must be unique"
        );
        eyre::ensure!(
            p.retry_heads > 0
                && p.transaction_gas_limit > 0
                && p.max_broadcast_calls > 0
                && p.send_window_ms > 0
                && !p.senders.is_empty(),
            "configure positive retry limits and senders"
        );
        let url = env(&p.rpc_env).ok_or_eyre("missing network RPC setting")?;
        let rpc = crate::rpc::Client::new(&url)?;
        let extra = p.surcharge_estimate_wei.div_ceil(primitives::U256::from(4));
        let surcharge = p
            .surcharge_estimate_wei
            .checked_add(extra)
            .ok_or_eyre("surcharge overflow")?;
        let mut addresses = collections::HashSet::new();
        for a in p.senders {
            eyre::ensure!(
                a.max_outstanding_requests > 0,
                "max_outstanding_requests must be positive"
            );
            let key = env(&a.key_env).ok_or_eyre("missing signer setting")?;
            let signer: secp256k1::SecretKey = key
                .strip_prefix("0x")
                .unwrap_or(&key)
                .parse()
                .map_err(|_| eyre::eyre!("invalid signing key"))?;
            eyre::ensure!(
                primitives::Address::from_secp256k1_secret_key(&signer) == a.address
                    && addresses.insert(a.address),
                "invalid or duplicate sender binding"
            );
            lanes.push(Lane {
                name: p.name.clone(),
                chain: p.chain_id,
                address: a.address,
                signer: signer.into(),
                rpc: rpc.clone(),
                ceiling: a.fee_ceiling_wei,
                surcharge,
                retry_heads: p.retry_heads,
                transaction_gas_limit: p.transaction_gas_limit,
                send_window_ms: p.send_window_ms,
                max_broadcast_calls: p.max_broadcast_calls,
                max_outstanding_requests: a.max_outstanding_requests,
            });
        }
    }
    Ok(ConfiguredLanes(lanes))
}
