//! Keep the key and the signing primitive inside the preflight and reservation boundary.
use crate::{config, model, rpc, worker};
use alloy::consensus::SignableTransaction;
use alloy::eips::eip2718::Encodable2718;
use alloy::{consensus, primitives};
use eyre::OptionExt;
use serde::Deserialize;
use sqlx::Row;

/// The configured key has no public extraction or arbitrary signing operation.
///
/// ```compile_fail,E0624
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// fn skip_reservation(quote: model::Quote, intent: &model::Intent, lane: &config::Lane) {
///     quote.sign(intent, lane, 0);
/// }
/// # fn main() {}
/// ```
pub(crate) struct Signer(secp256k1::SecretKey);

impl From<secp256k1::SecretKey> for Signer {
    fn from(key: secp256k1::SecretKey) -> Self {
        Self(key)
    }
}

/// A stored request on a reconciled lane, before the node has estimated its gas.
///
/// Only a successful preflight can expose the commit operation.
///
/// ```compile_fail,E0599
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// async fn skip_preflight(request: store::signing::AcceptedIntent<'_>) {
///     request.commit().await;
/// }
/// # fn main() {}
/// ```
pub(crate) struct AcceptedIntent<'pass> {
    pass: &'pass worker::SendPass<'pass>,
    id: uuid::Uuid,
    // Reserializing the parsed intent could add null fields to an older request.
    body: serde_json::Value,
    intent: model::Intent,
}

/// The quote travels with the exact request and pass used to obtain it.
///
/// A caller must handle each declined step before sending the committed envelope.
///
/// ```no_run
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// async fn advance(request: store::signing::AcceptedIntent<'_>) -> eyre::Result<()> {
///     if let Some(ready) = request.preflight().await?
///         && let Some(attempt) = ready.commit().await?
///         && let Some(permit) = attempt.claim().await?
///     {
///         permit.send().await?;
///     }
///     Ok(())
/// }
/// # fn main() {}
/// ```
///
/// Committing consumes the preflight result so a second reservation needs a fresh check.
///
/// ```compile_fail,E0382
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// async fn duplicate(request: store::signing::PreflightedIntent<'_>) -> eyre::Result<()> {
///     request.commit().await?;
///     request.commit().await?;
///     Ok(())
/// }
/// # fn main() {}
/// ```
///
/// A caller cannot pair an arbitrary quote with an accepted request.
///
/// ```compile_fail,E0451
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// fn invent_quote(accepted: store::signing::AcceptedIntent<'_>, quote: model::Quote) {
///     let _forged = store::signing::PreflightedIntent { accepted, quote };
/// }
/// # fn main() {}
/// ```
pub(crate) struct PreflightedIntent<'pass> {
    accepted: AcceptedIntent<'pass>,
    quote: model::Quote,
}

impl<'pass> AcceptedIntent<'pass> {
    /// Validate the stored tag and signer binding before admitting this row to preflight.
    pub(crate) fn from_row(
        pass: &'pass worker::SendPass<'pass>,
        row: &sqlx::postgres::PgRow,
    ) -> eyre::Result<Self> {
        eyre::ensure!(
            row.try_get::<&str, _>("stage")? == "accepted",
            "expected an accepted intent"
        );
        let body: serde_json::Value = row.try_get("body")?;
        let intent = model::Intent::deserialize(&body)?;
        eyre::ensure!(
            intent.sender == pass.restored().config().address,
            "stored sender mismatch"
        );
        Ok(Self {
            pass,
            id: row.try_get("id")?,
            body,
            intent,
        })
    }

    /// Check the gas limit and bind the fee quote before taking the allocation lock.
    pub(crate) async fn preflight(self) -> eyre::Result<Option<PreflightedIntent<'pass>>> {
        let rpc = &self.pass.restored().config().rpc;
        let gas = match rpc.estimate_gas(&self.intent).await {
            Ok(gas) => gas,
            Err(rpc::Error::Refused(3)) => {
                self.refuse("preflight_revert").await?;
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        if model::Quote::padded_gas(gas) > u128::from(self.pass.gas_limit()) {
            self.refuse("gas_limit_exceeded").await?;
            return Ok(None);
        }
        let quote = model::Quote::new(gas, self.pass.base_fee(), rpc.priority_fee().await?)?;
        Ok(Some(PreflightedIntent {
            accepted: self,
            quote,
        }))
    }

    /// Leave late estimates to the expiry sweep, even if it has not run since the cutoff.
    async fn refuse(self, reason: &str) -> eyre::Result<()> {
        let (pool, lane) = self.pass.restored().parts();
        sqlx::query(
            "UPDATE intents SET stage='refused', reason=$2, revision=revision+1
             WHERE id=$1 AND stage='accepted' AND chain=$3 AND sender=$4 AND body=$5
             AND cutoff_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint",
        )
        .bind(self.id)
        .bind(reason)
        .bind(lane.chain.to_string())
        .bind(lane.address.to_string())
        .bind(self.body)
        .execute(pool)
        .await?;
        Ok(())
    }
}

impl<'pass> PreflightedIntent<'pass> {
    /// Take the lane lock before the request lock. Check the original body again after RPC.
    /// Only a committed signature can be used to claim a dispatch.
    pub(crate) async fn commit(self) -> eyre::Result<Option<super::CommittedAttempt<'pass>>> {
        let Self {
            accepted:
                AcceptedIntent {
                    pass,
                    id,
                    body,
                    intent,
                },
            quote,
        } = self;
        let (pool, l) = pass.restored().parts();
        let f = pass.funds();
        let mut tx = pool.begin().await?;
        let lane = super::lock_lane(&mut tx, l).await?;
        if lane.try_get::<bool, _>("frozen")?
            || lane
                .try_get::<Option<serde_json::Value>, _>("checkpoint")?
                .as_ref()
                != Some(&f.checkpoint)
        {
            return Ok(None);
        }
        let row = sqlx::query(
            "SELECT fee_ceiling FROM intents
             WHERE id=$1 AND chain=$2 AND sender=$3 AND stage='accepted' AND body=$4
             AND cutoff_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint FOR UPDATE",
        )
        .bind(id)
        .bind(l.chain.to_string())
        .bind(l.address.to_string())
        .bind(body)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else { return Ok(None) };
        let ceiling = row
            .try_get::<String, _>("fee_ceiling")?
            .parse::<primitives::U256>()?
            .min(l.ceiling);
        let execution_fee = quote.execution();
        let hold = intent
            .value
            .checked_add(execution_fee)
            .and_then(|n| n.checked_add(l.surcharge));
        if execution_fee > ceiling || hold.is_none() {
            sqlx::query("UPDATE intents SET stage='refused',reason='fee_or_amount_exceeds_authorization', revision=revision+1 WHERE id=$1")
            .bind(id).execute(&mut *tx).await?;
            tx.commit().await?;
            return Ok(None);
        }
        let hold = hold.ok_or_eyre("checked hold unavailable")?;
        let row=sqlx::query("WITH open_slots AS (
        SELECT nonce,calls,native_hold FROM intents WHERE chain=$1 AND sender=$2 AND owned AND nonce >= $3::text::numeric
    ), holds AS (
        SELECT * FROM open_slots UNION ALL
        SELECT nonce,calls,native_hold FROM intents WHERE chain=$1 AND sender=$2 AND owned AND stage<>'final' AND nonce < $3::text::numeric
    )
        SELECT coalesce(sum(native_hold),0)::text AS spent,
        (min(nonce) FILTER (WHERE calls=0))::text AS first_unsent,
        coalesce((SELECT min(candidate)::text FROM
            (SELECT $3::text::numeric AS candidate UNION ALL SELECT nonce+1 FROM open_slots) candidates
            WHERE NOT EXISTS (SELECT FROM open_slots i WHERE i.nonce=candidate)), $3) AS next
        FROM holds")
        .bind(l.chain.to_string()).bind(l.address.to_string()).bind(f.finalized_nonce.to_string()).fetch_one(&mut *tx).await?;
        let used = row
            .try_get::<String, _>("spent")?
            .parse::<primitives::U256>()?;
        if !f.surcharges_covered
            || f.balance
                .checked_sub(used)
                .is_none_or(|available| available < hold)
        {
            sqlx::query("UPDATE intents SET reason='waiting_for_native_funds', revision=revision+1 WHERE id=$1 AND reason IS DISTINCT FROM 'waiting_for_native_funds'")
            .bind(id).execute(&mut *tx).await?;
            tx.commit().await?;
            return Ok(None);
        }
        let nonce = row.try_get::<String, _>("next")?.parse::<u64>()?;
        // Both allocation and dispatch take this lane lock. Only a committed claim makes a
        // lower reservation irrevocable. A free slot below an older reservation can still be filled.
        let first_unsent = row
            .try_get::<Option<String>, _>("first_unsent")?
            .map(|n| n.parse::<u64>())
            .transpose()?;
        if first_unsent.is_some_and(|lower| lower < nonce) {
            return Ok(None);
        }
        eyre::ensure!(nonce < u64::MAX, "nonce space exhausted");
        let (bytes, hash) = quote.sign(&intent, l, nonce);
        sqlx::query("UPDATE intents SET stage='signed',reason=NULL,owned=true,nonce=$2::text::numeric,native_hold=$3::text::numeric,
        signed_bytes=$4,hash=$5,execution_fee=$6::text::numeric,revision=revision+1 WHERE id=$1")
        .bind(id).bind(nonce.to_string()).bind(hold.to_string()).bind(bytes).bind(hash.to_string()).bind(execution_fee.to_string()).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Some(super::CommittedAttempt { id, hash, pass }))
    }
}

impl model::Quote {
    /// Sign only after the locked authorization, funding and nonce checks have passed.
    fn sign(
        &self,
        intent: &model::Intent,
        lane: &config::Lane,
        nonce: u64,
    ) -> (Vec<u8>, primitives::B256) {
        let tx = consensus::TxEip1559 {
            chain_id: lane.chain,
            nonce,
            gas_limit: self.gas,
            max_fee_per_gas: self.fee,
            max_priority_fee_per_gas: self.tip,
            to: intent.to.into(),
            value: intent.value,
            input: intent.data.clone(),
            access_list: Default::default(),
        };
        let message = secp256k1::Message::from_digest(tx.signature_hash().0);
        let sig = secp256k1::SECP256K1.sign_ecdsa_recoverable(message, &lane.signer.0);
        let signed = tx.into_signed(sig.into());
        (signed.encoded_2718(), *signed.hash())
    }
}

/// Verify signed envelopes independently of an RPC provider.
#[cfg(test)]
mod tests {
    use alloy::consensus::Transaction;
    use alloy::consensus::transaction::SignerRecoverable;

    /// Reusing a fixture key across networks must still produce a chain-specific signature.
    #[test]
    fn signed_intent_binds_the_configured_chain_and_sender() -> eyre::Result<()> {
        use crate::store::attempt;
        use alloy::primitives;
        use serde_json::json;

        let key = format!("{:064x}", 1);
        let sender = primitives::Address::from_secp256k1_secret_key(&key.parse()?);
        let profiles = [31337_u64, 31338].map(|chain| {
            json!({
                "name":chain.to_string(), "chain_id":chain, "rpc_env":"RPC",
                "finality":"finalized_head", "retry_heads":2,
                "senders":[{"address":sender, "key_env":"KEY", "fee_ceiling_wei":"1000000"}]
            })
        });
        let lanes = crate::config::lanes(&serde_json::to_string(&profiles)?, |name| match name {
            "KEY" => Some(key.clone()),
            "RPC" => Some("http://127.0.0.1:1".into()),
            _ => None,
        })?;
        let quote = crate::model::Quote::new(21_000, 5, 2)?;
        assert_eq!(lanes.profiles().len(), 2);
        for (lane, chain) in lanes.profiles().iter().zip([31337, 31338]) {
            let mut intent: crate::model::Intent = serde_json::from_value(json!({
                "network":chain.to_string(), "sender":sender, "to":primitives::Address::ZERO,
                "value":"17", "data":"0xabcd"
            }))?;
            let (bytes, hash) = quote.sign(&intent, lane, 7);
            let tx = attempt::decode(&bytes, &intent, chain, 7, hash)?;
            assert_eq!(tx.chain_id(), Some(chain));
            assert_eq!(tx.recover_signer()?, sender);
            assert_eq!(tx.tx_hash(), &hash);
            assert_eq!(tx.nonce(), 7);
            assert_eq!(tx.to(), Some(intent.to));
            assert_eq!(tx.value(), primitives::U256::from(17));
            assert_eq!(tx.input().as_ref(), &[0xab, 0xcd]);
            assert_eq!(tx.gas_limit(), 25_200);
            assert_eq!(tx.max_fee_per_gas(), 12);
            assert_eq!(tx.max_priority_fee_per_gas(), Some(2));
            assert!(attempt::decode(&bytes, &intent, 1, 7, hash).is_err());
            assert!(attempt::decode(&bytes, &intent, chain, 8, hash).is_err());
            assert!(attempt::decode(&bytes, &intent, chain, 7, primitives::B256::ZERO).is_err());
            let (repeated_bytes, repeated_hash) = quote.sign(&intent, lane, 7);
            assert_eq!(repeated_bytes, bytes);
            assert_eq!(repeated_hash, hash);
            intent.sender = primitives::Address::ZERO;
            assert!(attempt::decode(&bytes, &intent, chain, 7, hash).is_err());
        }
        Ok(())
    }
}
