//! Validated client data and the exact arithmetic used to authorize a signed envelope.
use alloy::consensus::SignableTransaction;
use alloy::eips::eip2718::Encodable2718;
use alloy::{consensus, primitives};
use eyre::OptionExt;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intent {
    pub network: String,
    #[serde(deserialize_with = "address")]
    pub sender: primitives::Address,
    #[serde(deserialize_with = "address")]
    pub to: primitives::Address,
    #[serde(with = "wei")]
    pub value: primitives::U256,
    #[serde(deserialize_with = "calldata")]
    pub data: primitives::Bytes,
    #[serde(default, with = "optional_wei")]
    pub execution_fee_ceiling_wei: Option<primitives::U256>,
    pub send_deadline_ms: Option<i64>,
}
fn hex<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let s = <String as serde::Deserialize>::deserialize(d)?;
    if !s.starts_with("0x") || !s.len().is_multiple_of(2) {
        return Err(serde::de::Error::custom("expected 0x-prefixed whole bytes"));
    }
    Ok(s)
}
fn address<'de, D: serde::Deserializer<'de>>(d: D) -> Result<primitives::Address, D::Error> {
    hex(d)?.parse().map_err(serde::de::Error::custom)
}
fn calldata<'de, D: serde::Deserializer<'de>>(d: D) -> Result<primitives::Bytes, D::Error> {
    hex(d)?.parse().map_err(serde::de::Error::custom)
}

// Keep JSON numbers out of monetary inputs. Solvers frequently use JavaScript clients.
pub(crate) mod wei {
    use alloy::primitives;
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        d: D,
    ) -> Result<primitives::U256, D::Error> {
        let s = <String as serde::Deserialize>::deserialize(d)?;
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(serde::de::Error::custom(
                "expected unsigned decimal wei string",
            ));
        }
        primitives::U256::from_str_radix(&s, 10).map_err(serde::de::Error::custom)
    }
    pub fn serialize<S: serde::Serializer>(n: &primitives::U256, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&n.to_string())
    }
}
mod optional_wei {
    use alloy::primitives;
    #[derive(serde::Deserialize)]
    struct Amount(#[serde(with = "super::wei")] primitives::U256);
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        d: D,
    ) -> Result<Option<primitives::U256>, D::Error> {
        Ok(<Option<Amount> as serde::Deserialize>::deserialize(d)?.map(|v| v.0))
    }
    pub fn serialize<S: serde::Serializer>(
        v: &Option<primitives::U256>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        serde::Serialize::serialize(&v.map(|n| n.to_string()), s)
    }
}

pub struct Quote {
    pub gas: u64,
    pub fee: u128,
    pub tip: u128,
}
impl Quote {
    pub fn padded_gas(estimate: u64) -> u128 {
        (u128::from(estimate) * 6).div_ceil(5)
    }
    pub fn new(estimate: u64, base: u128, tip: u128) -> eyre::Result<Self> {
        let gas = u64::try_from(Self::padded_gas(estimate))?;
        let fee = base
            .checked_mul(2)
            .and_then(|b| b.checked_add(tip))
            .ok_or_eyre("fee quote overflow")?;
        eyre::ensure!(gas > 0, "invalid gas estimate");
        Ok(Self { gas, fee, tip })
    }
    pub fn execution(&self) -> primitives::U256 {
        primitives::U256::from(self.gas) * primitives::U256::from(self.fee)
    }
    pub fn sign(
        &self,
        intent: &Intent,
        lane: &crate::config::Lane,
        nonce: u64,
    ) -> eyre::Result<(Vec<u8>, primitives::B256)> {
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
        let sig = secp256k1::SECP256K1.sign_ecdsa_recoverable(message, &lane.signer);
        let signed = tx.into_signed(sig.into());
        Ok((signed.encoded_2718(), *signed.hash()))
    }
}

#[cfg(test)]
mod tests {
    use alloy::consensus::Transaction;
    use alloy::consensus::transaction::SignerRecoverable;

    fn body(value: serde_json::Value) -> serde_json::Value {
        let address = alloy::primitives::Address::ZERO;
        serde_json::json!({"network":"test","sender":address,"to":address,"value":value,"data":"0x"})
    }

    #[test]
    fn rejects_invalid_spend_inputs() {
        for value in [
            serde_json::json!(-1),
            serde_json::json!(0.5),
            serde_json::json!("-1"),
            serde_json::json!("0x10"),
            serde_json::json!("1".repeat(79)),
        ] {
            assert!(serde_json::from_value::<super::Intent>(body(value)).is_err());
        }
        for input in [
            serde_json::json!("0x1"),
            serde_json::json!([1, 2]),
            serde_json::json!("ff"),
        ] {
            let mut request = body(serde_json::json!("0"));
            request["data"] = input;
            assert!(serde_json::from_value::<super::Intent>(request).is_err());
        }
        assert!(super::Quote::new(u64::MAX, 0, 0).is_err());
        assert!(super::Quote::new(1, u128::MAX, 1).is_err());
    }

    #[test]
    fn signed_intent_binds_the_configured_chain_and_sender() -> eyre::Result<()> {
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
        let quote = super::Quote::new(21_000, 5, 2)?;
        assert_eq!(lanes.profiles().len(), 2);
        for (lane, chain) in lanes.profiles().iter().zip([31337, 31338]) {
            let intent: super::Intent = serde_json::from_value(json!({
                "network":chain.to_string(), "sender":sender, "to":primitives::Address::ZERO,
                "value":"17", "data":"0xabcd"
            }))?;
            let (bytes, hash) = quote.sign(&intent, lane, 7)?;
            let tx = crate::rpc::signed_envelope(&bytes)?;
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
            assert_eq!(quote.sign(&intent, lane, 7)?, (bytes, hash));
        }
        Ok(())
    }

    proptest::proptest! {
        #![proptest_config(proptest::test_runner::Config { rng_seed: proptest::test_runner::RngSeed::Fixed(24301), ..Default::default() })]
        #[test]
        fn decimal_wei_canonicalizes(bytes: [u8;32]) {
            let value=alloy::primitives::U256::from_be_bytes(bytes);
            let input=body(serde_json::json!(format!("00{value}")));
            let parsed:super::Intent=serde_json::from_value(input)?;
            proptest::prop_assert_eq!(parsed.value,value);
            proptest::prop_assert_eq!(&serde_json::to_value(parsed)?["value"],&serde_json::json!(value.to_string()));
        }
        #[test]
        fn quote_rounds_up(gas in 1..u64::MAX/2, base in 0..u128::MAX/4, tip in 0..u128::MAX/4){
            let quote=super::Quote::new(gas,base,tip).expect("bounded inputs fit the quote");
            let padded=u128::from(quote.gas)*5;
            proptest::prop_assert!((u128::from(gas)*6..u128::from(gas)*6+5).contains(&padded));
            proptest::prop_assert_eq!(quote.fee-base-tip,base);
        }
    }
}
