//! Validated client data and the exact arithmetic used to authorize a signed envelope.
use alloy::primitives;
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

/// A u64 gas limit times a u128 price fits in U256 without rounding.
pub(crate) fn execution_fee(gas: u64, price_wei: u128) -> primitives::U256 {
    primitives::U256::from(gas) * primitives::U256::from(price_wei)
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
        execution_fee(self.gas, self.fee)
    }
}

/// Guard the wire format and integer arithmetic used to authorize native spending.
#[cfg(test)]
mod tests {
    /// Keep every other request field valid so each malformed input fails for the intended reason.
    fn body(value: serde_json::Value) -> serde_json::Value {
        let address = alloy::primitives::Address::ZERO;
        serde_json::json!({"network":"test","sender":address,"to":address,"value":value,"data":"0x"})
    }

    /// Reject ambiguous amounts, malformed calldata and quotes that would overflow.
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

    proptest::proptest! {
        #![proptest_config(proptest::test_runner::Config { rng_seed: proptest::test_runner::RngSeed::Fixed(24301), ..Default::default() })]
        /// Preserve all 256 bits and normalize leading zeros for idempotent request comparison.
        #[test]
        fn decimal_wei_canonicalizes(bytes: [u8;32]) {
            let value=alloy::primitives::U256::from_be_bytes(bytes);
            let input=body(serde_json::json!(format!("00{value}")));
            let parsed:super::Intent=serde_json::from_value(input)?;
            proptest::prop_assert_eq!(parsed.value,value);
            proptest::prop_assert_eq!(&serde_json::to_value(parsed)?["value"],&serde_json::json!(value.to_string()));
        }
        /// Pad gas by exactly 20% rounded up and include the tip once in the fee cap.
        #[test]
        fn quote_rounds_up(gas in 1..u64::MAX/2, base in 0..u128::MAX/4, tip in 0..u128::MAX/4){
            let quote=super::Quote::new(gas,base,tip).expect("bounded inputs fit the quote");
            let padded=u128::from(quote.gas)*5;
            proptest::prop_assert!((u128::from(gas)*6..u128::from(gas)*6+5).contains(&padded));
            proptest::prop_assert_eq!(quote.fee-base-tip,base);
        }
    }
}
