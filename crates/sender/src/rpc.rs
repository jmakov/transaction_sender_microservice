//! A bounded JSON-RPC transport. Each permit corresponds to one raw send HTTP call.
use alloy::consensus::Transaction;
use alloy::eips::eip2718::Decodable2718;
use alloy::{consensus, primitives};
use eyre::OptionExt;
use serde_json::json;
use std::{collections, sync, time};

/// Hash at each height between a send pass's verified finalized and latest heads.
pub(crate) type SendPath = collections::BTreeMap<u64, primitives::B256>;

/// The caller checks the ancestor's contents against the independently reported finalized block.
pub(crate) struct BranchProof {
    chain: u64,
    latest: Block,
    pub ancestor: Block,
    pub path: SendPath,
}

/// Internal callers use specific reads. Only a committed claim authorizes a raw send.
///
/// ```no_run
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// async fn dispatch(permit: store::DispatchPermit<'_>) -> eyre::Result<()> {
///     permit.send().await
/// }
/// # fn main() {}
/// ```
///
/// A generic method call would let a read client send unclaimed bytes.
///
/// ```compile_fail,E0599
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// async fn bypass(client: &rpc::Client) -> Result<String, rpc::Error> {
///     client.call("eth_sendRawTransaction", serde_json::json!(["0x"])).await
/// }
/// # fn main() {}
/// ```
///
/// A second generic request entry point would create the same bypass.
///
/// ```compile_fail,E0599
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// async fn untyped(client: &rpc::Client) {
///     client.request("eth_sendRawTransaction", serde_json::json!(["0x"])).await;
/// }
/// # fn main() {}
/// ```
#[derive(Clone)]
pub(crate) struct Client {
    http: reqwest::Client,
    url: reqwest::Url,
    send_branch: sync::Arc<sync::Mutex<Option<sync::Arc<BranchProof>>>>,
}
#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("dispatch permit expired before broadcast")]
    DispatchExpired,
    #[error("RPC unavailable")]
    Unavailable,
    #[error("invalid RPC response")]
    InvalidResponse,
    #[error("RPC refused request with code {0}")]
    Refused(i64),
}

/// Only an unambiguous reply to our request can supply evidence or a rejection code.
fn response_result(mut data: serde_json::Value) -> Result<serde_json::Value, Error> {
    if data["id"] != 1 || data["jsonrpc"] != "2.0" {
        return Err(Error::InvalidResponse);
    }
    match (data.get("result"), data.get("error")) {
        (Some(_), None) => Ok(data["result"].take()),
        (None, Some(error)) if error["message"].is_string() => Err(Error::Refused(
            error["code"].as_i64().ok_or(Error::InvalidResponse)?,
        )),
        _ => Err(Error::InvalidResponse),
    }
}

// Method selection and serialization share one exhaustive match. A broadcast can
// only be represented by its durable claim, including the original RPC endpoint.
enum Request<'a> {
    ChainId(&'a Client),
    EstimateGas(&'a Client, &'a crate::model::Intent),
    PriorityFee(&'a Client),
    Balance(&'a Client, primitives::Address, &'a Block),
    Receipt(&'a Client, primitives::B256),
    Latest(&'a Client),
    Finalized(&'a Client),
    Parent(&'a Client, primitives::B256),
    PinnedNonce(&'a Client, primitives::Address, &'a Block),
    PendingNonce(&'a Client, primitives::Address),
    Broadcast(crate::store::DispatchPermit<'a>),
}

impl Request<'_> {
    async fn decode<T: serde::de::DeserializeOwned>(self) -> Result<T, Error> {
        serde_json::from_value(self.execute().await?).map_err(|_| Error::InvalidResponse)
    }

    async fn execute(self) -> Result<serde_json::Value, Error> {
        let (client, method, params) = match self {
            Self::ChainId(client) => (client, "eth_chainId", json!([])),
            Self::EstimateGas(client, intent) => (
                client,
                "eth_estimateGas",
                json!([{"from":intent.sender,"to":intent.to,"value":intent.value,"data":intent.data}]),
            ),
            Self::PriorityFee(client) => (client, "eth_maxPriorityFeePerGas", json!([])),
            Self::Balance(client, address, block) => {
                (client, "eth_getBalance", json!([address, block.at()]))
            }
            Self::Receipt(client, hash) => (client, "eth_getTransactionReceipt", json!([hash])),
            Self::Latest(client) => (client, "eth_getBlockByNumber", json!(["latest", false])),
            Self::Finalized(client) => {
                (client, "eth_getBlockByNumber", json!(["finalized", false]))
            }
            Self::Parent(client, hash) => (client, "eth_getBlockByHash", json!([hash, false])),
            Self::PinnedNonce(client, address, block) => (
                client,
                "eth_getTransactionCount",
                json!([address, block.at()]),
            ),
            Self::PendingNonce(client, address) => (
                client,
                "eth_getTransactionCount",
                json!([address, "pending"]),
            ),
            Self::Broadcast(permit) => {
                let (client, bytes) = permit.into_request().ok_or(Error::DispatchExpired)?;
                (client, "eth_sendRawTransaction", json!([bytes]))
            }
        };
        let mut res = client
            .http
            .post(client.url.clone())
            .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
            .send()
            .await
            .map_err(|_| Error::Unavailable)?;
        if !res.status().is_success() {
            return Err(Error::Unavailable);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = res.chunk().await.map_err(|_| Error::Unavailable)? {
            if bytes.len().saturating_add(chunk.len()) > 16 * 1024 * 1024 {
                return Err(Error::InvalidResponse);
            }
            bytes.extend_from_slice(&chunk);
        }
        response_result(serde_json::from_slice(&bytes).map_err(|_| Error::InvalidResponse)?)
    }
}

impl Client {
    pub fn new(url: &str) -> eyre::Result<Self> {
        let url = reqwest::Url::parse(url).map_err(|_| eyre::eyre!("invalid RPC URL"))?;
        eyre::ensure!(
            matches!(url.scheme(), "http" | "https"),
            "expected HTTP RPC"
        );
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(time::Duration::from_secs(5))
            .build()?;
        Ok(Self {
            http,
            url,
            send_branch: Default::default(),
        })
    }

    /// Estimate this intent's gas without broadcasting a signed envelope.
    pub async fn estimate_gas(&self, intent: &crate::model::Intent) -> Result<u64, Error> {
        Ok(Request::EstimateGas(self, intent)
            .decode::<primitives::U64>()
            .await?
            .to())
    }

    /// Read the node's suggested priority fee in wei per gas.
    pub async fn priority_fee(&self) -> Result<u128, Error> {
        Ok(Request::PriorityFee(self)
            .decode::<primitives::U128>()
            .await?
            .to())
    }

    /// Pin the balance to the same block as the account nonce.
    pub async fn balance(
        &self,
        address: primitives::Address,
        block: &Block,
    ) -> eyre::Result<primitives::U256> {
        Ok(Request::Balance(self, address, block).decode().await?)
    }

    /// Keep a non-null receipt intact until its contents can be validated or disputed.
    pub async fn receipt(
        &self,
        hash: primitives::B256,
    ) -> Result<Option<serde_json::Value>, Error> {
        let value = Request::Receipt(self, hash).execute().await?;
        Ok((!value.is_null()).then_some(value))
    }

    pub async fn chain(&self) -> eyre::Result<u64> {
        Ok(Request::ChainId(self)
            .decode::<primitives::U64>()
            .await?
            .to())
    }

    pub async fn latest(&self) -> eyre::Result<Block> {
        Request::Latest(self)
            .decode::<Option<Block>>()
            .await?
            .ok_or_eyre("block unavailable")
    }

    pub async fn finalized(&self) -> eyre::Result<Block> {
        Request::Finalized(self)
            .decode::<Option<Block>>()
            .await?
            .ok_or_eyre("block unavailable")
    }

    /// A pending nonce cannot stand in for the account state at a particular block.
    ///
    /// ```compile_fail,E0308
    /// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
    /// async fn unpinned(client: &rpc::Client, sender: alloy::primitives::Address) {
    ///     client.pinned_nonce(sender, serde_json::json!("pending")).await;
    /// }
    /// # fn main() {}
    /// ```
    pub async fn pinned_nonce(
        &self,
        address: primitives::Address,
        block: &Block,
    ) -> eyre::Result<u64> {
        Ok(Request::PinnedNonce(self, address, block)
            .decode::<primitives::U64>()
            .await?
            .to())
    }

    pub async fn pending_nonce(&self, address: primitives::Address) -> eyre::Result<u64> {
        Ok(Request::PendingNonce(self, address)
            .decode::<primitives::U64>()
            .await?
            .to())
    }

    /// Reuse the witness from the latest branch, including its original transaction order.
    pub async fn send_path(
        &self,
        chain: u64,
        latest: &Block,
        finalized: &Block,
    ) -> eyre::Result<Option<sync::Arc<BranchProof>>> {
        let anchor = (finalized.height(), finalized.hash);
        if let Some(proof) = self.send_branch.lock().expect("proof cache lock").as_ref()
            && proof.chain == chain
            && proof.latest == *latest
            && (proof.ancestor.height(), proof.ancestor.hash) == anchor
        {
            return Ok(Some(proof.clone()));
        }
        let mut path = SendPath::new();
        let mut block = latest.clone();
        while block.height() > finalized.height() {
            path.insert(block.height(), block.hash);
            block = self.parent(block.parent_hash, block.height()).await?;
        }
        if (block.height(), block.hash) != anchor {
            return Ok(None);
        }
        path.insert(block.height(), block.hash);
        let proof = sync::Arc::new(BranchProof {
            chain,
            latest: latest.clone(),
            ancestor: block,
            path,
        });
        *self.send_branch.lock().expect("proof cache lock") = Some(proof.clone());
        Ok(Some(proof))
    }

    /// Walk actual parent links to the requested height. A shorter head proves nothing.
    pub async fn ancestor(&self, mut head: Block, number: u64) -> eyre::Result<Option<Block>> {
        if head.height() < number {
            return Ok(None);
        }
        while head.height() > number {
            head = self.parent(head.parent_hash, head.height()).await?;
        }
        Ok(Some(head))
    }

    /// Walk one pinned branch once. Keep only requested heights, including verified
    /// descendants above an unavailable parent. The caller discards the map after this pass.
    pub async fn fill_ancestors(
        &self,
        mut head: Block,
        blocks: &mut collections::BTreeMap<u64, Option<Block>>,
    ) -> eyre::Result<()> {
        let Some(&lowest) = blocks.keys().next() else {
            return Ok(());
        };
        while head.height() >= lowest {
            let height = head.height();
            let parent = head.parent_hash;
            if let Some(slot) = blocks.get_mut(&height) {
                *slot = Some(head);
            }
            if height == lowest {
                break;
            }
            head = self.parent(parent, height).await?;
        }
        Ok(())
    }

    async fn parent(&self, hash: primitives::B256, child_height: u64) -> eyre::Result<Block> {
        let parent = Request::Parent(self, hash)
            .decode::<Option<Block>>()
            .await?
            .ok_or_eyre("missing ancestor")?;
        eyre::ensure!(
            parent.hash == hash && parent.height().checked_add(1) == Some(child_height),
            "inconsistent ancestry"
        );
        Ok(parent)
    }
}
/// Consume the claim even if its deadline passed or the provider loses the reply.
/// Both the RPC endpoint and the bytes come from the same claim.
///
/// Raw signed bytes alone carry no proof that a call was debited.
///
/// ```compile_fail,E0308
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// async fn bypass(bytes: alloy::primitives::Bytes) {
///     rpc::broadcast(bytes).await;
/// }
/// # fn main() {}
/// ```
pub(crate) async fn broadcast(
    permit: crate::store::DispatchPermit<'_>,
) -> Result<primitives::B256, Error> {
    Request::Broadcast(permit).decode().await
}

#[derive(Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Block {
    pub hash: primitives::B256,
    pub parent_hash: primitives::B256,
    pub number: primitives::U64,
    pub base_fee_per_gas: primitives::U128,
    pub gas_limit: primitives::U64,
    pub gas_used: primitives::U64,
    pub transactions: Vec<primitives::B256>,
}
impl Block {
    /// Retain the checked fields across audits without copying a whole block into each lane.
    /// Concatenating fixed-width hashes preserves both order and transaction boundaries.
    pub fn evidence(&self) -> serde_json::Value {
        let mut transactions = primitives::Keccak256::new();
        for hash in &self.transactions {
            transactions.update(hash);
        }
        json!({"height":self.height(), "hash":self.hash, "block":{
            "parent_hash":self.parent_hash, "base_fee_per_gas":self.base_fee_per_gas,
            "gas_limit":self.gas_limit, "gas_used":self.gas_used,
            "transaction_count":self.transactions.len(), "transactions_digest":transactions.finalize()
        }})
    }

    pub fn height(&self) -> u64 {
        self.number.to()
    }
    fn at(&self) -> serde_json::Value {
        json!({"blockHash":self.hash,"requireCanonical":true})
    }
}
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Receipt {
    pub transaction_hash: primitives::B256,
    pub block_hash: primitives::B256,
    pub block_number: primitives::U64,
    pub status: primitives::U64,
    pub from: primitives::Address,
    pub to: primitives::Address,
    pub transaction_index: primitives::U64,
    pub gas_used: primitives::U64,
    pub cumulative_gas_used: primitives::U64,
    pub effective_gas_price: primitives::U128,
    pub logs: Vec<Log>,
    pub contract_address: Option<primitives::Address>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logs_bloom: Option<primitives::Bloom>,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub tx_type: Option<primitives::U64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub l1_fee: Option<primitives::U256>,
    #[serde(flatten, skip_serializing)]
    extensions: serde_json::Map<String, serde_json::Value>,
}
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Log {
    pub address: primitives::Address,
    pub topics: Vec<primitives::B256>,
    pub data: primitives::Bytes,
    pub log_index: Option<primitives::U64>,
    pub transaction_index: Option<primitives::U64>,
    pub transaction_hash: Option<primitives::B256>,
    pub block_hash: Option<primitives::B256>,
    pub block_number: Option<primitives::U64>,
    pub removed: Option<bool>,
    #[serde(flatten, skip_serializing)]
    extensions: serde_json::Map<String, serde_json::Value>,
}
pub(crate) fn signed_envelope(mut bytes: &[u8]) -> eyre::Result<consensus::TxEnvelope> {
    let tx = consensus::TxEnvelope::decode_2718(&mut bytes)?;
    eyre::ensure!(
        bytes.is_empty() && tx.is_eip1559(),
        "invalid stored type-2 envelope"
    );
    Ok(tx)
}
impl Receipt {
    pub fn matches_intent(&self, intent: &crate::model::Intent, hash: primitives::B256) -> bool {
        self.transaction_hash == hash
            && self.from == intent.sender
            && self.to == intent.to
            && self.status.to::<u64>() <= 1
    }

    /// Supplied log positions, identities and bloom must describe this one ordered inclusion.
    pub fn logs_consistent(&self) -> bool {
        (!self.status.is_zero() || self.logs.is_empty())
            && self
                .logs
                .iter()
                .filter_map(|log| log.log_index)
                .is_sorted_by(|a, b| a < b)
            && self.logs.iter().all(|log| {
                log.removed != Some(true)
                    && log
                        .transaction_hash
                        .is_none_or(|h| h == self.transaction_hash)
                    && log.block_hash.is_none_or(|h| h == self.block_hash)
                    && log.block_number.is_none_or(|n| n == self.block_number)
                    && log
                        .transaction_index
                        .is_none_or(|n| n == self.transaction_index)
                    && log.topics.len() <= 4
            })
            && self.logs_bloom.is_none_or(|reported| {
                let mut computed = primitives::Bloom::ZERO;
                for log in &self.logs {
                    computed.accrue_raw_log(log.address, &log.topics);
                }
                computed == reported
            })
    }

    /// Check the receipt against the actual envelope kept before dispatch, including on restart.
    pub fn matches_envelope(&self, tx: &consensus::TxEnvelope) -> bool {
        tx.tx_hash() == &self.transaction_hash
            && tx.to() == Some(self.to)
            && self.logs_consistent()
            && self.tx_type.is_none_or(|t| t.to::<u64>() == 2)
            && self.contract_address.is_none()
            && self.gas_used.to::<u64>() <= tx.gas_limit()
            && !self.gas_used.is_zero()
            && self.gas_used <= self.cumulative_gas_used
            && (!self.transaction_index.is_zero() || self.gas_used == self.cumulative_gas_used)
            && self.effective_gas_price.to::<u128>() <= tx.max_fee_per_gas()
    }

    /// The full signed limit must fit at this position, before unused gas is returned.
    pub fn fits_block_gas(
        &self,
        signed_limit: u64,
        used: primitives::U64,
        limit: primitives::U64,
        transaction_count: u64,
    ) -> bool {
        let index = self.transaction_index.to::<u64>();
        let required = self
            .cumulative_gas_used
            .checked_sub(self.gas_used)
            .and_then(|prior| prior.checked_add(primitives::U64::from(signed_limit)));
        required.is_some_and(|gas| gas <= limit)
            && self.cumulative_gas_used <= used
            && used <= limit
            && transaction_count.checked_sub(1).is_some_and(|last| {
                index < last || (index == last && self.cumulative_gas_used == used)
            })
    }

    pub fn matches_block_fee(&self, tx: &consensus::TxEnvelope, base: primitives::U128) -> bool {
        let base = base.to::<u128>();
        let max = tx.max_fee_per_gas();
        // Room bounds the addition even for the largest representable fee cap.
        max.checked_sub(base).is_some_and(|room| {
            tx.max_priority_fee_per_gas()
                .is_some_and(|tip| self.effective_gas_price.to::<u128>() == base + room.min(tip))
        })
    }

    /// Keep provider extensions as private evidence. Expose typed receipt and log fields to clients.
    pub fn source(&self) -> eyre::Result<serde_json::Value> {
        let mut v = serde_json::to_value(self)?;
        v.as_object_mut()
            .ok_or_eyre("receipt object required")?
            .extend(self.extensions.clone());
        for (out, log) in v["logs"]
            .as_array_mut()
            .ok_or_eyre("receipt logs required")?
            .iter_mut()
            .zip(&self.logs)
        {
            out.as_object_mut()
                .ok_or_eyre("log object required")?
                .extend(log.extensions.clone());
        }
        Ok(v)
    }
}

/// Exercise untrusted provider data before it can affect signing or publication.
#[cfg(test)]
mod tests {
    use alloy::primitives;
    use serde_json::json;

    proptest::proptest! {
        #![proptest_config(proptest::test_runner::Config { rng_seed: proptest::test_runner::RngSeed::Fixed(24302), ..Default::default() })]
        /// Even a null result conflicts with an error. Accepting both could misclassify a refusal.
        #[test]
        fn result_and_error_are_mutually_exclusive(code in proptest::num::i32::ANY, result in proptest::option::of(proptest::num::u64::ANY)) {
            let mut reply = json!({"jsonrpc":"2.0","id":1,"result":result});
            assert_eq!(super::response_result(reply.clone()).unwrap(), json!(result));
            reply["error"] = json!({"code":code,"message":"fixture"});
            assert!(matches!(super::response_result(reply.clone()), Err(super::Error::InvalidResponse)));
            assert!(reply.as_object_mut().unwrap().remove("result").is_some());
            assert!(matches!(super::response_result(reply.clone()), Err(super::Error::Refused(c)) if c == i64::from(code)));
            reply["error"]["message"] = serde_json::Value::Null;
            assert!(matches!(super::response_result(reply), Err(super::Error::InvalidResponse)));
        }
    }

    /// Supply a valid first inclusion so each test can vary one kind of evidence.
    fn receipt_with_logs(logs: serde_json::Value) -> eyre::Result<super::Receipt> {
        Ok(serde_json::from_value(json!({
            "transactionHash":primitives::B256::ZERO, "blockHash":primitives::B256::ZERO,
            "blockNumber":"0x1", "status":"0x1", "from":primitives::Address::ZERO,
            "to":primitives::Address::ZERO, "transactionIndex":"0x0",
            "gasUsed":"0x5208", "cumulativeGasUsed":"0x5208", "effectiveGasPrice":"0x7",
            "logs":logs
        }))?)
    }

    /// Earlier transactions reduce the gas available even when both receipts fit after refunds.
    #[test]
    fn signed_limit_must_fit_the_remaining_block_gas() -> eyre::Result<()> {
        let mut receipt = receipt_with_logs(json!([]))?;
        receipt.transaction_index = primitives::U64::from(1);
        let used = primitives::U64::from(42_000);
        receipt.cumulative_gas_used = used;
        let limit = primitives::U64::from(46_200);
        assert!(receipt.fits_block_gas(25_200, used, limit, 2));
        assert!(!receipt.fits_block_gas(25_201, used, limit, 2));
        assert!(!receipt.fits_block_gas(u64::MAX, used, primitives::U64::MAX, 2));
        Ok(())
    }

    /// Allow missing log indices while rejecting inconsistent order, bloom or revert evidence.
    #[test]
    fn receipt_preserves_unknown_log_positions_and_checks_supplied_positions() -> eyre::Result<()> {
        let event = json!({"address":primitives::Address::ZERO, "topics":[], "data":"0x"});
        let mut receipt = receipt_with_logs(json!([event, event, event]))?;
        receipt.logs[0].log_index = Some(primitives::U64::from(15));
        receipt.logs[2].log_index = Some(primitives::U64::from(17));
        assert!(receipt.logs_consistent());
        receipt.logs[0].topics.push(primitives::B256::ZERO);
        let mut bloom = primitives::Bloom::ZERO;
        bloom.accrue_raw_log(primitives::Address::ZERO, &[primitives::B256::ZERO]);
        receipt.logs_bloom = Some(bloom);
        assert!(receipt.logs_consistent());
        receipt.logs[0].topics.clear();
        assert!(!receipt.logs_consistent());
        receipt.logs_bloom = None;
        receipt.logs[2].log_index = receipt.logs[0].log_index;
        assert!(!receipt.logs_consistent());
        receipt.status = primitives::U64::ZERO;
        receipt.logs.truncate(1);
        assert!(!receipt.logs_consistent());
        receipt.logs.clear();
        assert!(receipt.logs_consistent());
        Ok(())
    }
}
