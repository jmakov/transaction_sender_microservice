use crate::{rpc, worker};
use alloy::primitives;
use serde_json::json;
use std::collections;

/// Place the receipt at index one so a lookup that only checks the first hash will fail.
fn observed() -> eyre::Result<worker::ObservedReceipt> {
    Ok(worker::ObservedReceipt {
        id: uuid::Uuid::nil(),
        receipt: serde_json::from_value(json!({
            "transactionHash":primitives::B256::repeat_byte(3),
            "blockHash":primitives::B256::repeat_byte(2),
            "blockNumber":"0x2", "status":"0x1", "from":primitives::Address::ZERO,
            "to":primitives::Address::ZERO, "transactionIndex":"0x1",
            "gasUsed":"0x5208", "cumulativeGasUsed":"0xa410", "effectiveGasPrice":"0x7",
            "logs":[]
        }))?,
    })
}

/// Build the matching two-transaction block so a test can vary one membership fact at a time.
fn block() -> rpc::Block {
    rpc::Block {
        hash: primitives::B256::repeat_byte(2),
        parent_hash: primitives::B256::repeat_byte(1),
        number: primitives::U64::from(2),
        base_fee_per_gas: primitives::U128::from(5),
        gas_limit: primitives::U64::from(2_000_000),
        gas_used: primitives::U64::from(42_000),
        transactions: vec![primitives::B256::ZERO, primitives::B256::repeat_byte(3)],
    }
}

/// A missing branch leaves placement unknown. A later branch can restore an orphaned receipt.
#[test]
fn first_observation_can_be_orphaned_and_reappear() -> eyre::Result<()> {
    let candidate = observed()?;
    let mut branch = collections::BTreeMap::new();
    assert!(matches!(candidate.locate(&branch), Ok(None)));

    let mut fork = block();
    fork.hash = primitives::B256::repeat_byte(9);
    fork.transactions.clear();
    branch.insert(fork.height(), fork);
    assert!(matches!(
        candidate.locate(&branch),
        Ok(Some(super::Placement::Orphaned(_)))
    ));

    branch.insert(2, block());
    assert!(matches!(
        candidate.locate(&branch),
        Ok(Some(super::Placement::Included(_)))
    ));
    Ok(())
}

/// A matching block hash alone cannot vouch for a receipt at the wrong height or position.
#[test]
fn inclusion_requires_exact_height_hash_and_indexed_membership() -> eyre::Result<()> {
    let mut candidate = observed()?;
    let mut wrong_height = block();
    wrong_height.number = primitives::U64::from(4);
    let branch = collections::BTreeMap::from([(2, wrong_height)]);
    assert!(candidate.locate(&branch).is_err());

    let branch = collections::BTreeMap::from([(2, block())]);
    for index in [0, 2, u64::MAX] {
        candidate.receipt.transaction_index = primitives::U64::from(index);
        assert!(candidate.locate(&branch).is_err());
    }
    candidate.receipt.transaction_index = primitives::U64::from(1);
    candidate.receipt.transaction_hash = primitives::B256::repeat_byte(8);
    assert!(candidate.locate(&branch).is_err());
    Ok(())
}
