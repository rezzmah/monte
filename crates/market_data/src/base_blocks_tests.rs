use super::*;

const SUB: &str = "0xabc";

fn received_block(number: u64, hash: &str, parent: &str) -> String {
    json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {
            "subscription": SUB,
            "result": {
                "receivedAtUnixNanos": "0x17979cfe3d85cd15",
                "nextBlockCutoffUnixNanos": "0x17979cfe4215c200",
                "parentBeaconBlockRoot": "0x00",
                "executionPayload": {
                    "payloadInner": {
                        "blockNumber": format!("0x{number:x}"),
                        "blockHash": hash,
                        "parentHash": parent,
                        "timestamp": "0x6b1b2c29",
                        "logsBloom": "0x00",
                        "transactions": []
                    },
                    "withdrawals": []
                }
            }
        }
    })
    .to_string()
}

#[test]
fn a_received_block_nested_in_its_payload_becomes_a_proposal() {
    let head = parse_head(
        &received_block(68_762_401, "0xaa", "0x99"),
        SUB,
        Feed::ReceivedBlocks,
    )
    .unwrap()
    .expect("a head");
    assert_eq!(head.number, 68_762_401);
    assert_eq!(head.hash, "0xaa");
    assert_eq!(head.parent_hash, "0x99");
    assert_eq!(head.timestamp_s, 0x6b1b2c29);
    assert_eq!(head.state, CommitState::Proposed);
    assert_eq!(head.logs_bloom.as_deref(), Some("0x00"));
}

#[test]
fn lagged_notices_and_other_subscriptions_are_skipped() {
    let lagged = json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {"subscription": SUB, "result": {"type": "lagged", "skipped": "0x3"}}
    })
    .to_string();
    assert!(
        parse_head(&lagged, SUB, Feed::ReceivedBlocks)
            .unwrap()
            .is_none()
    );
    let other = received_block(1, "0xaa", "0x99");
    assert!(
        parse_head(&other, "0xdef", Feed::ReceivedBlocks)
            .unwrap()
            .is_none()
    );
}

#[test]
fn a_new_heads_header_becomes_a_proposal() {
    let text = json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {"subscription": SUB, "result": {
            "number": "0x10", "hash": "0xbb", "parentHash": "0xaa", "timestamp": "0x5"
        }}
    })
    .to_string();
    let head = parse_head(&text, SUB, Feed::NewHeads)
        .unwrap()
        .expect("a head");
    assert_eq!((head.number, head.hash.as_str()), (16, "0xbb"));
}

fn proposal(number: u64, hash: &str) -> MonadHead {
    MonadHead {
        number,
        block_id: hash.to_owned(),
        hash: hash.to_owned(),
        parent_hash: String::new(),
        timestamp_s: 1,
        state: CommitState::Proposed,
        logs_bloom: None,
    }
}

#[test]
fn a_height_that_goes_safe_with_another_hash_abandons_its_proposal() {
    let mut lifecycle = Lifecycle::default();
    assert!(lifecycle.observe_proposed(proposal(10, "0xaa")).is_some());
    assert!(
        lifecycle.observe_proposed(proposal(10, "0xaa")).is_none(),
        "a repeat is dropped"
    );
    assert!(lifecycle.observe_proposed(proposal(11, "0xcc")).is_some());

    let events = lifecycle.observe_finalized(10, "0xAB".to_owned());
    assert_eq!(
        events.first(),
        Some(&BlockEvent::Abandoned {
            number: 10,
            block_id: "0xaa".to_owned()
        })
    );
    assert!(matches!(events.last(), Some(BlockEvent::Finalized(head)) if head.number == 10));
    assert!(
        lifecycle
            .observe_finalized(10, "0xab".to_owned())
            .is_empty(),
        "no step back"
    );
    assert!(
        lifecycle.observe_proposed(proposal(9, "0x01")).is_none(),
        "a proposal at or below safe is dropped"
    );
    // Height 11 is still waiting, and going safe with its own hash abandons
    // nothing; the hash compares case-insensitively.
    let events = lifecycle.observe_finalized(11, "0xCC".to_owned());
    assert_eq!(events.len(), 1);
}
