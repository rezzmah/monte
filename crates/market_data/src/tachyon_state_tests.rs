use super::*;

/// A deposit transaction from Base mainnet, and the hash Base gives it.
const RAW_TX: &str = "0x7ef877a0195875c3eed66974a76eaed3aa57347a360157982f69aee340eb4b0b01f589c394deaddeaddeaddeaddeaddeaddeaddeaddead00019442000000000000000000000000000000000000308080830f424080a486bdf3940000000000000000000000000000000000000000000000000000000000000258";
const TX_HASH: &str = "0x674ffb75d02c76e58202b0144e075fbd8aa1f8a9cc08e6ef8cf6d6584acfff08";
const POOL: &str = "0xd0b53d9277642d899df5c87a3966a349a798f224";
const OTHER: &str = "0x00000000000000000000000000000000000000aa";

fn received(number: u64, hash: &str, transactions: &[&str]) -> JsonValue {
    json!({
        "receivedAtUnixNanos": "0x1",
        "nextBlockCutoffUnixNanos": "0x17979cfe4215c200",
        "executionPayload": {
            "payloadInner": {
                "blockNumber": format!("0x{number:x}"),
                "blockHash": hash,
                "parentHash": "0x00",
                "timestamp": "0x6b1b2c29",
                "transactions": transactions,
            }
        }
    })
}

fn executed(number: u64, hash: &str, logs: JsonValue) -> JsonValue {
    json!({
        "type": "blockExecuted",
        "block": {"number": format!("0x{number:x}"), "hash": hash, "nextBlockCutoffUnixNanos": "0x1"},
        "accounts": [{"address": L1_BLOCK, "storage": {"0x01": "0x02"}}],
        "logs": logs,
    })
}

fn swap_log(address: &str, transaction_index: u64, log_index: u64) -> JsonValue {
    json!({
        "transactionIndex": format!("0x{transaction_index:x}"),
        "logIndex": format!("0x{log_index:x}"),
        "address": address,
        "topics": ["0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"],
        "data": "0x",
    })
}

fn proposed(number: u64, hash: &str) -> ProposedBlock {
    ProposedBlock {
        number,
        hash: hash.to_owned(),
        parent_hash: "0x00".to_owned(),
        timestamp_ns: 0,
        logs_bloom: None,
    }
}

fn filters() -> Vec<JsonValue> {
    vec![json!({"address": [POOL]})]
}

fn live_cache() -> Cache {
    let mut cache = Cache::default();
    on_received(&mut cache, &received(10, "0x0a", &[RAW_TX])).unwrap();
    on_state_update(&mut cache, &executed(10, "0x0a", json!([]))).unwrap();
    cache
}

#[test]
fn logs_get_their_transaction_hash_from_the_received_raw_transaction() {
    let mut cache = live_cache();
    on_received(&mut cache, &received(11, "0x0B", &["0x00", RAW_TX])).unwrap();
    on_state_update(
        &mut cache,
        &executed(
            11,
            "0x0b",
            json!([swap_log(POOL, 1, 7), swap_log(OTHER, 0, 3)]),
        ),
    )
    .unwrap();

    let Lookup::Ready(block) = cache.lookup(Instant::now(), &proposed(11, "0x0B"), &filters())
    else {
        panic!("block 11 has both items");
    };
    assert_eq!(block.next_block_cutoff_ns, Some(0x17979cfe4215c200));
    assert_eq!(block.logs.len(), 1, "only the venue's pool's logs");
    let log = &block.logs[0];
    assert_eq!(log.transaction_hash, TX_HASH);
    assert_eq!(log.transaction_index, "0x1");
    assert_eq!(log.log_index, "0x7");
    assert_eq!(log.block_number, "0xb");
    assert_eq!(log.block_hash.as_deref(), Some("0x0b"));
    assert_eq!(log.block_timestamp.as_deref(), Some("0x6b1b2c29"));
}

/// Watching `L1Block` makes every block report, so a block without the
/// venue's logs is answered at once instead of waiting out the deadline.
#[test]
fn a_block_without_the_venues_logs_is_ready_and_empty() {
    let cache = live_cache();
    let Lookup::Ready(block) = cache.lookup(Instant::now(), &proposed(10, "0x0a"), &filters())
    else {
        panic!("block 10 has both items");
    };
    assert!(block.logs.is_empty());
}

#[test]
fn a_block_still_executing_is_waited_for() {
    let mut cache = live_cache();
    on_received(&mut cache, &received(11, "0x0b", &[RAW_TX])).unwrap();
    assert!(matches!(
        cache.lookup(Instant::now(), &proposed(11, "0x0b"), &filters()),
        Lookup::Wait
    ));
}

/// Tachyon executes blocks in order: once a later block has reported, a
/// missing one is not coming, and waiting for it only puts the channel behind.
#[test]
fn a_block_tachyon_passed_without_reporting_uses_receipts_at_once() {
    let mut cache = live_cache();
    on_received(&mut cache, &received(11, "0x0b", &[RAW_TX])).unwrap();
    on_received(&mut cache, &received(12, "0x0c", &[RAW_TX])).unwrap();
    on_state_update(&mut cache, &executed(12, "0x0c", json!([]))).unwrap();
    assert!(matches!(
        cache.lookup(Instant::now(), &proposed(11, "0x0b"), &filters()),
        Lookup::Receipts(None)
    ));
}

#[test]
fn a_block_evicted_from_the_cache_uses_receipts() {
    let mut cache = live_cache();
    for number in 11..11 + BLOCKS_KEPT as u64 {
        let hash = format!("0x{number:x}");
        on_received(&mut cache, &received(number, &hash, &[RAW_TX])).unwrap();
        on_state_update(&mut cache, &executed(number, &hash, json!([]))).unwrap();
    }
    assert_eq!(cache.answers_from(), Some(11));
    assert!(matches!(
        cache.lookup(Instant::now(), &proposed(10, "0x0a"), &filters()),
        Lookup::Receipts(None)
    ));
}

#[test]
fn blocks_from_before_the_subscription_or_a_silent_node_use_receipts() {
    let cache = live_cache();
    assert!(matches!(
        cache.lookup(Instant::now(), &proposed(9, "0x09"), &filters()),
        Lookup::Receipts(None)
    ));
    assert!(matches!(
        cache.lookup(Instant::now() + SILENCE, &proposed(10, "0x0a"), &filters()),
        Lookup::Receipts(None)
    ));
}

#[test]
fn a_block_whose_state_root_fails_uses_receipts() {
    let mut cache = live_cache();
    on_state_update(
        &mut cache,
        &json!({"type": "blockStateRoot", "block": {"number": "0xa", "hash": "0x0a"}, "stateRootMatches": false}),
    )
    .unwrap();
    assert!(matches!(
        cache.lookup(Instant::now(), &proposed(10, "0x0a"), &filters()),
        Lookup::Receipts(None)
    ));
}

#[test]
fn a_log_pointing_past_the_received_transactions_falls_back_to_receipts() {
    let mut cache = live_cache();
    on_received(&mut cache, &received(11, "0x0b", &[RAW_TX])).unwrap();
    on_state_update(
        &mut cache,
        &executed(11, "0x0b", json!([swap_log(POOL, 4, 0)])),
    )
    .unwrap();
    assert!(matches!(
        cache.lookup(Instant::now(), &proposed(11, "0x0b"), &filters()),
        Lookup::Receipts(Some(_))
    ));
}

#[test]
fn only_filters_naming_their_addresses_can_be_watched() {
    let watched = filter_addresses(&[
        json!({"address": "0xAA"}),
        json!({"address": ["0xbb", "0xaa"], "topics": [["0x01"]]}),
    ])
    .unwrap();
    assert_eq!(watched.into_iter().collect::<Vec<_>>(), ["0xaa", "0xbb"]);
    assert!(filter_addresses(&[json!({"topics": [["0x01"]]})]).is_none());
    assert!(filter_addresses(&[]).is_none());
}
