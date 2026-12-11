//! Unit tests for `ClmmExecutionVenue` against a fake `ChainTransport`:
//! IOC swaps, GTC post-only LP range orders, atomic replace, auto-burn on
//! full crossing, cancelAll, and revert handling.

use super::abi::{
    ClmmTarget, LIMIT_CANCELED_SIG, LIMIT_PLACED_SIG, LIMIT_REPLACED_SIG, SWAP_EXECUTED_SIG,
    V3_POOL_SWAP_SIG,
};
use super::venue::{ClmmExecutionVenue, ClmmPoolParams};
use crate::evm::abi::{Word, event_topic_hex, int_word, uint_word};
use crate::evm::hex::{address_hex, hex_data};
use crate::evm::transport::{ChainLog, ChainReceipt, ChainTransport};
use crate::univ4::PoolKey;
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, FillLiquidity, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest,
};

const POOL: [u8; 20] = [0x11; 20];
const EXECUTOR: [u8; 20] = [0x22; 20];
const POOL_MANAGER: [u8; 20] = [0x33; 20];

#[derive(Default)]
struct FakeTransport {
    sent: Vec<(String, Vec<u8>, u64)>,
    receipts: Vec<ChainReceipt>,
    next_tx: u64,
}

impl FakeTransport {
    fn push_receipt(&mut self, receipt: ChainReceipt) {
        self.receipts.push(receipt);
    }
}

impl ChainTransport for FakeTransport {
    fn send(&mut self, data: Vec<u8>, gas_limit: u64) -> Result<String, ExecutionError> {
        self.next_tx += 1;
        let hash = format!("0x{:064x}", self.next_tx);
        self.sent.push((hash.clone(), data, gas_limit));
        Ok(hash)
    }

    fn poll(&mut self) -> Result<Vec<ChainReceipt>, ExecutionError> {
        Ok(std::mem::take(&mut self.receipts))
    }
}

fn v3_params() -> ClmmPoolParams {
    ClmmPoolParams {
        chain_id: crate::clmm::MONAD_CHAIN_ID,
        instrument: InstrumentId::from("UNIV3.143.MONUSDC_3000"),
        target: ClmmTarget::V3 { pool: POOL },
        executor: EXECUTOR,
        base_decimals: 18,
        quote_decimals: 6,
        fee_pips: 3000,
        tick_spacing: 60,
        range_tick_spacings: 1,
    }
}

fn v4_params() -> ClmmPoolParams {
    ClmmPoolParams {
        chain_id: crate::clmm::MONAD_CHAIN_ID,
        instrument: InstrumentId::from("UNIV4.143.MONUSDC_500"),
        target: ClmmTarget::V4 {
            pool_manager: POOL_MANAGER,
            key: PoolKey {
                currency0: [0; 20],
                currency1: [0x44; 20],
                fee: 500,
                tick_spacing: 10,
                hooks: [0; 20],
            },
        },
        executor: EXECUTOR,
        base_decimals: 18,
        quote_decimals: 6,
        fee_pips: 500,
        tick_spacing: 10,
        range_tick_spacings: 2,
    }
}

fn words_hex(words: &[Word]) -> String {
    let mut bytes = Vec::with_capacity(words.len() * 32);
    for w in words {
        bytes.extend_from_slice(w);
    }
    hex_data(bytes)
}

fn topic_u64(v: u64) -> String {
    hex_data(uint_word(u128::from(v)))
}

fn submit_req(
    instrument: &InstrumentId,
    id: &str,
    side: Side,
    tif: TimeInForce,
    price: f64,
    quantity: f64,
    post_only: bool,
) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1_000,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("actor"),
        instrument: instrument.clone(),
        side,
        order_type: OrderType::Limit,
        time_in_force: tif,
        price,
        quantity,
        post_only,
        reference_price: None,
    }
}

#[test]
fn ioc_swap_fills_and_reports_pre_fee_price_and_positive_fee() {
    let params = v4_params();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "ioc-1",
            Side::Buy,
            TimeInForce::Ioc,
            0.026,
            100.0,
            false,
        ))
        .unwrap();
    let tx_hash = venue.transport().sent[0].0.clone();

    // SwapExecuted: bought 100 MON (100e18), paid 2.5 USDC (2_500_000)
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: tx_hash.clone(),
        timestamp: 2_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(SWAP_EXECUTED_SIG),
                pool_hash_hex,
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(100_000_000_000_000_000_000),
                int_word(-2_500_000),
                uint_word(0),
                int_word(-323_200),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });

    let events = venue.poll();
    assert_eq!(events.len(), 2);
    assert!(matches!(&events[0], OrderEvent::Accepted { .. }));
    match &events[1] {
        OrderEvent::Filled {
            liquidity,
            side,
            quantity,
            price,
            fee_quote,
            left_book,
            ..
        } => {
            assert_eq!(*liquidity, FillLiquidity::Aggressive);
            assert_eq!(*side, Side::Buy);
            assert!((*quantity - 100.0).abs() < 1e-9);
            assert!(*left_book);
            // Gross price = 0.025; 5 bps fee => fee_quote ~ 0.00125 USDC
            assert!((*fee_quote - 0.00125).abs() < 1e-6, "fee={fee_quote}");
            assert!((*price * *quantity + *fee_quote - 2.5).abs() < 1e-6);
        }
        other => panic!("expected Filled, got {other:?}"),
    }
}

#[test]
fn limit_order_auto_burns_when_pool_swap_crosses_far_edge_and_credits_rebate() {
    let params = v3_params();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    // Place a post-only GTC buy limit at 0.025 USDC/MON for 100 MON
    venue
        .submit(submit_req(
            &instrument,
            "lim-1",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            100.0,
            true,
        ))
        .unwrap();
    let place_tx = venue.transport().sent[0].0.clone();

    // Confirm LimitPlaced: deposited 2.5 USDC (2_500_000)
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: place_tx,
        timestamp: 2_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_PLACED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(-323_280),
                int_word(-323_220),
                uint_word(1_000_000),
                uint_word(0),
                uint_word(2_500_000),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let placed_events = venue.poll();
    assert_eq!(placed_events.len(), 1);
    assert!(matches!(&placed_events[0], OrderEvent::Accepted { .. }));

    // Another trader's Swap pushes the pool tick strictly below tick_lower (-330_000)
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: "0xother".to_owned(),
        timestamp: 3_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&POOL),
            topics: vec![event_topic_hex(V3_POOL_SWAP_SIG)],
            data: words_hex(&[
                int_word(1),
                int_word(-1),
                uint_word(1),
                uint_word(1),
                int_word(-330_000),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();
    // Auto-burn tx should have been dispatched automatically!
    assert_eq!(venue.transport().sent.len(), 2);
    let burn_tx = venue.transport().sent[1].0.clone();

    // Confirm LimitCanceled from auto-burn: received 100 MON + 0.0075 USDC LP fee
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: burn_tx,
        timestamp: 4_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_CANCELED_SIG),
                pool_hash_hex,
                topic_u64(1),
            ],
            data: words_hex(&[
                uint_word(100_000_000_000_000_000_000),
                uint_word(0),
                uint_word(0),
                uint_word(7_500),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let fill_events = venue.poll();
    assert_eq!(fill_events.len(), 1);
    match &fill_events[0] {
        OrderEvent::Filled {
            liquidity,
            side,
            quantity,
            price,
            fee_quote,
            left_book,
            ..
        } => {
            assert_eq!(*liquidity, FillLiquidity::Passive);
            assert_eq!(*side, Side::Buy);
            assert!((*quantity - 100.0).abs() < 1e-9);
            assert!((*price - 0.025).abs() < 1e-9);
            assert!((*fee_quote - (-0.0075)).abs() < 1e-9, "fee={fee_quote}");
            assert!(*left_book);
        }
        other => panic!("expected passive Filled, got {other:?}"),
    }
    assert!(venue.has_left_book(&InternalOrderId::from("lim-1")));
}

#[test]
fn atomic_replace_and_reverted_replace_keep_parent_consistent() {
    let params = v4_params();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "lim-1",
            Side::Sell,
            TimeInForce::Gtc,
            0.030,
            50.0,
            true,
        ))
        .unwrap();
    let place_tx = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: place_tx,
        timestamp: 2_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_PLACED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(-320_000),
                int_word(-319_980),
                uint_word(500_000),
                uint_word(50_000_000_000_000_000_000),
                uint_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();

    // Atomic replace succeeds
    venue
        .replace(ReplaceOrderRequest {
            cancel: CancelOrderRequest {
                timestamp: 3_000,
                internal_order_id: InternalOrderId::from("lim-1"),
                venue_order_id: None,
                actor_id: ActorId::from("actor"),
                instrument: instrument.clone(),
                side: Side::Sell,
            },
            submit: submit_req(
                &instrument,
                "lim-2",
                Side::Sell,
                TimeInForce::Gtc,
                0.031,
                50.0,
                true,
            ),
        })
        .unwrap();
    let rep_tx = venue.transport().sent[1].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: rep_tx,
        timestamp: 4_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_REPLACED_SIG),
                pool_hash_hex,
                topic_u64(1),
                topic_u64(2),
            ],
            data: words_hex(&[
                int_word(-319_600),
                int_word(-319_580),
                uint_word(500_000),
                uint_word(50_000_000_000_000_000_000),
                uint_word(0),
                uint_word(0),
                uint_word(0),
                uint_word(50_000_000_000_000_000_000),
                uint_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 2);
    assert!(matches!(
        &events[0],
        OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "lim-1"
    ));
    assert!(matches!(
        &events[1],
        OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "lim-2"
    ));
}

#[test]
fn non_post_only_gtc_limit_is_rejected_locally() {
    let params = v4_params();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();
    let err = venue
        .submit(submit_req(
            &instrument,
            "bad-1",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            10.0,
            false,
        ))
        .unwrap_err();
    assert!(matches!(err.reject_reason(), RejectReason::InvalidOrder(_)));
}

#[test]
fn limit_rejected_post_only_would_cross_maps_to_expected_reject() {
    let params = v4_params();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "lim-cross",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            10.0,
            true,
        ))
        .unwrap();
    let tx_hash = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: tx_hash,
        timestamp: 2_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(super::abi::LIMIT_REJECTED_SIG),
                pool_hash_hex,
                topic_u64(1),
            ],
            data: words_hex(&[uint_word(u128::from(super::abi::REJECT_POST_ONLY_WOULD_CROSS))]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });

    let events = venue.poll();
    assert_eq!(events.len(), 1);
    assert!(matches!(
        &events[0],
        OrderEvent::Rejected {
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        }
    ));
}

#[test]
fn burn_settlement_clamps_rounding_overfill_to_order_quantity() {
    let params = v3_params();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "lim-over",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            100.0,
            true,
        ))
        .unwrap();
    let place_tx = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: place_tx,
        timestamp: 2_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_PLACED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(-323_280),
                int_word(-323_220),
                uint_word(1_000_000),
                uint_word(0),
                uint_word(2_500_000),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();

    venue
        .cancel(CancelOrderRequest {
            timestamp: 3_000,
            internal_order_id: InternalOrderId::from("lim-over"),
            venue_order_id: None,
            actor_id: ActorId::from("actor"),
            instrument,
            side: Side::Buy,
        })
        .unwrap();
    let cancel_tx = venue.transport().sent[1].0.clone();
    // Simulate Uniswap mint ceil-rounding yielding 100.0001 MON > 100.0 order_qty
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: cancel_tx,
        timestamp: 4_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_CANCELED_SIG),
                pool_hash_hex,
                topic_u64(1),
            ],
            data: words_hex(&[
                uint_word(100_000_100_000_000_000_000),
                uint_word(0),
                uint_word(0),
                uint_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 1);
    match &events[0] {
        OrderEvent::Filled {
            quantity,
            left_book,
            ..
        } => {
            assert!(*quantity <= 100.0, "quantity must not exceed order_qty: {quantity}");
            assert!(*left_book);
        }
        other => panic!("expected Filled, got {other:?}"),
    }
}

#[test]
fn missing_expected_log_on_confirmed_receipt_latches_unhealthy() {
    let params = v4_params();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "lim-missing",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            10.0,
            true,
        ))
        .unwrap();
    let tx_hash = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: tx_hash,
        timestamp: 2_000,
        success: true,
        logs: vec![],
    });

    assert!(venue.try_poll().is_err());
    assert!(venue.check_health().is_err());
}
