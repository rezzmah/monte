# Uniswap v4 (UNIV4) Order Entry

- **Uniswap v4 is an on-chain CLMM on Monad and Base.** Orders go through a
  thin, owner-only executor contract (`contracts/MonteClmmExecutor.sol`)
  calling the chain's `PoolManager` (Monad
  `0x188d586ddcf52439676ca21a244753fa19f9ea8e`, Base
  `0x498581ff718922c3f8e6a244956af099b2652b2b`) via `unlock` /
  `unlockCallback`. The chain comes from `RPC_URL`.
- **Pre-funded executor custody**: trading inventory (including native `MON`
  when `currency0 == address(0)`) is held inside `MonteClmmExecutor`, isolating
  trading `MON` from the strategy EOA's gas `MON` so gas payments never drift
  `venue_position`.
- **Two order kinds**:
  - **IOC (`Aggressor`)**: single-pool swaps (`v4Swap`) capped by
    `sqrtPriceLimitX96`.
  - **Limit (`Quoter`, `post_only: true`)**: single-sided concentrated-liquidity
    positions (`v4PlaceLimit`) keyed by `salt = bytes32(uint256(cloid))` with
    configurable width `range_tick_spacings` (default `1`).
- **Flash-accounting atomic modify**: `v4ReplaceLimit` burns and mints inside a
  single `unlock()`, netting token deltas before settling.
- **Auto-burn on full range crossing**: when any pool `Swap` moves the pool's
  tick strictly past a resting position's far edge, the worker immediately
  submits `v4CancelLimit` to lock in the fill before price can reverse.

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md).
Market data: [Uniswap v4 Market Data](../market-data/univ4.md).

## Contents

- [Orders](#orders)
- [Fills and Fees](#fills-and-fees)
- [Position and Margin](#position-and-margin)
- [Startup and Shutdown](#startup-and-shutdown)
- [Failures and Recovery](#failures-and-recovery)
- [Configuration](#configuration)
- [Implementation Notes](#implementation-notes)

## Orders

- **IOC swaps**: `Side::Buy` runs `exactOutput` (`amountSpecified > 0` in v4)
  for `quantity` of `currency0`; `Side::Sell` runs `exactInput`
  (`amountSpecified < 0` in v4) for `quantity` of `currency0`. Both cap
  execution at `sqrtPriceLimitX96` converted from `limit_price` net of the
  pool's fee.
- **Limit orders (add-liquidity)**: native Uniswap v4 `modifyLiquidity` has no
  `postOnly` flag, so `MonteClmmExecutor` enforces atomic on-chain post-only
  inside `unlockCallback` by reading `slot0().tick` immediately before adding
  liquidity. Every `Quoter` must set `post_only: true`, and quotes are priced
  on the **pre-fee** pool price grid:
  - `Side::Buy` snaps `tickUpper <= price_tick` on `tick_spacing`, requires
    `tickUpper <= currentTick`, and deposits 100% `currency1`.
  - `Side::Sell` snaps `tickLower >= price_tick` on `tick_spacing`, requires
    `tickLower > currentTick`, and deposits 100% `currency0`.
  - If `currentTick` has already moved inside or across the range when the
    transaction executes, `MonteClmmExecutor` skips the mint and emits
    `LimitRejected(..., REJECT_POST_ONLY_WOULD_CROSS)` on a confirmed receipt
    (rather than reverting, since EVM receipts omit revert reasons), which the
    adapter maps to `RejectReason::PostOnlyWouldCross`.
  - Once resting, if price crosses into and reverses back out of the range
    before the auto-burn transaction lands, the position's fill partially or
    fully unwinds (accrued swap fees are still kept).
- **Client order IDs (`cloid`)**: each order gets a `u64` cloid passed as v4
  position `salt`, enabling pre-ack cancels, atomic `v4ReplaceLimit`, and
  single-`unlock` `v4CancelAll`.

## Fills and Fees

- **Swaps**: `SwapExecuted` reports exact `(amount0, amount1)`. The adapter
  emits pre-fee average execution price and positive `fee_quote`.
- **LP limit orders**: fills are emitted on burn/collect (`LimitCanceled` or
  `LimitReplaced`) using exact realized `(amount0, amount1, fee0, fee1)`.
  Accrued LP fees are reported as a **negative `fee_quote`** (maker rebate).
- **Default simulation fees** (`default_fee_bps` in `crates/venues/src/fees.rs`):
  parsed from the instrument's `_<pips>` suffix (`maker = -pips / 100`,
  `taker = +pips / 100`, e.g. `-5 / +5` bps for `UNIV4.143.MONUSDC_500`).
  In simulation (`QueueModel::Clmm`), recorded fee-inclusive book levels and
  swaps are de-grossed to pre-fee pool prices so resting limit orders match
  live's pre-fee convention and earn the rebate once.

## Position and Margin

- **Spot venue**: `target_base_quantity` is required.
- **Pre-funded executor custody**: trading balances live in `MonteClmmExecutor`
  (`eth_getBalance(executor)` for native `MON` `address(0)`, `balanceOf(executor)`
  for ERC-20s), while EOA gas `MON` is reported separately via `native_balance`.

## Startup and Shutdown

- **Startup**: validates the `PoolKey` against `PoolManager` via
  `univ4::definition::fetch_definition` (refusing hooked or dynamic-fee pools),
  refuses an account with pending transactions, and sweeps any pre-existing
  active positions on the pool via `v4CancelAll` (`resting_at_startup`).
- **Shutdown and fatal errors**: cancels all resting positions via `v4CancelAll`
  (and `sweep_after_fatal` if the venue latches unhealthy).

## Failures and Recovery

- Uses the shared [`evm::transport`](../../../crates/venues/src/evm/transport.rs)
  and [`evm::live`](../../../crates/venues/src/evm/live.rs) worker, polling
  `PoolManager` `Swap` logs filtered to `pool_id` for auto-burn detection.
- Expected market-move refusals (`PostOnlyWouldCross`, `OrderNotLive`) are
  emitted as `LimitRejected` events on confirmed receipts so they never trigger
  revert escalation; unexpected on-chain reverts map to `RejectReason::Reverted`.

## Configuration

```json
{
  "type": "Univ4",
  "instrument": "UNIV4.143.MONUSDC_500",
  "tick_size": 0.00001,
  "currency0": "0x0000000000000000000000000000000000000000",
  "currency1": "0x754704bc059f8c67012fed69bc8a327a5aafb603",
  "fee": 500,
  "tick_spacing": 10,
  "executor_address": "0x...",
  "range_tick_spacings": 1,
  "target_base_quantity": 1000.0
}
```

## Implementation Notes

- Contract: `contracts/MonteClmmExecutor.sol`
- Shared CLMM core: `crates/venues/src/clmm/{math,abi,venue,live}.rs`
- UNIV4 connector & runtime wiring: `crates/venues/src/univ4/oe.rs`,
  `crates/runtime/src/univ4.rs`
- Simulator model: `QueueModel::Clmm` in `crates/simulator/src/simulator/`
