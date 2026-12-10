# Uniswap on Base, through Conduit Tachyon

This fork records Uniswap v3 and v4 pools on Base mainnet (chain `8453`) with
the same recorders, archive, and live stream as Monad's
([UNIV3](univ3.md), [UNIV4](univ4.md)). It reads blocks early from
[Conduit Tachyon](https://docs.conduit.xyz/rpc-nodes/guides/conduit-tachyon),
a low-latency Base node, and works against any Base RPC without it.

## How Base maps onto the on-chain engine

| Engine concept | Monad | Base |
| --- | --- | --- |
| Proposed block (feeds the `proposed` channel) | `monadNewHeads` `Proposed` | Tachyon `receivedBlocks`: the sequencer-signed block, before the node executes it; `newHeads` (after execution) on other RPCs |
| Finalized block (feeds the archive and the `default` channel) | `monadNewHeads` `Finalized`, ~0.6 s after proposal | The `safe` head, polled every 500 ms: derived from L1 data, typically 30 s or more behind |
| Abandoned proposal | Another block finalizes at its height | A received block's height goes `safe` with a different hash (a sequencer reorg) |
| Native token | `MON` / WMON | `ETH` / WETH (`0x4200…0006`) |
| Uniswap v3 factory | `0x204f…0498` | `0x3312…fdfd` |
| Uniswap v4 pool manager | `0x188d…ea8e` | `0x4985…2b2b` |

A strategy that wants Tachyon's early blocks reads the `proposed` channel
(`onchain_blocks` in its `runtime.json`). The `default` channel stays on
settled blocks only, so it runs well behind the chain tip on Base.

## Record a pool

List pools by chain and address in the recorded instruments file:

```json
{"instruments": [{"chain_id": 8453, "pool_address": "0xd0b53D9277642d899DF5C87A3966A349A798F224", "comment": "UNIV3.8453.ETHUSDC_500"}]}
```

Then point the recorder at Base. With Tachyon, from a VM in `us-east4-a`
connected over Private Service Connect:

```bash
BASE_RPC_URL=http://<PSC_ENDPOINT_IP>:8545 \
BASE_RPC_WEBSOCKET_URL=ws://<PSC_ENDPOINT_IP>:8546 \
MARKET_DATA_ROOT=/data/market-data \
MARKET_DATA_RECORDED_INSTRUMENTS=instruments.json \
MARKET_DATA_SEGMENT_SPOOL=none \
univ3_recorder
```

Without Tachyon, leave `BASE_RPC_URL` unset to use `mainnet.base.org`, or set
a provider that allows batched `eth_getStorageAt`: seeding a pool reads its
whole tick map in batches of 100 slots, which `mainnet.base.org`'s 25
requests per second limit refuses. The recorder notices that a node does not
serve `receivedBlocks` and announces blocks from `newHeads` instead.

## Not done yet

- Proposed-channel logs still come from `eth_getBlockReceipts`. Tachyon's
  `stateUpdates` `blockExecuted` item carries the watched pools' logs before
  the node computes the state root, which would save that round trip.
- Order entry on Base (`crates/venues/src/univ3/oe.rs`, `univ4/oe.rs`) still
  assumes Monad. Sending through Tachyon's `eth_sendRawTransaction`, and
  timing sends against `nextBlockCutoffUnixNanos`, is the next step.
- The Data Dashboard, deployment config, and `instrument-metadata.json` know
  nothing about Base.
