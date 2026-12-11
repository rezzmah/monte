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

## How each Tachyon stream is used

| Tachyon primitive | What Monte does with it |
| --- | --- |
| `receivedBlocks` | Announces each block as proposed the moment the node has checked the sequencer's signature. Its raw transactions give every log its transaction hash (keccak256 of the raw bytes). |
| `stateUpdates` `blockExecuted` | Carries the watched pools' logs as soon as the block finishes executing, before the state root. The proposed channel applies them to the book and publishes, with no RPC round trip. Monte also watches Base's `L1Block` predeploy, which every block writes, so a block without pool logs is known to be empty at once instead of timing out. |
| `nextBlockCutoffUnixNanos` | Reported by the recorder every 30 s as the time left, when each block's update was published, before a transaction sent then would miss the next block. |
| `eth_sendRawTransactionSync` / `eth_sendRawTransaction` | Order entry signs for chain 8453 and sends through the node, which forwards to Base's sequencer and returns the receipt once the node executes the block. |

The proposed channel falls back to `eth_getBlockReceipts` for any block
Tachyon cannot answer: blocks from before it subscribed, a `lagged` gap, a
failed state root, or a node that is not Tachyon. Every proposed block is
still checked against the settled path when it goes `safe`, so a wrong
answer resyncs the channel rather than leaving a wrong book.

At startup the channel builds from the `safe` head, which is hundreds of
blocks behind the tip. It fills that gap from block headers and one
`eth_getLogs` range per 100 blocks, so it reaches the tip in seconds instead
of waiting for the `safe` head to pass the first block it received.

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

## Trade on Base

`examples/base-tachyon/` holds a small cross-venue strategy: an Aggressor
that takes `UNIV3.8453.ETHUSDC_500` whenever its book is more than 15 bps
through Coinbase's ETH-USD midpoint, reading the Uniswap pool from the
proposed channel.

1. Record both feeds into a local NATS server (`nats-server -a 127.0.0.1`):

   ```bash
   export MARKET_DATA_NATS_URL=nats://127.0.0.1:4222 MARKET_DATA_SEGMENT_SPOOL=none
   BASE_RPC_URL=http://<PSC_ENDPOINT_IP>:8545 BASE_RPC_WEBSOCKET_URL=ws://<PSC_ENDPOINT_IP>:8546 \
     MARKET_DATA_ROOT=/data/md MARKET_DATA_RECORDED_INSTRUMENTS=examples/base-tachyon/univ3-instruments.json \
     univ3_recorder &
   MARKET_DATA_ROOT=/data/md MARKET_DATA_RECORDED_INSTRUMENTS=examples/base-tachyon/coinbase-instruments.json \
     coinbase_recorder &
   ```

2. Run the strategy in shadow mode, which sends nothing:

   ```bash
   monte_bot --config examples/base-tachyon/runtime.json \
     --strategy examples/base-tachyon/strategy.json --prod-strategy-id 0 \
     --shadow-live --nats-url nats://127.0.0.1:4222 --output-dir /data/out
   ```

3. To trade, deploy `contracts/MonteClmmExecutor.sol` on Base with your
   address as owner and Base's v4 pool manager
   (`0x498581ff718922c3f8e6a244956af099b2652b2b`), fund it with WETH and USDC,
   set its address as `executor_address` in `runtime.json`, copy
   `secrets.env.example` to `secrets.env`, and follow
   [Running Live Strategies](../../operations/live-strategies.md) with
   `--live --secrets-env secrets.env`. Order entry reads the chain from
   `RPC_URL`, and accepts plain `http://` only for a private address such as
   the Tachyon endpoint.

## Not done yet

- Book updates come once per block, from `blockExecuted`. Tachyon's
  `transactionState` items arrive after each transaction, earlier still, but
  carry storage diffs rather than logs; building the book from them is the
  next step.
- Order entry does not read `nextBlockCutoffUnixNanos` yet, so it cannot
  skip a send that would miss the next block.
- The Data Dashboard, deployment config, and `instrument-metadata.json` know
  nothing about Base.
