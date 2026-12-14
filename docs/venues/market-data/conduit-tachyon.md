# Conduit Tachyon (Base)

[Conduit Tachyon](https://docs.conduit.xyz/rpc-nodes/guides/conduit-tachyon)
is a low-latency Base node. Point `BASE_RPC_URL` and `BASE_RPC_WEBSOCKET_URL`
at it and every on-chain recorder on Base, [UNIV3](univ3.md),
[UNIV4](univ4.md), and [SLIPSTREAM](slipstream.md) (Aerodrome), publishes
the `proposed` channel from Tachyon's push streams instead of polling
receipts, and order entry sends through Tachyon to Base's sequencer. It is a
transport for those venues, not a venue of its own: instrument IDs, archives,
and replay are unchanged.

Getting started: get a Tachyon endpoint from Conduit, then
[record](#record-base-pools-through-tachyon). Coding agents can follow
[`skills/using-conduit-tachyon`](../../../skills/using-conduit-tachyon/SKILL.md).

| | |
| --- | --- |
| **Venues** | `UNIV3.8453.*`, `UNIV4.8453.*`, `SLIPSTREAM.8453.*` |
| **Access** | A Conduit Tachyon endpoint, reached from a GCP project in `us-east4` over Private Service Connect: `http://<PSC_ENDPOINT_IP>:8545` and `ws://<PSC_ENDPOINT_IP>:8546` |
| **Without Tachyon** | Every Base RPC still works: the recorder announces blocks from `newHeads` and fetches proposed logs with `eth_getBlockReceipts` |
| **Channels** | `proposed`: Tachyon blocks as soon as the node executes them · `default` and the archive: Base's `safe` head |
| **Order entry** | Unchanged venues; `BASE_RPC_URL` pointed at Tachyon sends through it (`eth_sendRawTransactionSync`) |

## How Base maps onto the on-chain engine

| Engine concept | Monad | Base |
| --- | --- | --- |
| Proposed block (the `proposed` channel) | `monadNewHeads` `Proposed` | Tachyon `receivedBlocks`: the sequencer-signed block, before the node executes it; `newHeads` (after execution) on other RPCs |
| Finalized block (the archive and the `default` channel) | `monadNewHeads` `Finalized`, about 0.6 s after proposal | The `safe` head, polled every 500 ms: derived from L1 data, typically 30 s or more behind the tip |
| Abandoned proposal | Another block finalizes at its height | A received block's height goes `safe` with a different hash (a sequencer reorg) |

A strategy that wants Tachyon's early blocks reads the `proposed` channel
(`"onchain_blocks": "proposed"` in its `runtime.json`; see
[Proposed Blocks](../../operations/live-strategies.md#proposed-blocks)). The
`default` channel carries settled blocks only, so on Base it runs well behind
the chain tip.

## How each Tachyon stream is used

| Tachyon stream | What monte does with it |
| --- | --- |
| `receivedBlocks` | Announces each block as proposed the moment the node has checked the sequencer's signature. Its raw transactions give every log its transaction hash (keccak256 of the raw bytes). |
| `stateUpdates` `blockExecuted` | Carries the watched pools' logs as soon as the block finishes executing, before the state root. The proposed channel applies them to the book and publishes with no RPC round trip. monte also watches Base's `L1Block` predeploy (`0x4200…0015`), which every block writes, so a block without pool logs is known to be empty at once instead of timing out. |
| `nextBlockCutoffUnixNanos` | The recorder logs every 30 s how much time was left, when each block's update was published, before a transaction sent then would miss the next block. |
| `eth_sendRawTransactionSync` | Order entry signs for chain `8453` and sends through the node, which forwards to Base's sequencer and returns the receipt once it executes the block. |

The proposed channel falls back to `eth_getBlockReceipts` for any block
Tachyon cannot answer: blocks from before it subscribed, a `lagged` gap, a
failed state root, or a node that is not Tachyon. Every proposed block is
still checked against the settled path when it goes `safe`, so a wrong
answer resyncs the channel rather than leaving a wrong book.

At startup the channel builds from the `safe` head, hundreds of blocks behind
the tip. It fills that gap from block headers and one `eth_getLogs` range per
100 blocks, so it reaches the tip in seconds instead of waiting for the
`safe` head to pass the first block it received.

## Record Base pools through Tachyon

List pools by chain and address in the recorded instruments file. Every
entry in one file must name the same chain:

```json
{"instruments": [
  {"chain_id": 8453, "pool_address": "0xd0b53D9277642d899DF5C87A3966A349A798F224", "comment": "UNIV3.8453.ETHUSDC_500"}
]}
```

Then run the venue's recorder on a VM in `us-east4` with the Tachyon endpoint:

```bash
BASE_RPC_URL=http://<PSC_ENDPOINT_IP>:8545 \
BASE_RPC_WEBSOCKET_URL=ws://<PSC_ENDPOINT_IP>:8546 \
MARKET_DATA_ROOT=/data/market-data \
MARKET_DATA_RECORDED_INSTRUMENTS=instruments.json \
MARKET_DATA_SEGMENT_SPOOL=none \
  cargo run -q --release -p monte-market-data-recorder --bin univ3_recorder
```

Aerodrome uses `slipstream_recorder` with Slipstream pools in its own
instruments file, such as WETH/USDC `0xb2cc224c1c9fee385f8ad6a55b4d94e92359dc59`
(`SLIPSTREAM.8453.ETHUSDC_100`). Run one recorder per venue against the same
endpoint.

`BASE_RPC_URL` accepts plain `http://` because the endpoint is a private
address: every `*_RPC_URL` now takes `http://` to a private or loopback IPv4
address, and still requires `https://` for any public host.

Without Tachyon, leave `BASE_RPC_URL` unset to use `mainnet.base.org`, or set
a provider that allows batched `eth_getStorageAt`: seeding a pool reads its
tick map in batches of 100 slots, which `mainnet.base.org`'s rate limit can
refuse.

## Check it is working

The recorder logs one line every 30 s for the proposed channel:

```text
UNIV3: proposed channel through block 39151234: 14 blocks from Tachyon stateUpdates, 1 from receipts; time left before the next-block cutoff when published: p10 …, p50 …, p90 …
```

- **Blocks from Tachyon stateUpdates** should be nearly all of them once it
  has caught up. A steady share from receipts means `stateUpdates` is not
  reaching the recorder.
- **Time left before the next-block cutoff** is how long a strategy has to
  react to the update and still land a transaction in the next block.

## Latency

This page does not publish its own measurements. Conduit's
[benchmarks](https://docs.conduit.xyz/rpc-nodes/guides/conduit-tachyon/benchmarks)
compare Tachyon's block delivery with BlockRazor's block stream and report
`stateCalls` and submission timings; the cutoff margin above is the number to
compare on your own host.
