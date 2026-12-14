---
name: using-conduit-tachyon
description: Connect monte's Base recorders and order entry to a Conduit Tachyon node over Private Service Connect, record Uniswap v3/v4 and Aerodrome Slipstream pools on Base, and check that the proposed channel is fed from Tachyon's streams.
---

# Using Conduit Tachyon on Base

[Conduit Tachyon](https://docs.conduit.xyz/rpc-nodes/guides/conduit-tachyon)
is a low-latency Base node. In monte it is not a venue: it is the RPC behind
`BASE_RPC_URL` and `BASE_RPC_WEBSOCKET_URL`. With it, the on-chain recorders
for `UNIV3.8453.*`, `UNIV4.8453.*`, and `SLIPSTREAM.8453.*` announce blocks
from `receivedBlocks`, take pool logs from `stateUpdates` `blockExecuted`, and
report the time left before each next-block cutoff. Order entry on Base sends
through the same node.

[The Conduit Tachyon page](../../docs/venues/market-data/conduit-tachyon.md)
is the source of truth for how Base maps onto the on-chain engine; this skill
orders the steps.

## Rules for the agent

- **Getting access is a human step.** Tachyon is reached from the user's own
  GCP project in `us-east4` through a Private Service Connect endpoint that
  Conduit accepts. Never create GCP resources, accept terms, or contact
  Conduit for the user. Give them [Step 1](#step-1-get-an-endpoint-the-user-does-this)
  and wait for the endpoint's IP.
- **Run on a host that can reach the endpoint.** A PSC address is private: it
  answers only from the user's VPC, so run from a VM in that VPC, ideally in
  `us-east4`. From anywhere else every request times out.
- **Never print or commit secrets.** Base order entry needs a private key;
  never echo it or put it in a command line. The PSC IP is not a secret but
  belongs in the user's env, not in committed config.
- **Do not send live transactions** unless the user asked for live trading
  with stated limits. Recording and shadow runs send nothing.

## Step 1: get an endpoint (the user does this)

1. The user asks Conduit for Tachyon access and gives the GCP project ID to
   allow.
2. They create a PSC endpoint in `us-east4` to the service attachment Conduit
   provides, following
   [Conduit's guide](https://docs.conduit.xyz/rpc-nodes/guides/conduit-tachyon).
3. From a VM in the same VPC, check it answers with Base's chain ID (`0x2105`):

   ```bash
   curl -s -X POST -H 'content-type: application/json' \
     --data '{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}' \
     http://<PSC_ENDPOINT_IP>:8545
   ```

## Step 2: record a Base pool

Write one instruments file per venue; every entry in a file names the same
chain:

```bash
export DATA=~/monte-data
echo '{"instruments": [{"chain_id": 8453, "pool_address": "0xd0b53D9277642d899DF5C87A3966A349A798F224", "comment": "UNIV3.8453.ETHUSDC_500"}]}' > $DATA/base-univ3.json
BASE_RPC_URL=http://<PSC_ENDPOINT_IP>:8545 \
BASE_RPC_WEBSOCKET_URL=ws://<PSC_ENDPOINT_IP>:8546 \
MARKET_DATA_ROOT=$DATA MARKET_DATA_RECORDED_INSTRUMENTS=$DATA/base-univ3.json \
MARKET_DATA_SEGMENT_SPOOL=none RUN_SECONDS=300 \
  cargo run -q --release -p monte-market-data-recorder --bin univ3_recorder
```

Use `univ4_recorder` for v4 pools and `slipstream_recorder` for Aerodrome
pools, each with its own file.

## Step 3: check the proposed channel

Every 30 s the recorder prints a line such as:

```text
UNIV3: proposed channel through block N: 14 blocks from Tachyon stateUpdates, 1 from receipts; time left before the next-block cutoff when published: p10 …, p50 …, p90 …
```

Report, from at least five minutes after startup:

- **Source share:** blocks from Tachyon stateUpdates against blocks from
  receipts. Nearly all should come from Tachyon once caught up.
- **Cutoff margin:** p10, p50, and p90 of the time left before the next-block
  cutoff. This is the budget a strategy has to react and still land in the
  next block.
- **Reorgs and resyncs:** any log line saying a proposed block was abandoned
  or the channel resynced.

## Step 4: use it in a strategy

Set `"onchain_blocks": "proposed"` in the strategy's `runtime.json` (see
[Proposed Blocks](../../docs/operations/live-strategies.md#proposed-blocks));
the `default` channel follows Base's `safe` head, 30 s or more behind the
tip. For order entry, the Base venues read `BASE_RPC_URL`, so pointing it at
Tachyon sends through it.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| Requests time out | The host is not in the VPC with the PSC endpoint, or Conduit has not accepted the project yet. |
| `unsupported BASE_RPC_URL scheme http://: use https://` | Only private or loopback IPv4 addresses take `http://`. Use the PSC IP, not a hostname. |
| Every block "from receipts" | The node is not Tachyon or `stateUpdates` is not reaching the recorder; check `BASE_RPC_WEBSOCKET_URL` points at port 8546 on the same IP. |
| Seeding a pool fails with rate-limit errors | Not Tachyon: a public RPC refused the batched `eth_getStorageAt` reads. |
| `default` channel far behind the tip | Expected on Base: it follows the `safe` head. Use the `proposed` channel. |

## Deliver

The pools and venues, the window recorded, the source share and cutoff
margins from Step 3, any resyncs, and what you could not run and why. Never a
private key.
