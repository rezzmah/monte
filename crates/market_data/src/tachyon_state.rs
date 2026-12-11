//! Proposed-block logs straight from Conduit Tachyon's push streams.
//!
//! The proposed channel normally fetches each proposed block's logs with
//! `eth_getBlockReceipts` after the node has executed it (see
//! [`crate::onchain::proposed_logs`]). Tachyon pushes the same logs itself:
//!
//! - `stateUpdates` sends a `blockExecuted` item as soon as a block finishes
//!   executing, before the node computes the state root. It carries every log
//!   the watched contracts emitted, with its transaction and log index.
//! - `receivedBlocks` sends the block's raw transactions before execution;
//!   the keccak256 of each is its transaction hash, which `blockExecuted`
//!   leaves out.
//!
//! [`TachyonLogs`] keeps both streams open on their own connections and joins
//! them by block hash into the logs `eth_getBlockReceipts` would have given.
//! It also watches Base's `L1Block` predeploy, which every block's first
//! transaction writes, so every block sends a `blockExecuted` item, and a block
//! with none of the venue's logs is known to have none rather than to be late.
//!
//! When it cannot answer (a block from before it subscribed, a node that is
//! not Tachyon, a dropped item) it says so, and the caller falls back to
//! receipts.
use crate::base_blocks::payload_fields;
use crate::evm_rpc::{EvmRpcClient, RpcLog, parse_hex_u64, to_hex_quantity};
use crate::onchain::proposed_logs::{ProposedBlock, select};
use anyhow::{Context, Result, anyhow, bail};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use sha3::{Digest, Keccak256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

/// Base's `L1Block` predeploy. Every block's first transaction writes it, so
/// watching it makes Tachyon report every block.
pub(crate) const L1_BLOCK: &str = "0x4200000000000000000000000000000000000015";
/// How long to wait for a block's `blockExecuted` item before taking its
/// logs from receipts instead. Tachyon executes a Base block in about 15 ms
/// (p50) and 140 ms (p99) after receiving it.
const EXECUTED_DEADLINE: Duration = Duration::from_millis(300);
/// A stream that has sent nothing for this long is taken for a node that
/// accepted the subscription without serving it. Base makes a block every
/// 200 ms.
const SILENCE: Duration = Duration::from_secs(5);
/// Blocks kept per stream; about a minute of Base blocks.
const BLOCKS_KEPT: usize = 300;
const RECONNECT_DELAY: Duration = Duration::from_secs(1);
/// Tachyon's limit on addresses in one subscription.
const MAX_ADDRESSES: usize = 1024;

/// A log as `blockExecuted` carries it: no block or transaction hash.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExecutedLog {
    transaction_index: String,
    log_index: String,
    address: String,
    topics: Vec<String>,
    data: String,
}

/// What `receivedBlocks` said about a block.
struct Received {
    number: u64,
    timestamp: String,
    transaction_hashes: Vec<String>,
    next_block_cutoff_ns: Option<i64>,
}

/// A block's logs from Tachyon, and the time after which a transaction sent
/// now likely misses the next block.
pub(crate) struct TachyonBlock {
    pub logs: Vec<RpcLog>,
    pub next_block_cutoff_ns: Option<i64>,
}

enum Lookup {
    Ready(TachyonBlock),
    /// Take this block from receipts, with the reason if it is worth logging.
    Receipts(Option<String>),
    /// Its items have not all arrived yet.
    Wait,
}

#[derive(Default)]
struct Cache {
    received: BTreeMap<String, Received>,
    received_order: Vec<String>,
    /// Each block's number and logs, by hash.
    executed: BTreeMap<String, (u64, Vec<ExecutedLog>)>,
    executed_order: Vec<String>,
    /// The lowest block number `stateUpdates` has reported since it last
    /// (re)subscribed: nothing is known about blocks before it.
    first_executed: Option<u64>,
    last_received_item: Option<Instant>,
    last_state_item: Option<Instant>,
}

impl Cache {
    fn remember_received(&mut self, hash: String, block: Received) {
        if self.received.insert(hash.clone(), block).is_none() {
            self.received_order.push(hash);
        }
        trim(&mut self.received, &mut self.received_order);
    }

    fn remember_executed(&mut self, number: u64, hash: String, logs: Vec<ExecutedLog>) {
        self.first_executed.get_or_insert(number);
        if self.executed.insert(hash.clone(), (number, logs)).is_none() {
            self.executed_order.push(hash);
        }
        trim(&mut self.executed, &mut self.executed_order);
    }

    /// What is known about `block`'s logs now.
    fn lookup(&self, now: Instant, block: &ProposedBlock, filters: &[JsonValue]) -> Lookup {
        if !self.live(now) || self.answers_from().is_none_or(|first| block.number < first) {
            return Lookup::Receipts(None);
        }
        let hash = block.hash.to_ascii_lowercase();
        let (Some(received), Some((_, logs))) =
            (self.received.get(&hash), self.executed.get(&hash))
        else {
            // The node executes blocks in order, so once it has reported a
            // later one this one is not coming (a `lagged` gap, say).
            let passed = self
                .executed
                .values()
                .any(|(number, _)| *number > block.number);
            return match passed {
                true => Lookup::Receipts(None),
                false => Lookup::Wait,
            };
        };
        match join(&hash, received, logs) {
            Ok(logs) => Lookup::Ready(TachyonBlock {
                logs: select(logs, filters),
                next_block_cutoff_ns: received.next_block_cutoff_ns,
            }),
            Err(error) => Lookup::Receipts(Some(format!("{error:#}"))),
        }
    }

    /// The oldest block whose `blockExecuted` item is still kept: Tachyon
    /// can answer for it and later blocks.
    fn answers_from(&self) -> Option<u64> {
        self.first_executed?;
        self.executed.values().map(|(number, _)| *number).min()
    }

    /// Whether both streams are serving.
    fn live(&self, now: Instant) -> bool {
        [self.last_received_item, self.last_state_item]
            .iter()
            .all(|seen| seen.is_some_and(|seen| now.duration_since(seen) < SILENCE))
    }
}

fn trim<T>(map: &mut BTreeMap<String, T>, order: &mut Vec<String>) {
    if order.len() > BLOCKS_KEPT {
        for hash in order.drain(..order.len() - BLOCKS_KEPT) {
            map.remove(&hash);
        }
    }
}

struct Shared {
    cache: Mutex<Cache>,
    changed: Notify,
}

/// Tachyon's `receivedBlocks` and `stateUpdates` streams, joined by block
/// hash. Dropping it closes both.
pub(crate) struct TachyonLogs {
    rpc: EvmRpcClient,
    label: &'static str,
    shared: Arc<Shared>,
    received_task: JoinHandle<()>,
    /// The `stateUpdates` subscription, and the addresses it watches besides
    /// [`L1_BLOCK`].
    watching: Mutex<Option<(BTreeSet<String>, JoinHandle<()>)>>,
}

impl Drop for TachyonLogs {
    fn drop(&mut self) {
        self.received_task.abort();
        if let Some((_, task)) = self.watching.lock().expect("watch lock").take() {
            task.abort();
        }
    }
}

impl TachyonLogs {
    /// Open the streams on `rpc`'s websocket.
    pub(crate) fn start(rpc: EvmRpcClient, label: &'static str) -> Self {
        let shared = Arc::new(Shared {
            cache: Mutex::new(Cache::default()),
            changed: Notify::new(),
        });
        let received_task = tokio::spawn(follow(
            rpc.clone(),
            label,
            json!(["receivedBlocks"]),
            shared.clone(),
            on_received,
        ));
        Self {
            rpc,
            label,
            shared,
            received_task,
            watching: Mutex::new(None),
        }
    }

    /// `block`'s logs matching `filters`, in chain order, or `None` when they
    /// should come from receipts instead.
    pub(crate) async fn logs(
        &self,
        filters: &[JsonValue],
        block: &ProposedBlock,
    ) -> Option<TachyonBlock> {
        let addresses = filter_addresses(filters)?;
        if !self.watches(&addresses) {
            self.watch(addresses);
            return None;
        }
        let deadline = Instant::now() + EXECUTED_DEADLINE;
        loop {
            let changed = self.shared.changed.notified();
            let lookup = self.shared.cache.lock().expect("cache lock").lookup(
                Instant::now(),
                block,
                filters,
            );
            match lookup {
                Lookup::Ready(block) => return Some(block),
                Lookup::Receipts(None) => return None,
                Lookup::Receipts(Some(problem)) => {
                    eprintln!(
                        "{}: Tachyon block {} ({}): {problem}; taking its logs from receipts",
                        self.label, block.number, block.hash
                    );
                    return None;
                }
                Lookup::Wait => {}
            }
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                return None;
            }
        }
    }

    /// The oldest block Tachyon can still answer for, if any.
    pub(crate) fn answers_from(&self) -> Option<u64> {
        self.shared.cache.lock().expect("cache lock").answers_from()
    }

    fn watches(&self, addresses: &BTreeSet<String>) -> bool {
        self.watching
            .lock()
            .expect("watch lock")
            .as_ref()
            .is_some_and(|(watched, _)| watched == addresses)
    }

    fn watch(&self, addresses: BTreeSet<String>) {
        let mut watching = self.watching.lock().expect("watch lock");
        if let Some((_, task)) = watching.take() {
            task.abort();
        }
        {
            let mut cache = self.shared.cache.lock().expect("cache lock");
            cache.first_executed = None;
            cache.executed.clear();
            cache.executed_order.clear();
            cache.last_state_item = None;
        }
        let mut watched: Vec<String> = addresses.iter().cloned().collect();
        watched.push(L1_BLOCK.to_owned());
        eprintln!(
            "{}: subscribing to Tachyon stateUpdates for {} addresses",
            self.label,
            watched.len()
        );
        let task = tokio::spawn(follow(
            self.rpc.clone(),
            self.label,
            json!(["stateUpdates", {"addresses": watched}]),
            self.shared.clone(),
            on_state_update,
        ));
        *watching = Some((addresses, task));
    }
}

/// Every address `filters` select, lowercased; `None` when a filter selects
/// by topic alone, or there are more than Tachyon watches at once.
fn filter_addresses(filters: &[JsonValue]) -> Option<BTreeSet<String>> {
    let mut addresses = BTreeSet::new();
    for filter in filters {
        match &filter["address"] {
            JsonValue::String(one) => {
                addresses.insert(one.to_ascii_lowercase());
            }
            JsonValue::Array(many) if !many.is_empty() => {
                for one in many {
                    addresses.insert(one.as_str()?.to_ascii_lowercase());
                }
            }
            _ => return None,
        }
    }
    (!addresses.is_empty() && addresses.len() < MAX_ADDRESSES).then_some(addresses)
}

/// `blockExecuted`'s logs as `eth_getBlockReceipts` gives them, with the
/// transaction hashes from `receivedBlocks`.
fn join(hash: &str, received: &Received, logs: &[ExecutedLog]) -> Result<Vec<RpcLog>> {
    logs.iter()
        .map(|log| {
            let index = usize::try_from(parse_hex_u64(&log.transaction_index)?)?;
            let transaction_hash = received
                .transaction_hashes
                .get(index)
                .with_context(|| format!("no transaction {index} in the received block"))?;
            Ok(RpcLog {
                address: Some(log.address.clone()),
                topics: log.topics.clone(),
                data: log.data.clone(),
                block_number: to_hex_quantity(received.number),
                transaction_index: log.transaction_index.clone(),
                log_index: log.log_index.clone(),
                transaction_hash: transaction_hash.clone(),
                block_hash: Some(hash.to_owned()),
                block_timestamp: Some(received.timestamp.clone()),
                removed: None,
                received_timestamp_ns: None,
            })
        })
        .collect()
}

/// Hold one subscription open, reconnecting, and hand each item to `apply`.
async fn follow(
    rpc: EvmRpcClient,
    label: &'static str,
    params: JsonValue,
    shared: Arc<Shared>,
    apply: fn(&mut Cache, &JsonValue) -> Result<()>,
) {
    let kind = params[0].as_str().unwrap_or("?").to_owned();
    loop {
        match rpc.subscribe(params.clone()).await {
            Ok((mut socket, subscription)) => {
                eprintln!("{label}: subscribed to Tachyon {kind}");
                while let Some(message) = socket.next().await {
                    let text = match message {
                        Ok(Message::Text(text)) => text,
                        Ok(Message::Close(_)) | Err(_) => break,
                        Ok(_) => continue,
                    };
                    let Ok(value) = serde_json::from_str::<JsonValue>(&text) else {
                        continue;
                    };
                    if value["params"]["subscription"].as_str() != Some(subscription.as_str()) {
                        continue;
                    }
                    let mut cache = shared.cache.lock().expect("cache lock");
                    if let Err(error) = apply(&mut cache, &value["params"]["result"]) {
                        eprintln!("{label}: Tachyon {kind} item skipped: {error:#}");
                    }
                    drop(cache);
                    shared.changed.notify_waiters();
                }
                eprintln!("{label}: Tachyon {kind} stream lost; reconnecting");
            }
            Err(error) if format!("{error:#}").contains("eth_subscribe failed") => {
                eprintln!(
                    "{label}: Tachyon {kind} unavailable ({error:#}), so this is not a Conduit \
                     Tachyon node; proposed blocks take their logs from receipts"
                );
                return;
            }
            Err(error) => {
                eprintln!("{label}: Tachyon {kind} connect failed: {error:#}");
            }
        }
        tokio::time::sleep(RECONNECT_DELAY).await;
    }
}

fn on_received(cache: &mut Cache, item: &JsonValue) -> Result<()> {
    cache.last_received_item = Some(Instant::now());
    if item.get("type").is_some() {
        // `lagged`: the skipped blocks fall back to receipts.
        return Ok(());
    }
    let (hash, block) = parse_received(item)?;
    cache.remember_received(hash, block);
    Ok(())
}

fn parse_received(item: &JsonValue) -> Result<(String, Received)> {
    let payload = payload_fields(&item["executionPayload"])
        .ok_or_else(|| anyhow!("receivedBlocks item without a payload"))?;
    let field = |name: &str| {
        payload[name]
            .as_str()
            .with_context(|| format!("receivedBlocks payload without {name}"))
    };
    let transaction_hashes = payload["transactions"]
        .as_array()
        .context("receivedBlocks payload without transactions")?
        .iter()
        .map(|raw| {
            let raw = raw.as_str().context("transaction is not a string")?;
            let bytes =
                hex::decode(raw.trim_start_matches("0x")).context("transaction is not hex")?;
            Ok(format!("0x{}", hex::encode(Keccak256::digest(bytes))))
        })
        .collect::<Result<_>>()?;
    let next_block_cutoff_ns = item["nextBlockCutoffUnixNanos"]
        .as_str()
        .map(parse_hex_u64)
        .transpose()?
        .and_then(|ns| i64::try_from(ns).ok());
    Ok((
        field("blockHash")?.to_ascii_lowercase(),
        Received {
            number: parse_hex_u64(field("blockNumber")?)?,
            timestamp: field("timestamp")?.to_owned(),
            transaction_hashes,
            next_block_cutoff_ns,
        },
    ))
}

fn on_state_update(cache: &mut Cache, item: &JsonValue) -> Result<()> {
    cache.last_state_item = Some(Instant::now());
    match item["type"].as_str() {
        Some("blockExecuted") => {
            let number = parse_hex_u64(
                item["block"]["number"]
                    .as_str()
                    .context("blockExecuted without block.number")?,
            )?;
            let hash = item["block"]["hash"]
                .as_str()
                .context("blockExecuted without block.hash")?
                .to_ascii_lowercase();
            let logs: Vec<ExecutedLog> =
                serde_json::from_value(item["logs"].clone()).context("blockExecuted logs")?;
            cache.remember_executed(number, hash, logs);
        }
        Some("blockStateRoot") if item["stateRootMatches"] == JsonValue::Bool(false) => {
            // The block will not become final: forget it, so it falls back
            // to receipts and the finalized path catches the difference.
            if let Some(hash) = item["block"]["hash"].as_str() {
                cache.executed.remove(&hash.to_ascii_lowercase());
            }
        }
        Some("blockAborted") => {
            if let Some(hash) = item["block"]["hash"].as_str() {
                cache.executed.remove(&hash.to_ascii_lowercase());
            }
        }
        Some("lagged") => {
            // An item may be missing: blocks seen from here on are complete
            // again, since each `blockExecuted` holds its whole block.
        }
        Some(_) => {}
        None => bail!("stateUpdates item without a type"),
    }
    Ok(())
}

#[cfg(test)]
#[path = "tachyon_state_tests.rs"]
mod tests;
