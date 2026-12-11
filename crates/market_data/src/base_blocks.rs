//! Base block lifecycle from Conduit Tachyon's `receivedBlocks` subscription.
//!
//! Base has no consensus stages to announce: its sequencer signs each block
//! and gossips it, and the block becomes `safe` once its batch is derived
//! from L1 data, tens of seconds later. [`BaseBlockTracker`] reports the same
//! [`BlockEvent`]s [`crate::monad_blocks::MonadBlockTracker`] does, so the
//! on-chain engine follows Base unchanged:
//!
//! - **Proposed**: each block Tachyon's `receivedBlocks` sends, as soon as
//!   the node has checked the sequencer's signature and before it executes
//!   the block. Its logs then come from the block's receipts, which the
//!   proposed channel fetches as for Monad (see
//!   [`crate::onchain::proposed_logs`]).
//! - **Finalized**: the `safe` head, polled over RPC. Archive writers act only
//!   on these, so nothing they record can be reorganized away.
//! - **Abandoned**: a received block whose height then went `safe` with a
//!   different hash, which a sequencer reorg causes.
//!
//! Without `receivedBlocks` (a public Base RPC), the tracker announces each
//! `newHeads` block instead, which arrives after the node has executed it.
use crate::evm_rpc::{EvmRpcClient, NewHeadsWebSocket, parse_hex_u64};
use crate::monad_blocks::{BlockEvent, CommitState, MonadHead};
use anyhow::{Context, Result, anyhow};
use futures_util::{FutureExt, StreamExt};
use serde_json::{Value as JsonValue, json};
use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

/// How often the `safe` head is read. Base's safe head moves in steps, as
/// each batch is derived, so polling faster only finds the same block.
const SAFE_POLL_INTERVAL: Duration = Duration::from_millis(500);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(30);
/// Received heights kept while waiting for them to go `safe`; a few minutes
/// of 200 ms blocks.
const PROPOSALS_KEPT: usize = 4_096;
/// How long a `receivedBlocks` subscription may stay silent before the
/// tracker takes it for a node that accepts the subscription without serving
/// it (some public Base RPCs do) and falls back to `newHeads`. Base makes a
/// block every 200 ms.
const RECEIVED_BLOCKS_SILENCE: Duration = Duration::from_secs(5);

/// Which subscription announces new blocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Feed {
    /// Tachyon's `receivedBlocks`: blocks before execution.
    ReceivedBlocks,
    /// Standard `newHeads`: blocks after execution.
    NewHeads,
}

impl Feed {
    fn params(self) -> JsonValue {
        match self {
            Self::ReceivedBlocks => json!(["receivedBlocks"]),
            Self::NewHeads => json!(["newHeads"]),
        }
    }
}

/// Parse one websocket text frame from `feed`'s subscription into a head;
/// `None` for anything else, including Tachyon's `lagged` notices, after
/// which the skipped blocks are taken from the finalized path.
fn parse_head(text: &str, subscription: &str, feed: Feed) -> Result<Option<MonadHead>> {
    let value: JsonValue =
        serde_json::from_str(text).with_context(|| format!("invalid websocket message: {text}"))?;
    if value.get("method").and_then(JsonValue::as_str) != Some("eth_subscription")
        || value["params"]["subscription"].as_str() != Some(subscription)
    {
        return Ok(None);
    }
    let result = &value["params"]["result"];
    if result.get("type").is_some() {
        return Ok(None);
    }
    let header = match feed {
        Feed::ReceivedBlocks => payload_fields(&result["executionPayload"])
            .with_context(|| format!("receivedBlocks item without a payload: {text}"))?,
        Feed::NewHeads => result,
    };
    let field = |name: &str| -> Result<&str> {
        header[name]
            .as_str()
            .with_context(|| format!("block without {name}: {text}"))
    };
    let hash = match feed {
        Feed::ReceivedBlocks => field("blockHash")?,
        Feed::NewHeads => field("hash")?,
    };
    let number = match feed {
        Feed::ReceivedBlocks => field("blockNumber")?,
        Feed::NewHeads => field("number")?,
    };
    Ok(Some(MonadHead {
        number: parse_hex_u64(number)?,
        // Base has one block per height unless the sequencer reorgs, so the
        // hash identifies a proposal.
        block_id: hash.to_owned(),
        hash: hash.to_owned(),
        parent_hash: field("parentHash")?.to_owned(),
        timestamp_s: parse_hex_u64(field("timestamp")?)?,
        state: CommitState::Proposed,
        logs_bloom: header["logsBloom"].as_str().map(str::to_owned),
    }))
}

/// The object holding a payload's block fields: some Engine API payload
/// versions nest them one level deeper (`payloadInner`, `executionPayload`).
pub(crate) fn payload_fields(payload: &JsonValue) -> Option<&JsonValue> {
    if payload.get("blockNumber").is_some() {
        return Some(payload);
    }
    payload
        .as_object()?
        .values()
        .find_map(|inner| inner.is_object().then(|| payload_fields(inner)).flatten())
}

/// Turns received blocks and `safe` heads into proposal, finalization, and
/// abandonment events.
#[derive(Default)]
struct Lifecycle {
    finalized: Option<MonadHead>,
    /// Received hashes above the finalized height, by number.
    proposals: BTreeMap<u64, Vec<String>>,
}

impl Lifecycle {
    fn observe_proposed(&mut self, head: MonadHead) -> Option<BlockEvent> {
        if self
            .finalized
            .as_ref()
            .is_some_and(|finalized| head.number <= finalized.number)
        {
            return None;
        }
        let hashes = self.proposals.entry(head.number).or_default();
        if hashes.contains(&head.hash) {
            return None;
        }
        hashes.push(head.hash.clone());
        while self.proposals.len() > PROPOSALS_KEPT {
            self.proposals.pop_first();
        }
        Some(BlockEvent::Proposed(head))
    }

    fn observe_finalized(&mut self, number: u64, hash: String) -> Vec<BlockEvent> {
        if self
            .finalized
            .as_ref()
            .is_some_and(|finalized| number <= finalized.number)
        {
            return Vec::new();
        }
        let resolved = self.proposals.split_off(&(number + 1));
        let settled = std::mem::replace(&mut self.proposals, resolved);
        let mut events: Vec<BlockEvent> = settled
            .get(&number)
            .into_iter()
            .flatten()
            .filter(|seen| !seen.eq_ignore_ascii_case(&hash))
            .map(|seen| BlockEvent::Abandoned {
                number,
                block_id: seen.clone(),
            })
            .collect();
        let head = MonadHead {
            number,
            block_id: String::new(),
            hash,
            parent_hash: String::new(),
            timestamp_s: 0,
            state: CommitState::Finalized,
            logs_bloom: None,
        };
        self.finalized = Some(head.clone());
        events.push(BlockEvent::Finalized(head));
        events
    }
}

enum Source {
    Disconnected,
    Subscribed {
        socket: Box<NewHeadsWebSocket>,
        subscription: String,
    },
    /// No websocket: only `safe` heads, by polling.
    Polling,
}

/// Follows Base's blocks: received blocks over a websocket, reconnecting with
/// backoff, and the `safe` head by polling. The RPC's
/// [`EvmRpcClient::finalized_head`] must read `safe`.
pub struct BaseBlockTracker {
    rpc: EvmRpcClient,
    label: &'static str,
    feed: Feed,
    source: Source,
    lifecycle: Lifecycle,
    pending: VecDeque<BlockEvent>,
    next_poll: Instant,
    reconnect_delay: Duration,
    /// When the subscription last delivered a block, or was opened.
    last_block: Instant,
}

impl BaseBlockTracker {
    pub fn new(rpc: EvmRpcClient, label: &'static str) -> Self {
        let source = match rpc.has_websocket() {
            true => Source::Disconnected,
            false => Source::Polling,
        };
        Self {
            rpc,
            label,
            feed: Feed::ReceivedBlocks,
            source,
            lifecycle: Lifecycle::default(),
            pending: VecDeque::new(),
            next_poll: Instant::now(),
            reconnect_delay: Duration::from_secs(1),
            last_block: Instant::now(),
        }
    }

    /// Latest `safe` block seen so far.
    pub fn finalized(&self) -> Option<&MonadHead> {
        self.lifecycle.finalized.as_ref()
    }

    /// Wait for the `safe` height to pass `after` and return the newest one
    /// known.
    pub async fn finalized_after(&mut self, after: u64) -> Result<u64> {
        loop {
            if let Some(head) = self.finalized()
                && head.number > after
            {
                while self.take_ready_event()?.is_some() {}
                return Ok(self.finalized().expect("finalized above").number);
            }
            self.next_event().await?;
        }
    }

    /// Next lifecycle event. Cancel-safe, so it can sit in a
    /// `tokio::select!` beside a receipts fetch.
    pub async fn next_event(&mut self) -> Result<BlockEvent> {
        loop {
            if let Some(event) = self.pending.pop_front() {
                return Ok(event);
            }
            if matches!(self.source, Source::Disconnected) {
                self.connect().await?;
                continue;
            }
            let poll_at = self.next_poll;
            let message = match &mut self.source {
                Source::Subscribed { socket, .. } => {
                    tokio::select! {
                        message = socket.next() => Some(message),
                        () = tokio::time::sleep_until(poll_at) => None,
                    }
                }
                _ => {
                    tokio::time::sleep_until(poll_at).await;
                    None
                }
            };
            match message {
                Some(message) => self.apply_message(message)?,
                None => self.poll_safe().await?,
            }
        }
    }

    /// Every event available without waiting, in order.
    pub fn ready_events(&mut self) -> Result<Vec<BlockEvent>> {
        let mut events = Vec::new();
        while let Some(event) = self.take_ready_event()? {
            events.push(event);
        }
        Ok(events)
    }

    fn take_ready_event(&mut self) -> Result<Option<BlockEvent>> {
        loop {
            if let Some(event) = self.pending.pop_front() {
                return Ok(Some(event));
            }
            let Source::Subscribed { socket, .. } = &mut self.source else {
                return Ok(None);
            };
            let Some(message) = socket.next().now_or_never() else {
                return Ok(None);
            };
            self.apply_message(message)?;
        }
    }

    async fn poll_safe(&mut self) -> Result<()> {
        self.next_poll = Instant::now() + SAFE_POLL_INTERVAL;
        // Blocks may be queued unread while the caller was busy, for example
        // recording a catch-up; read them before calling the feed silent.
        while let Source::Subscribed { socket, .. } = &mut self.source
            && let Some(message) = socket.next().now_or_never()
        {
            self.apply_message(message)?;
        }
        if self.feed == Feed::ReceivedBlocks
            && matches!(self.source, Source::Subscribed { .. })
            && self.last_block.elapsed() > RECEIVED_BLOCKS_SILENCE
        {
            eprintln!(
                "{}: receivedBlocks sent nothing for {RECEIVED_BLOCKS_SILENCE:?}, so this is \
                 not a Conduit Tachyon node; announcing blocks from newHeads, after execution",
                self.label
            );
            self.feed = Feed::NewHeads;
            self.source = Source::Disconnected;
        }
        let (number, hash) = self.rpc.finalized_head().await?;
        let events = self.lifecycle.observe_finalized(number, hash);
        for event in &events {
            if let BlockEvent::Abandoned { number, block_id } = event {
                eprintln!(
                    "{}: received block {number} ({block_id}) went safe with another hash",
                    self.label
                );
            }
        }
        self.pending.extend(events);
        Ok(())
    }

    fn apply_message(
        &mut self,
        message: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    ) -> Result<()> {
        let Source::Subscribed { subscription, .. } = &self.source else {
            return Ok(());
        };
        let lost = match message {
            Some(Ok(Message::Text(text))) => {
                if let Some(head) = parse_head(&text, subscription, self.feed)? {
                    self.reconnect_delay = Duration::from_secs(1);
                    self.last_block = Instant::now();
                    self.pending.extend(self.lifecycle.observe_proposed(head));
                }
                None
            }
            Some(Ok(Message::Close(frame))) => Some(anyhow!("closed: {frame:?}")),
            Some(Ok(_)) => None,
            Some(Err(error)) => Some(error.into()),
            None => Some(anyhow!("stream ended")),
        };
        if let Some(error) = lost {
            eprintln!("{}: {:?} websocket lost: {error:#}", self.label, self.feed);
            self.source = Source::Disconnected;
        }
        Ok(())
    }

    async fn connect(&mut self) -> Result<()> {
        match self.rpc.subscribe(self.feed.params()).await {
            Ok((socket, subscription)) => {
                eprintln!("{}: subscribed to {:?}", self.label, self.feed);
                self.last_block = Instant::now();
                self.source = Source::Subscribed {
                    socket: Box::new(socket),
                    subscription,
                };
            }
            Err(error)
                if self.feed == Feed::ReceivedBlocks
                    && format!("{error:#}").contains("eth_subscribe failed") =>
            {
                eprintln!(
                    "{}: receivedBlocks unavailable ({error:#}), so this is not a Conduit \
                     Tachyon node; announcing blocks from newHeads, after execution",
                    self.label
                );
                self.feed = Feed::NewHeads;
            }
            Err(error) if format!("{error:#}").contains("eth_subscribe failed") => {
                eprintln!(
                    "{}: newHeads unavailable ({error:#}); polling the safe block",
                    self.label
                );
                self.source = Source::Polling;
            }
            Err(error) => {
                eprintln!(
                    "{}: websocket connect failed: {error:#}; retrying in {:?}",
                    self.label, self.reconnect_delay
                );
                tokio::time::sleep(self.reconnect_delay).await;
                self.reconnect_delay = (self.reconnect_delay * 2).min(MAX_RECONNECT_DELAY);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "base_blocks_tests.rs"]
mod tests;
