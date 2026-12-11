//! Bounded and follow-mode runs of the engine, configured from the environment.
use super::engine::{Engine, EngineSettings};
use super::files::codec_from_env;
use super::live::{LiveSink, NatsLiveSink};
use super::proposed_logs::ProposedBlock;
use super::source::{LogSource, RpcLogSource};
use super::speculative::{Speculator, Tee};
use super::{BlockRef, OnchainVenue};
use crate::base_blocks::BaseBlockTracker;
use crate::evm_rpc::{EvmRpcClient, RpcLog, parse_hex_u64, to_hex_quantity};
use crate::live_consume::PROPOSED_CHANNEL;
use crate::monad_blocks::{BlockEvent, MonadBlockTracker, MonadHead};
use crate::tachyon_state::TachyonLogs;
use anyhow::{Context, Result, bail, ensure};
use apache_avro::Codec;
use std::{cell::RefCell, collections::HashMap, env, future::Future, path::PathBuf, pin::Pin};

const SECOND_NS: i64 = 1_000_000_000;
const SNAPSHOT_SECONDS: i64 = 60;

/// Settings every on-chain writer reads the same way.
pub(crate) struct RunConfig {
    pub root: PathBuf,
    /// `None` in follow mode means start at the finalized head, for a writer
    /// whose services never set it because they resume from a checkpoint.
    pub start: Option<u64>,
    /// Inclusive; `None` follows finalized blocks indefinitely.
    pub end: Option<u64>,
    segment_seconds: i64,
    batch: u64,
    codec: Codec,
    spool: Option<PathBuf>,
}

fn env_u64(name: &str) -> Result<Option<u64>> {
    env::var(name)
        .ok()
        .map(|value| {
            value
                .trim()
                .parse()
                .with_context(|| format!("invalid {name}"))
        })
        .transpose()
}

impl RunConfig {
    /// `MARKET_DATA_ROOT`, `START_BLOCK`, `END_BLOCK` / `FOLLOW`,
    /// `SEGMENT_SECONDS` (default 900), `BATCH_BLOCKS` (default 100),
    /// `AVRO_CODEC`, and `MARKET_DATA_SEGMENT_SPOOL`.
    ///
    /// `END_BLOCK` makes the run a bounded backfill; without it the writer
    /// follows, which is what every on-chain writer meant before the engine
    /// existed. `FOLLOW` is accepted for clarity but only has to agree.
    pub(crate) fn from_env() -> Result<Self> {
        let root =
            PathBuf::from(env::var("MARKET_DATA_ROOT").context("MARKET_DATA_ROOT is required")?);
        let start = env_u64("START_BLOCK")?;
        let end = env_u64("END_BLOCK")?;
        let follow = end.is_none();
        match env::var("FOLLOW").as_deref() {
            Err(_) => {}
            Ok("true") if follow => {}
            Ok("false") if !follow => {}
            Ok("true") | Ok("false") => bail!(
                "FOLLOW contradicts END_BLOCK: END_BLOCK makes the run a bounded backfill, \
                 omitting it follows"
            ),
            Ok(other) => bail!("FOLLOW must be true or false, got {other}"),
        }
        ensure!(
            end.is_none() || start.is_some(),
            "START_BLOCK is required with END_BLOCK"
        );
        ensure!(
            !matches!((start, end), (Some(start), Some(end)) if end < start),
            "END_BLOCK precedes START_BLOCK"
        );
        for ignored in ["CONFIRMATIONS", "CRYSTAL_SNAPSHOT_INTERVAL_BLOCKS"] {
            if env::var_os(ignored).is_some() {
                eprintln!(
                    "{ignored} is ignored: recording follows finalized blocks and snapshots every minute"
                );
            }
        }
        let segment_seconds = env_u64("SEGMENT_SECONDS")?.unwrap_or(900);
        ensure!(
            segment_seconds > 0 && 86_400 % segment_seconds == 0 && segment_seconds % 60 == 0,
            "SEGMENT_SECONDS must be a whole number of minutes that divides a day"
        );
        let batch = env_u64("BATCH_BLOCKS")?.unwrap_or(100);
        ensure!(
            (1..=10_000).contains(&batch),
            "BATCH_BLOCKS must be 1..10000"
        );
        Ok(Self {
            root,
            start,
            end,
            segment_seconds: segment_seconds as i64,
            batch,
            codec: codec_from_env()?,
            spool: crate::avro_files::require_segment_spool()?,
        })
    }

    fn settings(&self, follow: bool) -> EngineSettings<'_> {
        EngineSettings {
            root: &self.root,
            segment_ns: self.segment_seconds * SECOND_NS,
            snapshot_ns: SNAPSHOT_SECONDS * SECOND_NS,
            batch: self.batch,
            codec: self.codec,
            spool: self.spool.as_deref(),
            follow,
            write_in_background: follow,
        }
    }
}

/// Read `CLICKHOUSE_URL` from the environment, treating blank values as unset
/// so operators can opt out of the mirror with `CLICKHOUSE_URL=`.
pub(crate) fn clickhouse_url_from_env() -> Option<String> {
    env::var("CLICKHOUSE_URL")
        .ok()
        .map(|url| url.trim().to_string())
        .filter(|url| !url.is_empty())
}

/// Run `venue` as configured: a bounded backfill, or follow-mode recording that
/// publishes to the live feed as `publisher`.
pub(crate) async fn run<V: OnchainVenue>(
    venue: V,
    rpc: EvmRpcClient,
    config: &RunConfig,
    publisher: &str,
) -> Result<()> {
    let source = RpcLogSource::new(rpc.clone());
    run_with_source(venue, &source, rpc, config, publisher).await
}

/// Like [`run`], but reads bounded backfill logs from ClickHouse when
/// `clickhouse_url` is set and `config.end.is_some()`.
pub(crate) async fn run_with_optional_clickhouse<V: OnchainVenue>(
    venue: V,
    rpc: EvmRpcClient,
    config: &RunConfig,
    publisher: &str,
    clickhouse_url: Option<&str>,
    timeout_secs: u64,
) -> Result<()> {
    let url = clickhouse_url.map(str::trim).filter(|url| !url.is_empty());
    match (url, config.end) {
        (Some(url), Some(_)) => {
            eprintln!(
                "{}: reading backfill logs from the ClickHouse mirror",
                venue.exchange()
            );
            let source = super::source::ClickHouseLogSource::new(
                crate::clickhouse::ClickHouseClient::new(url, timeout_secs)?,
                rpc.clone(),
            );
            run_with_source(venue, &source, rpc, config, publisher).await
        }
        _ => run(venue, rpc, config, publisher).await,
    }
}

/// As [`run`], but reading logs from `source`. Block headers still come from
/// `rpc`, and so does finality.
pub(crate) async fn run_with_source<V: OnchainVenue>(
    venue: V,
    source: &impl LogSource,
    rpc: EvmRpcClient,
    config: &RunConfig,
    publisher: &str,
) -> Result<()> {
    // Claim the tree before anything is written, so a second writer on the
    // same root stops here rather than halfway through a window.
    let venue_root = config.root.join(venue.datasets().root_dir);
    match venue.archive_category() {
        Some(category) => crate::archive_lock::claim_category(&venue_root, &category)?,
        None => crate::archive_lock::claim(&venue_root)?,
    }
    // Report the mode the environment resolved to. A misspelled END_BLOCK
    // silently becomes a live run, which no amount of validation can catch,
    // so say plainly which one is starting.
    match config.end {
        Some(end) => eprintln!(
            "{}: bounded backfill of blocks {:?}..={end}",
            venue.exchange(),
            config.start
        ),
        None => eprintln!(
            "{}: following finalized blocks, from {}",
            venue.exchange(),
            match config.start {
                Some(start) => format!("block {start} if there is no checkpoint"),
                None => "the checkpoint, else the finalized head".to_string(),
            }
        ),
    }
    match config.end {
        Some(end) => {
            let (finalized, _) = rpc.finalized_head().await?;
            ensure!(
                end <= finalized,
                "END_BLOCK {end} is not finalized yet (finalized: {finalized})"
            );
            let start = config
                .start
                .context("START_BLOCK is required with END_BLOCK")?;
            let settings = config.settings(false);
            let mut engine = Engine::open(venue, source, &settings, start).await?;
            let mut no_live = NoLive;
            engine
                .record_to(source, &settings, &mut no_live, end)
                .await?;
            engine.finish(source, &settings).await
        }
        None => {
            let label = venue.exchange();
            let session = label.to_ascii_lowercase();
            let mut sink = NatsLiveSink::from_env(publisher, &session, "default");
            let proposed = NatsLiveSink::from_env(
                &format!("{publisher}-proposed"),
                &format!("{session}-proposed"),
                PROPOSED_CHANNEL,
            );
            let start = match config.start {
                Some(start) => start,
                None => {
                    let (finalized, _) = rpc.finalized_head().await?;
                    eprintln!("{label}: no START_BLOCK; starting at finalized block {finalized}");
                    finalized
                }
            };
            let mut tracker = ChainBlockTracker::for_rpc(rpc.clone(), label).await?;
            let base = match tracker {
                ChainBlockTracker::Base(_) => Some(BaseFastPath::start(rpc, label)),
                ChainBlockTracker::Monad(_) => None,
            };
            follow(
                venue,
                source,
                &config.settings(true),
                start,
                &mut tracker,
                &mut sink,
                proposed,
                base,
            )
            .await
        }
    }
}

/// Record each block once it is finalized, publishing it on the `default`
/// channel, and publish each proposed block on the proposed channel as soon as
/// its receipts are in (see [`super::speculative`]). Live publishing starts
/// after the first catch-up, so a restart's re-fetch of the open window stays
/// silent.
///
/// A proposal's receipts are fetched while the loop goes on waiting for heads,
/// so a slow fetch never holds up a finalized block. Recording a finalized
/// block holds up a fetch that finishes meanwhile, by about one round trip.
///
/// On Base, `base` takes proposed logs from Conduit Tachyon's push streams
/// when it can, and fills gaps in the proposals from block headers.
#[allow(clippy::too_many_arguments)]
async fn follow<V: OnchainVenue>(
    venue: V,
    source: &impl LogSource,
    settings: &EngineSettings<'_>,
    start: u64,
    tracker: &mut ChainBlockTracker,
    sink: &mut impl LiveSink,
    proposed: impl LiveSink,
    base: Option<BaseFastPath>,
) -> Result<()> {
    let label = venue.exchange();
    let mut engine = Engine::open(venue, source, settings, start).await?;
    eprintln!(
        "{label} recording starting at block {}",
        engine.next_block()
    );
    let finalized = tracker
        .finalized_after(engine.next_block().saturating_sub(1))
        .await?;
    remember_finalized_head(tracker, source);
    engine.record_to(source, settings, sink, finalized).await?;
    engine.start_live(sink);
    let mut speculator = Speculator::new(proposed, settings.snapshot_ns);
    speculator.start(&engine);
    // Logs of gap blocks, read in one range, by block hash.
    let prefetched: RefCell<HashMap<String, Vec<RpcLog>>> = RefCell::default();
    let mut prefetched_until = 0;
    let mut fetch: Option<(u64, ProposedBlock, Pin<Box<ProposedLogs<'_>>>)> = None;
    let tachyon = base.as_ref().map(|base| &base.tachyon);
    let mut stats = FastPathStats::default();
    loop {
        if fetch.is_none()
            && let Some(base) = &base
            && let Some(behind) = speculator.catch_up(CATCH_UP_LAG)
            && let Some(behind) = base.bulk_range(behind)
            && *behind.start() > prefetched_until
        {
            let blocks = base.headers(behind).await;
            if let (Some(first), Some(last)) = (blocks.first(), blocks.last()) {
                let filters = engine.venue().log_filters();
                match source.logs(&filters, first.number, last.number).await {
                    Ok(logs) => {
                        let mut prefetched = prefetched.borrow_mut();
                        prefetched.clear();
                        for block in &blocks {
                            prefetched.insert(block.hash.to_ascii_lowercase(), Vec::new());
                        }
                        for log in logs {
                            let hash = log.block_hash.clone().unwrap_or_default();
                            if let Some(logs) = prefetched.get_mut(&hash.to_ascii_lowercase()) {
                                logs.push(log);
                            }
                        }
                        prefetched_until = last.number;
                    }
                    Err(error) => eprintln!(
                        "{label}: logs for proposed blocks {}..={} failed: {error:#}",
                        first.number, last.number
                    ),
                }
            }
            for block in blocks {
                speculator.on_proposed(block);
            }
        }
        // A fetch the book has moved past, or one from before a resync, would
        // only be dropped when it lands; let the right one start now.
        if let Some((generation, block, _)) = &fetch
            && (*generation != speculator.generation() || block.number <= speculator.base())
        {
            fetch = None;
        }
        if fetch.is_none()
            && let Some(block) = speculator.next_fetch()
        {
            let filters = engine.venue().log_filters();
            let generation = speculator.generation();
            let request = block.clone();
            let prefetched = &prefetched;
            let logs = Box::pin(async move {
                let early = prefetched
                    .borrow_mut()
                    .remove(&request.hash.to_ascii_lowercase());
                if let Some(logs) = early {
                    return Ok(Some(Fetched {
                        logs: super::proposed_logs::select(logs, &filters),
                        next_block_cutoff_ns: None,
                        pushed: false,
                    }));
                }
                if let Some(tachyon) = tachyon
                    && let Some(block) = tachyon.logs(&filters, &request).await
                {
                    return Ok(Some(Fetched {
                        logs: block.logs,
                        next_block_cutoff_ns: block.next_block_cutoff_ns,
                        pushed: true,
                    }));
                }
                Ok(source
                    .proposed_logs(&filters, &request)
                    .await?
                    .map(|logs| Fetched {
                        logs,
                        next_block_cutoff_ns: None,
                        pushed: false,
                    }))
            });
            fetch = Some((generation, block, logs));
        }
        tokio::select! {
            event = tracker.next_event() => {
                let mut events = vec![event?];
                events.extend(tracker.ready_events()?);
                for event in events {
                    if let BlockEvent::Proposed(head) = event
                        && let Some(block) = proposed_block(&head)
                    {
                        speculator.on_proposed(block);
                    }
                }
                remember_finalized_head(tracker, source);
                let Some(finalized) = tracker.finalized().map(|head| head.number) else {
                    continue;
                };
                if finalized < engine.next_block() {
                    continue;
                }
                let mut tee = Tee::new(sink, speculator.base());
                engine.record_to(source, settings, &mut tee, finalized).await?;
                let forwarded = tee.into_forwarded();
                speculator.on_finalized(&engine, source, forwarded).await?;
            }
            logs = async { fetch.as_mut().expect("guarded").2.as_mut().await }, if fetch.is_some() => {
                let (generation, block, _) = fetch.take().expect("guarded");
                match logs {
                    Ok(Some(fetched)) => {
                        let number = block.number;
                        speculator.apply_proposed(&mut engine, generation, block, fetched.logs);
                        if base.is_some() {
                            stats.record(label, number, fetched.pushed, fetched.next_block_cutoff_ns);
                        }
                    }
                    Ok(None) => speculator.give_up(&block),
                    Err(error) => {
                        eprintln!(
                            "{label}: proposed block {} receipts failed: {error:#}",
                            block.number
                        );
                        speculator.give_up(&block);
                    }
                }
            }
        }
    }
}

/// A proposed block's logs on their way: see [`LogSource::proposed_logs`].
type ProposedLogs<'a> = dyn Future<Output = Result<Option<Fetched>>> + 'a;

/// A proposed block's logs, and where they came from.
struct Fetched {
    logs: Vec<RpcLog>,
    /// Tachyon's next-block cutoff for this block, when its logs came from
    /// Tachyon.
    next_block_cutoff_ns: Option<i64>,
    /// From Tachyon's `stateUpdates`, rather than fetched receipts.
    pushed: bool,
}

/// What the proposed channel uses on Base beyond the Monad path: Tachyon's
/// push streams, and block headers to fill gaps in the proposals.
struct BaseFastPath {
    rpc: EvmRpcClient,
    tachyon: TachyonLogs,
}

/// Headers and logs read in one batch when the proposed channel catches up.
const GAP_BATCH: u64 = 100;
/// How far behind the newest proposal the proposed channel may fall before
/// it catches up in bulk rather than block by block.
const CATCH_UP_LAG: u64 = 5;

impl BaseFastPath {
    fn start(rpc: EvmRpcClient, label: &'static str) -> Self {
        Self {
            tachyon: TachyonLogs::start(rpc.clone(), label),
            rpc,
        }
    }

    /// The part of `range` to read in bulk: not the newest two blocks, which
    /// a node behind a load balancer may not have yet (see
    /// [`super::proposed_logs`]), nor blocks Tachyon can still answer for.
    fn bulk_range(
        &self,
        range: std::ops::RangeInclusive<u64>,
    ) -> Option<std::ops::RangeInclusive<u64>> {
        let mut end = range.end().saturating_sub(2);
        if let Some(first) = self.tachyon.answers_from() {
            end = end.min(first.saturating_sub(1));
        }
        (end >= *range.start()).then(|| *range.start()..=end)
    }

    /// Headers of the first [`GAP_BATCH`] blocks in `range`, as proposals.
    /// Empty when they cannot be read.
    async fn headers(&self, range: std::ops::RangeInclusive<u64>) -> Vec<ProposedBlock> {
        let from = *range.start();
        let until = (*range.end() + 1).min(from + GAP_BATCH);
        let params: Vec<_> = (from..until)
            .map(|number| serde_json::json!([to_hex_quantity(number), false]))
            .collect();
        let headers = match self
            .rpc
            .rpc_batch::<serde_json::Value>("eth_getBlockByNumber", &params)
            .await
        {
            Ok(headers) => headers,
            Err(error) => {
                eprintln!("filling proposed blocks {from}..{until} failed: {error:#}");
                return Vec::new();
            }
        };
        headers
            .into_iter()
            .flatten()
            .filter_map(|header| {
                let field = |name: &str| header[name].as_str().map(str::to_owned);
                Some(ProposedBlock {
                    number: parse_hex_u64(&field("number")?).ok()?,
                    hash: field("hash")?,
                    parent_hash: field("parentHash")?,
                    timestamp_ns: i64::try_from(parse_hex_u64(&field("timestamp")?).ok()?)
                        .ok()?
                        .checked_mul(SECOND_NS)?,
                    logs_bloom: field("logsBloom"),
                })
            })
            .collect()
    }
}

/// How often [`FastPathStats`] reports.
const STATS_INTERVAL_NS: i64 = 30 * SECOND_NS;

/// Where the proposed channel's blocks came from, and how much time each
/// left before Tachyon's next-block cutoff once it was published.
#[derive(Default)]
struct FastPathStats {
    since_ns: i64,
    pushed: u64,
    fetched: u64,
    /// Milliseconds from publishing a block to its next-block cutoff.
    margins_ms: Vec<f64>,
}

impl FastPathStats {
    fn record(&mut self, label: &str, block: u64, pushed: bool, cutoff_ns: Option<i64>) {
        let now = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX);
        if self.since_ns == 0 {
            self.since_ns = now;
        }
        match pushed {
            true => self.pushed += 1,
            false => self.fetched += 1,
        }
        if let Some(cutoff) = cutoff_ns {
            self.margins_ms.push((cutoff - now) as f64 / 1e6);
        }
        if now - self.since_ns < STATS_INTERVAL_NS {
            return;
        }
        let mut margins = std::mem::take(&mut self.margins_ms);
        margins.sort_by(f64::total_cmp);
        let at = |q: f64| {
            margins
                .get(((margins.len() as f64 - 1.0) * q).round() as usize)
                .map_or("n/a".to_owned(), |ms| format!("{ms:.1} ms"))
        };
        eprintln!(
            "{label}: proposed channel through block {block}: {} blocks from Tachyon \
             stateUpdates, {} from receipts; time left before the next-block cutoff when \
             published: p10 {}, p50 {}, p90 {}",
            self.pushed,
            self.fetched,
            at(0.1),
            at(0.5),
            at(0.9),
        );
        *self = Self {
            since_ns: now,
            ..Self::default()
        };
    }
}

/// The block lifecycle of the chain the RPC serves: Monad's from
/// `monadNewHeads`, or Base's from Conduit Tachyon's `receivedBlocks` and the
/// `safe` head.
enum ChainBlockTracker {
    Monad(MonadBlockTracker),
    Base(BaseBlockTracker),
}

impl ChainBlockTracker {
    async fn for_rpc(rpc: EvmRpcClient, label: &'static str) -> Result<Self> {
        let raw: String = rpc.rpc("eth_chainId", serde_json::json!([])).await?;
        let chain_id =
            parse_hex_u64(&raw).with_context(|| format!("invalid eth_chainId {raw}"))?;
        Ok(match chain_id {
            monte_venues::clmm::BASE_CHAIN_ID => Self::Base(BaseBlockTracker::new(rpc, label)),
            _ => Self::Monad(MonadBlockTracker::new(rpc, label)),
        })
    }

    fn finalized(&self) -> Option<&MonadHead> {
        match self {
            Self::Monad(tracker) => tracker.finalized(),
            Self::Base(tracker) => tracker.finalized(),
        }
    }

    async fn finalized_after(&mut self, after: u64) -> Result<u64> {
        match self {
            Self::Monad(tracker) => tracker.finalized_after(after).await,
            Self::Base(tracker) => tracker.finalized_after(after).await,
        }
    }

    async fn next_event(&mut self) -> Result<BlockEvent> {
        match self {
            Self::Monad(tracker) => tracker.next_event().await,
            Self::Base(tracker) => tracker.next_event().await,
        }
    }

    fn ready_events(&mut self) -> Result<Vec<BlockEvent>> {
        match self {
            Self::Monad(tracker) => tracker.ready_events(),
            Self::Base(tracker) => tracker.ready_events(),
        }
    }
}

/// Cache the finalized head's header, which its announcement carries, so
/// recording it does not fetch it again.
fn remember_finalized_head(tracker: &ChainBlockTracker, source: &impl LogSource) {
    if let Some(head) = tracker.finalized().and_then(announced_block) {
        source.remember_block(head);
    }
}

/// A proposal as the proposed channel needs it. `None` for one without a
/// timestamp, which a `monadNewHeads` proposal always has.
fn proposed_block(head: &MonadHead) -> Option<ProposedBlock> {
    Some(ProposedBlock {
        number: head.number,
        hash: head.hash.clone(),
        parent_hash: head.parent_hash.clone(),
        timestamp_ns: i64::try_from(head.timestamp_s)
            .ok()?
            .checked_mul(SECOND_NS)
            .filter(|ns| *ns > 0)?,
        logs_bloom: head.logs_bloom.clone(),
    })
}

/// The header a `monadNewHeads` announcement carries, so recording the block
/// does not fetch it again. `None` for a head learned over RPC (after a
/// reconnect, or when polling), which carries the hash but no timestamp.
fn announced_block(head: &MonadHead) -> Option<BlockRef> {
    if head.block_id.is_empty() || head.timestamp_s == 0 {
        return None;
    }
    Some(BlockRef {
        number: head.number,
        hash: head.hash.clone(),
        timestamp_ns: i64::try_from(head.timestamp_s)
            .ok()?
            .checked_mul(SECOND_NS)?,
    })
}

struct NoLive;

impl LiveSink for NoLive {
    fn publish(
        &mut self,
        _: &str,
        _: &str,
        _: &super::MarketKey,
        _: i64,
        _: i64,
        _: Vec<monte_engine::MarketDataUpdate>,
    ) {
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::test_env::with_env;

    /// A recorder with no spool records into a tree nothing ever registers or
    /// uploads, which looks identical to working. Refuse it rather than warn.
    #[test]
    fn an_unset_segment_spool_is_refused() {
        with_env(&env_with(&[("MARKET_DATA_SEGMENT_SPOOL", None)]), || {
            let Err(error) = RunConfig::from_env() else {
                panic!("unset spool must be refused");
            };
            assert!(
                format!("{error:#}").contains("MARKET_DATA_SEGMENT_SPOOL is required"),
                "unexpected error: {error:#}"
            );
        });
    }

    fn head(block_id: &str, timestamp_s: u64) -> MonadHead {
        MonadHead {
            number: 42,
            block_id: block_id.to_owned(),
            hash: "0x2a".to_owned(),
            parent_hash: String::new(),
            timestamp_s,
            state: crate::monad_blocks::CommitState::Finalized,
            logs_bloom: None,
        }
    }

    #[test]
    fn an_announced_head_carries_its_header() {
        assert_eq!(
            announced_block(&head("0xid", 1_700_000_000)),
            Some(BlockRef {
                number: 42,
                hash: "0x2a".to_owned(),
                timestamp_ns: 1_700_000_000 * SECOND_NS,
            })
        );
    }

    /// A head read over RPC has no timestamp; caching it would stamp the
    /// block at the epoch.
    #[test]
    fn a_head_learned_over_rpc_is_not_a_header() {
        assert_eq!(announced_block(&head("", 0)), None);
    }

    const BASE: [(&str, Option<&str>); 5] = [
        ("MARKET_DATA_ROOT", Some("/tmp/onchain-run-tests")),
        ("START_BLOCK", None),
        ("END_BLOCK", None),
        ("FOLLOW", None),
        ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
    ];

    fn env_with(overrides: &[(&str, Option<&str>)]) -> Vec<(&'static str, Option<&'static str>)> {
        let mut vars = BASE.to_vec();
        for (key, value) in overrides {
            let key: &'static str = Box::leak(key.to_string().into_boxed_str());
            let value = value.map(|v| &*Box::leak(v.to_string().into_boxed_str()));
            vars.retain(|(existing, _)| existing != &key);
            vars.push((key, value));
        }
        vars
    }

    #[test]
    fn end_block_alone_decides_the_mode_for_every_venue() {
        // No END_BLOCK means follow, which is what every on-chain writer meant
        // before the engine existed; no venue has to opt in with FOLLOW.
        with_env(&env_with(&[]), || {
            let config = RunConfig::from_env().unwrap();
            assert!(config.end.is_none());
            assert!(config.start.is_none(), "start at the finalized head");
        });
        with_env(
            &env_with(&[("START_BLOCK", Some("10")), ("END_BLOCK", Some("20"))]),
            || {
                let config = RunConfig::from_env().unwrap();
                assert_eq!((config.start, config.end), (Some(10), Some(20)));
            },
        );
    }

    #[test]
    fn start_block_without_end_block_is_a_follow_mode_fallback() {
        with_env(&env_with(&[("START_BLOCK", Some("10"))]), || {
            let config = RunConfig::from_env().unwrap();
            assert_eq!((config.start, config.end), (Some(10), None));
        });
    }

    #[test]
    fn follow_must_agree_with_end_block_rather_than_override_it() {
        for (follow, end) in [("false", None), ("true", Some("20"))] {
            with_env(
                &env_with(&[
                    ("FOLLOW", Some(follow)),
                    ("END_BLOCK", end),
                    ("START_BLOCK", Some("10")),
                ]),
                || {
                    let error = match RunConfig::from_env() {
                        Err(error) => error.to_string(),
                        Ok(_) => panic!("FOLLOW contradicting END_BLOCK must be rejected"),
                    };
                    assert!(error.contains("contradicts END_BLOCK"), "{error}");
                },
            );
        }
        // Agreeing is accepted, so existing services that set it keep working.
        with_env(&env_with(&[("FOLLOW", Some("true"))]), || {
            assert!(RunConfig::from_env().unwrap().end.is_none());
        });
    }

    #[test]
    fn end_block_still_requires_a_start_block() {
        with_env(&env_with(&[("END_BLOCK", Some("20"))]), || {
            let error = match RunConfig::from_env() {
                Err(error) => error.to_string(),
                Ok(_) => panic!("END_BLOCK without START_BLOCK must be rejected"),
            };
            assert!(error.contains("START_BLOCK is required"), "{error}");
        });
    }
}
