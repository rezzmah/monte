use monte_core::venue_capabilities::venue_capabilities;
use monte_core::{InstrumentId, SignalId, StrategyId};
use serde::{Deserialize, Deserializer, de};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

mod actor_config;
mod clmm_validation;
mod iteration_validation;
mod price_collar;
mod trading_hours;
mod validation;

pub use actor_config::{
    ActorConfig, ActorFields, AggressorConfig, IterationConfig, PriceChangeMode, QuoterConfig,
};
pub use trading_hours::{TradingHours, TradingHoursError, TradingHoursStatus};

use price_collar::validate_max_order_price_deviation_bps;
pub use validation::{ConfigError, ValidationError, ValidationRegistry};
use validation::{
    finish_validation, validate_actors, validate_feed_settings, validate_feeds,
    validate_global_position_projectors, validate_lookaheads, validate_max_feed_silence,
    validate_optional_non_negative_number, validate_output_format, validate_output_signals,
    validate_pnl_mark_signal, validate_pnl_monitor_params, validate_post_trade, validate_samplers,
    validate_signals, validate_strategy_id, validate_strategy_venue_compatibility, validate_venues,
};

/// A live strategy's runtime config. It trades one venue per instrument its
/// actors trade: `"venue": {...}` for one, or `"venues": [...]` for several.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(try_from = "RawRuntimeConfig")]
pub struct RuntimeConfig {
    pub strategy_id: Option<StrategyId>,
    /// Each venue traded, at least one. Every actor's instrument is exactly
    /// one venue's.
    pub venues: Vec<VenueConfig>,
    pub strategy: StrategyConfig,
    pub post_trade: Option<PostTradeConfig>,
    /// Which blocks the live stream of an on-chain venue's feeds follows.
    /// Off-chain feeds are unaffected.
    pub onchain_blocks: OnchainBlocks,
    /// Live only: how many seconds a feed may go without an envelope before
    /// the runtime marks it stale, for feeds that should not use the default.
    /// See docs/architecture/feed-validity.md.
    pub max_feed_silence_seconds: BTreeMap<InstrumentId, f64>,
    /// Whether the file listed its venues (`venues`) rather than naming one
    /// (`venue`); validation errors name a venue the way the file did.
    listed_venues: bool,
}

/// `runtime.json` as written: one `venue` or a `venues` list.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRuntimeConfig {
    #[serde(default)]
    strategy_id: Option<StrategyId>,
    #[serde(default)]
    venue: Option<VenueConfig>,
    #[serde(default)]
    venues: Option<Vec<VenueConfig>>,
    #[serde(deserialize_with = "deserialize_strategy")]
    strategy: StrategyConfig,
    #[serde(default)]
    post_trade: Option<PostTradeConfig>,
    #[serde(default)]
    onchain_blocks: OnchainBlocks,
    #[serde(default)]
    max_feed_silence_seconds: BTreeMap<InstrumentId, f64>,
}

impl TryFrom<RawRuntimeConfig> for RuntimeConfig {
    type Error = String;

    fn try_from(raw: RawRuntimeConfig) -> Result<Self, Self::Error> {
        let (venues, listed_venues) = match (raw.venue, raw.venues) {
            (Some(venue), None) => (vec![venue], false),
            (None, Some(venues)) => (venues, true),
            (Some(_), Some(_)) => return Err("set venue or venues, not both".to_owned()),
            (None, None) => return Err("missing field `venue` (or `venues`)".to_owned()),
        };
        Ok(Self {
            strategy_id: raw.strategy_id,
            venues,
            strategy: raw.strategy,
            post_trade: raw.post_trade,
            onchain_blocks: raw.onchain_blocks,
            max_feed_silence_seconds: raw.max_feed_silence_seconds,
            listed_venues,
        })
    }
}

/// Which blocks a live strategy's on-chain feeds follow, as
/// `"onchain_blocks"` in `runtime.json`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnchainBlocks {
    /// Finalized blocks, on the live stream's `default` channel: what replay
    /// and simulation see.
    #[default]
    Finalized,
    /// Proposed blocks, on the `proposed` channel: about 0.55 s sooner, but a
    /// proposal that is abandoned (about once every 2.4 days on mainnet) has
    /// already shown its trades, and its book is replaced by a re-seed.
    Proposed,
}

impl OnchainBlocks {
    /// The live stream channel an on-chain feed subscribes to.
    pub fn channel(self) -> &'static str {
        match self {
            Self::Finalized => "default",
            Self::Proposed => "proposed",
        }
    }
}

impl RuntimeConfig {
    pub fn from_json(input: &str) -> Result<Self, ConfigError> {
        Self::from_json_with_registry(input, &ValidationRegistry::default())
    }

    pub fn from_json_with_registry(
        input: &str,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        let config = serde_json::from_str(input)?;
        Self::validate_and_return(config, registry)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_with_registry(&ValidationRegistry::default())
    }

    pub fn validate_with_registry(&self, registry: &ValidationRegistry) -> Result<(), ConfigError> {
        let mut errors = Vec::new();
        validate_strategy_id(self.strategy_id.as_ref(), &mut errors);
        if let Err(ConfigError::Validation(mut strategy_errors)) =
            self.strategy.validate_with_registry(registry)
        {
            errors.append(&mut strategy_errors);
        }
        validate_venues(&self.venues, self.listed_venues, &mut errors);
        validate_post_trade(self.post_trade.as_ref(), &mut errors);
        validate_max_feed_silence(
            &self.max_feed_silence_seconds,
            &self.strategy.feeds,
            &mut errors,
        );
        validate_strategy_venue_compatibility(
            &self.strategy,
            &self.venues,
            self.listed_venues,
            &mut errors,
        );
        finish_validation(errors)
    }

    /// The venue that trades `instrument`, if any.
    pub fn venue_for(&self, instrument: &InstrumentId) -> Option<&VenueConfig> {
        self.venues
            .iter()
            .find(|venue| venue.instrument() == Some(instrument))
    }

    /// The config path of venue `index`, as the file names it: `venue` or
    /// `venues[index]`.
    pub fn venue_path(&self, index: usize) -> String {
        validation::venue_path(self.listed_venues, index)
    }

    fn validate_and_return(
        config: Self,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        config.validate_with_registry(registry)?;
        Ok(config)
    }
}

/// The environment variable a venue's signing key is read from when its
/// config sets no `private_key_env`.
pub const DEFAULT_PRIVATE_KEY_ENV: &str = "STRATEGY_PRIVATE_KEY";

/// How a venue uses its signing key, which decides what else may sign with
/// the same key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyUse {
    /// Sends its own transactions, numbered from the key's account nonce:
    /// Crystal, Perpl, and KURU2 with `order_entry` `direct`. A second sender
    /// on the key would take its nonces, and Perpl and Crystal stop when the
    /// nonce moves under them.
    AccountNonce,
    /// Signs Kuru Relay intents, numbered by the key's own intent nonce on
    /// the trading wallet, and sends no transaction: KURU2 through Relay. Its
    /// account nonce never moves.
    RelayIntents,
    /// Signs for an off-chain venue (HelloTrade, Hyperliquid, Lighter), whose
    /// signing nonces are not checked against the others; it shares its key
    /// with nothing.
    Unshared,
}

impl KeyUse {
    /// Whether venues using one key in these ways can share it: at most one
    /// of them moves the account nonce, at most one signs Relay intents (two
    /// would interleave intent nonces and each other's would revert), and
    /// none is [`KeyUse::Unshared`] unless it is alone.
    pub fn can_share(uses: &[KeyUse]) -> bool {
        let count = |kind| uses.iter().filter(|&&used| used == kind).count();
        uses.len() <= 1
            || (count(KeyUse::Unshared) == 0
                && count(KeyUse::AccountNonce) <= 1
                && count(KeyUse::RelayIntents) <= 1)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum VenueConfig {
    /// Kuru's second-generation spot protocol. Besides the market, it takes
    /// `order_entry` (`relay`, the default, or `direct`) and `account_id`, the
    /// AccountCore account to trade: required for `relay`; for `direct` it
    /// defaults to the signer's own root account.
    Kuru2(KuruVenueConfig),
    Crystal(CrystalVenueConfig),
    HelloTrade(HelloTradeVenueConfig),
    Hyperliquid(HyperliquidVenueConfig),
    Kraken(KrakenVenueConfig),
    Lighter(LighterVenueConfig),
    Okx(OkxVenueConfig),
    Coinbase(CoinbaseVenueConfig),
    Perpl(PerplVenueConfig),
    Binance(BinanceVenueConfig),
    Bybit(BybitVenueConfig),
    Univ3(Univ3VenueConfig),
    Univ4(Univ4VenueConfig),
}

impl<'de> Deserialize<'de> for VenueConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let mut value = Value::deserialize(deserializer)?;
        let object = value
            .as_object_mut()
            .ok_or_else(|| de::Error::custom("venue must be an object"))?;
        let venue_type = object
            .remove("type")
            .ok_or_else(|| de::Error::custom("venue.type: missing string field"))?;
        let venue_type = venue_type
            .as_str()
            .ok_or_else(|| de::Error::custom("venue.type: must be a string"))?;
        reject_fee_fields(venue_type, object).map_err(de::Error::custom)?;
        match venue_type {
            "Kuru2" => {
                let config = serde_json::from_value(Value::Object(object.clone()))
                    .map_err(de::Error::custom)?;
                Ok(Self::Kuru2(config))
            }
            "Crystal" => {
                let config = serde_json::from_value(Value::Object(object.clone()))
                    .map_err(de::Error::custom)?;
                Ok(Self::Crystal(config))
            }
            "HelloTrade" => {
                let config = serde_json::from_value(Value::Object(object.clone()))
                    .map_err(de::Error::custom)?;
                Ok(Self::HelloTrade(config))
            }
            "Hyperliquid" => {
                let config = serde_json::from_value(Value::Object(object.clone()))
                    .map_err(de::Error::custom)?;
                Ok(Self::Hyperliquid(config))
            }
            "Kraken" => {
                let config = serde_json::from_value(Value::Object(object.clone()))
                    .map_err(de::Error::custom)?;
                Ok(Self::Kraken(config))
            }
            "Lighter" => {
                let config = serde_json::from_value(Value::Object(object.clone()))
                    .map_err(de::Error::custom)?;
                Ok(Self::Lighter(config))
            }
            "Okx" => {
                let config = serde_json::from_value(Value::Object(object.clone()))
                    .map_err(de::Error::custom)?;
                Ok(Self::Okx(config))
            }
            "Coinbase" => {
                let config = serde_json::from_value(Value::Object(object.clone()))
                    .map_err(de::Error::custom)?;
                Ok(Self::Coinbase(config))
            }
            "Perpl" => {
                let config = serde_json::from_value(Value::Object(object.clone()))
                    .map_err(de::Error::custom)?;
                Ok(Self::Perpl(config))
            }
            "Binance" => {
                let config = serde_json::from_value(Value::Object(object.clone()))
                    .map_err(de::Error::custom)?;
                Ok(Self::Binance(config))
            }
            "Bybit" => {
                let config = serde_json::from_value(Value::Object(object.clone()))
                    .map_err(de::Error::custom)?;
                Ok(Self::Bybit(config))
            }
            "Univ3" => {
                let config = serde_json::from_value(Value::Object(object.clone()))
                    .map_err(de::Error::custom)?;
                Ok(Self::Univ3(config))
            }
            "Univ4" => {
                let config = serde_json::from_value(Value::Object(object.clone()))
                    .map_err(de::Error::custom)?;
                Ok(Self::Univ4(config))
            }
            other => Err(de::Error::custom(format!("unknown venue type {other}"))),
        }
    }
}

/// Fee settings a venue config may not hold. A live config sets fees only
/// on a venue whose fills do not report them (`fills_report_fees` in
/// `monte_core::venue_capabilities`); elsewhere a fee setting would change
/// nothing, and whoever set it would think it did. HelloTrade's fees were
/// once fractions of notional and are now bps, so an old name is refused
/// rather than read 10,000 times too small.
fn reject_fee_fields(venue_type: &str, venue: &Map<String, Value>) -> Result<(), String> {
    let set = [
        "maker_fee_bps",
        "taker_fee_bps",
        "maker_fee_rate",
        "taker_fee_rate",
    ]
    .into_iter()
    .find(|field| venue.contains_key(*field));
    let Some(field) = set else {
        return Ok(());
    };
    // A venue type is its venue ID in another case: `Kuru2` trades `KURU2`.
    if venue_capabilities(&venue_type.to_ascii_uppercase()).fills_report_fees {
        return Err(format!(
            "venue.{field}: {venue_type} fills report their own fee, so it is not configurable"
        ));
    }
    match field.strip_suffix("_rate") {
        Some(side) => Err(format!(
            "venue.{field}: renamed {side}_bps, in bps (0.0002 is 2)"
        )),
        None => Ok(()),
    }
}

impl VenueConfig {
    pub fn venue_type(&self) -> &'static str {
        match self {
            Self::Kuru2(_) => "Kuru2",
            Self::Crystal(_) => "Crystal",
            Self::HelloTrade(_) => "HelloTrade",
            Self::Hyperliquid(_) => "Hyperliquid",
            Self::Kraken(_) => "Kraken",
            Self::Lighter(_) => "Lighter",
            Self::Okx(_) => "Okx",
            Self::Coinbase(_) => "Coinbase",
            Self::Perpl(_) => "Perpl",
            Self::Binance(_) => "Binance",
            Self::Bybit(_) => "Bybit",
            Self::Univ3(_) => "Univ3",
            Self::Univ4(_) => "Univ4",
        }
    }

    pub fn instrument(&self) -> Option<&InstrumentId> {
        match self {
            Self::Kuru2(config) => config.instrument.as_ref(),
            Self::Crystal(config) => config.instrument.as_ref(),
            Self::HelloTrade(config) => config.instrument.as_ref(),
            Self::Hyperliquid(config) => config.instrument.as_ref(),
            Self::Kraken(config) => config.instrument.as_ref(),
            Self::Lighter(config) => config.instrument.as_ref(),
            Self::Okx(config) => config.instrument.as_ref(),
            Self::Coinbase(config) => config.instrument.as_ref(),
            Self::Perpl(config) => config.instrument.as_ref(),
            Self::Binance(config) => config.instrument.as_ref(),
            Self::Bybit(config) => config.instrument.as_ref(),
            Self::Univ3(config) => config.instrument.as_ref(),
            Self::Univ4(config) => config.instrument.as_ref(),
        }
    }

    /// The price tick the strategy engine rounds quotes to.
    /// The spot venue's `target_base_quantity`; `None` on a perpetual or
    /// when unset.
    pub fn target_base_quantity(&self) -> Option<f64> {
        match self {
            Self::Kuru2(venue) => venue.target_base_quantity,
            Self::Crystal(venue) => venue.target_base_quantity,
            Self::Kraken(venue) => venue.target_base_quantity,
            Self::Okx(venue) => venue.target_base_quantity,
            Self::Binance(venue) => venue.target_base_quantity,
            Self::Bybit(venue) if venue.category == Some(BybitCategoryConfig::Spot) => {
                venue.target_base_quantity
            }
            Self::Coinbase(venue) => venue.target_base_quantity,
            Self::Univ3(venue) => venue.target_base_quantity,
            Self::Univ4(venue) => venue.target_base_quantity,
            Self::Bybit(_)
            | Self::HelloTrade(_)
            | Self::Hyperliquid(_)
            | Self::Lighter(_)
            | Self::Perpl(_) => None,
        }
    }

    /// The environment variable holding the key this venue signs with:
    /// `private_key_env`, or `STRATEGY_PRIVATE_KEY` when unset. Venues of one
    /// strategy share a key only where their nonces cannot collide (see
    /// [`KeyUse::can_share`]).
    pub fn private_key_env(&self) -> &str {
        self.configured_private_key_env()
            .unwrap_or(DEFAULT_PRIVATE_KEY_ENV)
    }

    /// Whether the venue signs with `private_key_env` (`STRATEGY_PRIVATE_KEY`):
    /// a Perpl venue whose orders are forwarded, or an OKX, Binance, or Bybit
    /// venue (which sign with API keys and secrets), holds none.
    pub fn signs_with_key(&self) -> bool {
        !matches!(self, Self::Okx(_) | Self::Binance(_) | Self::Bybit(_))
            && !matches!(self, Self::Perpl(config) if config.forwarded())
    }

    /// How the venue uses its signing key; see [`KeyUse`].
    pub fn key_use(&self) -> KeyUse {
        match self {
            Self::Kuru2(config) => match config.params.get("order_entry").and_then(Value::as_str) {
                Some("direct") => KeyUse::AccountNonce,
                _ => KeyUse::RelayIntents,
            },
            Self::Crystal(_) | Self::Perpl(_) | Self::Univ3(_) | Self::Univ4(_) => {
                KeyUse::AccountNonce
            }
            Self::HelloTrade(_)
            | Self::Hyperliquid(_)
            | Self::Kraken(_)
            | Self::Lighter(_)
            | Self::Okx(_)
            | Self::Binance(_)
            | Self::Bybit(_)
            | Self::Coinbase(_) => KeyUse::Unshared,
        }
    }

    /// `private_key_env` as configured, `None` when it is left to default.
    pub fn configured_private_key_env(&self) -> Option<&str> {
        match self {
            Self::Kuru2(config) => config.private_key_env.as_deref(),
            Self::Crystal(config) => config.private_key_env.as_deref(),
            Self::HelloTrade(config) => config.private_key_env.as_deref(),
            Self::Hyperliquid(config) => config.private_key_env.as_deref(),
            Self::Kraken(config) => config.private_key_env.as_deref(),
            Self::Lighter(config) => config.private_key_env.as_deref(),
            Self::Okx(_) | Self::Binance(_) | Self::Bybit(_) => None,
            Self::Coinbase(config) => config.private_key_env.as_deref(),
            Self::Perpl(config) => config.private_key_env.as_deref(),
            Self::Univ3(config) => config.private_key_env.as_deref(),
            Self::Univ4(config) => config.private_key_env.as_deref(),
        }
    }

    pub fn tick_size(&self) -> Option<f64> {
        match self {
            Self::Kuru2(config) => config.tick_size,
            Self::Crystal(config) => config.tick_size,
            Self::HelloTrade(config) => config.tick_size,
            Self::Hyperliquid(config) => config.tick_size,
            Self::Kraken(config) => config.tick_size,
            Self::Lighter(config) => config.tick_size,
            Self::Okx(config) => config.tick_size,
            Self::Coinbase(config) => config.tick_size,
            Self::Perpl(config) => config.tick_size,
            Self::Binance(config) => config.tick_size,
            Self::Bybit(config) => config.tick_size,
            Self::Univ3(config) => config.tick_size,
            Self::Univ4(config) => config.tick_size,
        }
    }

    pub fn as_kuru2(&self) -> Option<&KuruVenueConfig> {
        match self {
            Self::Kuru2(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_crystal(&self) -> Option<&CrystalVenueConfig> {
        match self {
            Self::Crystal(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_perpl(&self) -> Option<&PerplVenueConfig> {
        match self {
            Self::Perpl(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_hellotrade(&self) -> Option<&HelloTradeVenueConfig> {
        match self {
            Self::HelloTrade(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_lighter(&self) -> Option<&LighterVenueConfig> {
        match self {
            Self::Lighter(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_okx(&self) -> Option<&OkxVenueConfig> {
        match self {
            Self::Okx(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_coinbase(&self) -> Option<&CoinbaseVenueConfig> {
        match self {
            Self::Coinbase(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_hyperliquid(&self) -> Option<&HyperliquidVenueConfig> {
        match self {
            Self::Hyperliquid(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_kraken(&self) -> Option<&KrakenVenueConfig> {
        match self {
            Self::Kraken(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_binance(&self) -> Option<&BinanceVenueConfig> {
        match self {
            Self::Binance(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_bybit(&self) -> Option<&BybitVenueConfig> {
        match self {
            Self::Bybit(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_univ3(&self) -> Option<&Univ3VenueConfig> {
        match self {
            Self::Univ3(config) => Some(config),
            _ => None,
        }
    }

    pub fn as_univ4(&self) -> Option<&Univ4VenueConfig> {
        match self {
            Self::Univ4(config) => Some(config),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Univ3VenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    #[serde(default)]
    pub tick_size: Option<f64>,
    #[serde(default)]
    pub pool_address: Option<String>,
    /// Deployed owner-only `MonteClmmExecutor` contract holding trading funds.
    #[serde(default)]
    pub executor_address: Option<String>,
    /// Width of each GTC limit range order in multiples of the pool's
    /// `tick_spacing` (defaults to `1`).
    #[serde(default)]
    pub range_tick_spacings: Option<u32>,
    #[serde(default)]
    pub pending_timeout_secs: Option<u64>,
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    #[serde(default)]
    pub private_key_env: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Univ4VenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Defaults to Uniswap's v4 `PoolManager` on the chain `RPC_URL` serves.
    #[serde(default)]
    pub pool_manager_address: Option<String>,
    #[serde(default)]
    pub currency0: Option<String>,
    #[serde(default)]
    pub currency1: Option<String>,
    #[serde(default)]
    pub fee: Option<u32>,
    #[serde(default)]
    pub tick_spacing: Option<i32>,
    /// Defaults to the zero address (pools with hooks are refused).
    #[serde(default)]
    pub hooks: Option<String>,
    /// Deployed owner-only `MonteClmmExecutor` contract holding trading funds.
    #[serde(default)]
    pub executor_address: Option<String>,
    /// Width of each GTC limit range order in multiples of the pool's
    /// `tick_spacing` (defaults to `1`).
    #[serde(default)]
    pub range_tick_spacings: Option<u32>,
    #[serde(default)]
    pub pending_timeout_secs: Option<u64>,
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    #[serde(default)]
    pub private_key_env: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct KuruVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    #[serde(default)]
    pub tick_size: Option<f64>,
    #[serde(default)]
    pub market_address: Option<String>,
    #[serde(default)]
    pub symbol: Option<String>,
    /// See [`CrystalVenueConfig::target_base_quantity`].
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// The environment variable holding this venue's signing key; defaults
    /// to `STRATEGY_PRIVATE_KEY`. Venues of one strategy share a key only
    /// where their nonces cannot collide (see [`KeyUse::can_share`]).
    #[serde(default)]
    pub private_key_env: Option<String>,
    #[serde(flatten)]
    pub params: Map<String, Value>,
}

/// A Crystal market traded through Crystal's router. Market parameters (scale
/// factor, tick, minimum size, token decimals) are read from chain at startup,
/// so only what the chain cannot say is configured here.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrystalVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; must be a multiple of the chain tick.
    #[serde(default)]
    pub tick_size: Option<f64>,
    #[serde(default)]
    pub market_address: Option<String>,
    /// Defaults to Crystal's mainnet router.
    #[serde(default)]
    pub router_address: Option<String>,
    /// Settle from Crystal deposited balances (true) or the wallet through a
    /// router approval (false). Required: the two need different funding.
    #[serde(default)]
    pub deposited_balances: Option<bool>,
    /// How long a sent transaction may go unconfirmed before the venue stops.
    #[serde(default)]
    pub pending_timeout_secs: Option<u64>,
    /// How long graceful shutdown waits for cancels to confirm.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// The base balance the account holds when flat. A live run starts at the
    /// account's base balance minus this, so a restart keeps the inventory
    /// the last run left, and quote deposits or price moves do not move it.
    /// Required to trade live: a spot account's balances are not a position
    /// without it.
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// The environment variable holding this venue's signing key; defaults
    /// to `STRATEGY_PRIVATE_KEY`. Venues of one strategy share a key only
    /// where their nonces cannot collide (see [`KeyUse::can_share`]).
    #[serde(default)]
    pub private_key_env: Option<String>,
}

/// A HelloTrade perpetual, traded over HelloTrade's websocket with orders the
/// strategy key signs. Instrument units (ID, precisions, minimum size) are read
/// from HelloTrade at startup, so only what it cannot say is configured here.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HelloTradeVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; must land on the venue's price grid.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// HelloTrade's symbol for the instrument, e.g. `BTC`.
    #[serde(default)]
    pub native_id: Option<String>,
    /// Cross-margin leverage, a whole number such as 5 for 5x. Startup sets it
    /// on the account, so the margin each order reserves does not depend on
    /// whatever the account was left at. Required.
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Defaults to mainnet (production); testnet is HelloTrade's staging.
    #[serde(default)]
    pub network: Option<HelloTradeNetworkConfig>,
    /// Fees in bps of notional (2 is 0.02%). Fills do not report their fee,
    /// so each one is charged these; a side left out takes the instrument's
    /// default (`monte_venues::fees::default_fee_bps`), HelloTrade's tier
    /// 0, which every fill pays at execution.
    #[serde(default)]
    pub maker_fee_bps: Option<f64>,
    #[serde(default)]
    pub taker_fee_bps: Option<f64>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// The environment variable holding this venue's signing key; defaults
    /// to `STRATEGY_PRIVATE_KEY`. Venues of one strategy share a key only
    /// where their nonces cannot collide (see [`KeyUse::can_share`]).
    #[serde(default)]
    pub private_key_env: Option<String>,
}

/// A Hyperliquid perp on the main dex, traded over Hyperliquid's websocket
/// with actions the strategy key signs. The asset index and size decimals are
/// read from Hyperliquid at startup, so only what it cannot say is configured
/// here.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HyperliquidVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; startup checks that its multiples
    /// near the market fit Hyperliquid's price grid.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// The perp's coin, e.g. `BTC`.
    #[serde(default)]
    pub native_id: Option<String>,
    /// Cross-margin leverage, a whole number such as 5 for 5x. Startup sets it
    /// on the account. Required.
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Defaults to mainnet (production).
    #[serde(default)]
    pub network: Option<HyperliquidNetworkConfig>,
    /// The account traded when `STRATEGY_PRIVATE_KEY` is an API wallet the
    /// account approved; unset when the key is the account's own.
    #[serde(default)]
    pub account_address: Option<String>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// The environment variable holding this venue's signing key; defaults
    /// to `STRATEGY_PRIVATE_KEY`. Venues of one strategy share a key only
    /// where their nonces cannot collide (see [`KeyUse::can_share`]).
    #[serde(default)]
    pub private_key_env: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HyperliquidNetworkConfig {
    #[default]
    Mainnet,
    Testnet,
}

/// The environment variable holding a Kraken venue's public API key when
/// `api_key_env` is unset.
pub const DEFAULT_KRAKEN_API_KEY_ENV: &str = "KRAKEN_API_KEY";

/// A Kraken spot pair, traded over Kraken's authenticated WebSocket v2 with
/// REST v0 HMAC-SHA512 authentication. Pair precisions, tick size, and
/// minimums (`ordermin`, `costmin`) are read from `AssetPairs` at startup.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KrakenVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; startup checks that it is a whole
    /// multiple of the pair's `tick_size` from `AssetPairs`.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Kraken's websocket v2 pair, e.g. `BTC/USD` or `USDC/USD`. Required.
    #[serde(default)]
    pub native_id: Option<String>,
    /// The base balance the account holds when flat. Required to trade live:
    /// startup sets the starting position to base balance minus this.
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// The environment variable holding this venue's Kraken public API key;
    /// defaults to `KRAKEN_API_KEY`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// The environment variable holding this venue's base64 Kraken API secret;
    /// defaults to `STRATEGY_PRIVATE_KEY`.
    #[serde(default)]
    pub private_key_env: Option<String>,
}

impl KrakenVenueConfig {
    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .unwrap_or(DEFAULT_KRAKEN_API_KEY_ENV)
    }
}

/// A Lighter perp, traded with transactions an API key signs, sent over
/// Lighter's REST API. The market's units and minimums are read from Lighter
/// at startup, so only what it cannot say is configured here. The key is the
/// API private key (40 bytes of hex), from `private_key_env`.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LighterVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to: a whole number of the market's.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// The market's index, e.g. 91 for the MON perp. Required.
    #[serde(default)]
    pub market_index: Option<i64>,
    /// The account traded (`accountsByL1Address` lists them). Required.
    #[serde(default)]
    pub account_index: Option<i64>,
    /// The API key's index on the account, 4 to 254 (0 to 3 are Lighter's
    /// apps'). Required.
    #[serde(default)]
    pub api_key_index: Option<u64>,
    /// Defaults to mainnet (production).
    #[serde(default)]
    pub network: Option<LighterNetworkConfig>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// The environment variable holding this venue's API private key;
    /// defaults to `STRATEGY_PRIVATE_KEY`. Venues of one strategy share a key
    /// only where their nonces cannot collide (see [`KeyUse::can_share`]).
    #[serde(default)]
    pub private_key_env: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LighterNetworkConfig {
    #[default]
    Mainnet,
    Testnet,
}

/// Default environment variables holding an OKX venue's API credentials.
pub const DEFAULT_OKX_API_KEY_ENV: &str = "OKX_API_KEY";
pub const DEFAULT_OKX_API_SECRET_ENV: &str = "OKX_API_SECRET";
pub const DEFAULT_OKX_API_PASSPHRASE_ENV: &str = "OKX_API_PASSPHRASE";

/// An OKX spot pair or perpetual swap, traded over OKX's v5 private WebSocket
/// with HMAC-SHA256 API credentials.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OkxVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; startup checks it is a whole
    /// multiple of OKX's `tickSz`.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// OKX instrument ID, e.g. `BTC-USDT` (spot) or `BTC-USDT-SWAP` (perp).
    #[serde(default)]
    pub native_id: Option<String>,
    /// Cross-margin leverage for perpetual swaps (whole number >= 1).
    /// Required for swaps; refused on spot.
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Base balance held when flat, for spot pairs. Required at live startup
    /// for spot; refused on swaps.
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// Defaults to mainnet (production); `testnet` connects to OKX Demo
    /// Trading (`wspap.okx.com` + `x-simulated-trading: 1`).
    #[serde(default)]
    pub network: Option<OkxNetworkConfig>,
    /// Environment variable holding the OKX API key; defaults to `OKX_API_KEY`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Environment variable holding the OKX API secret; defaults to `OKX_API_SECRET`.
    #[serde(default)]
    pub api_secret_env: Option<String>,
    /// Environment variable holding the OKX API passphrase; defaults to
    /// `OKX_API_PASSPHRASE`.
    #[serde(default)]
    pub api_passphrase_env: Option<String>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OkxNetworkConfig {
    #[default]
    Mainnet,
    Testnet,
}

impl OkxVenueConfig {
    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .unwrap_or(DEFAULT_OKX_API_KEY_ENV)
    }

    pub fn api_secret_env(&self) -> &str {
        self.api_secret_env
            .as_deref()
            .unwrap_or(DEFAULT_OKX_API_SECRET_ENV)
    }

    pub fn api_passphrase_env(&self) -> &str {
        self.api_passphrase_env
            .as_deref()
            .unwrap_or(DEFAULT_OKX_API_PASSPHRASE_ENV)
    }

    /// Whether this config trades an OKX perpetual swap (`-SWAP` / `P` suffix).
    pub fn is_perp(&self) -> bool {
        if let Some(native_id) = self.native_id.as_deref() {
            return native_id.ends_with("-SWAP");
        }
        self.instrument
            .as_ref()
            .and_then(|id| id.as_str().split_once('.'))
            .is_some_and(|(_, sym)| monte_core::is_perp_symbol(sym))
    }
}

/// The default environment variable holding a Coinbase CDP API key name.
pub const DEFAULT_COINBASE_API_KEY_NAME_ENV: &str = "COINBASE_API_KEY_NAME";

/// A Coinbase Advanced Trade spot product, traded over REST with fills and
/// order updates on the authenticated `user` WebSocket channel. Product grids
/// and minimum sizes are read from Coinbase at startup.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoinbaseVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; must be a multiple of the product's
    /// `quote_increment`.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Coinbase native product ID, e.g. `MON-USD` or `BTC-USD`. Required.
    #[serde(default)]
    pub product_id: Option<String>,
    /// The base balance the account holds when flat (required to trade live).
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Environment variable holding the CDP API key name; defaults to
    /// `COINBASE_API_KEY_NAME`.
    #[serde(default)]
    pub api_key_name_env: Option<String>,
    /// Environment variable holding the CDP API private key (Ed25519 or ECDSA
    /// P-256); defaults to `STRATEGY_PRIVATE_KEY`.
    #[serde(default)]
    pub private_key_env: Option<String>,
}

impl CoinbaseVenueConfig {
    pub fn api_key_name_env(&self) -> &str {
        self.api_key_name_env
            .as_deref()
            .unwrap_or(DEFAULT_COINBASE_API_KEY_NAME_ENV)
    }
}

/// A Perpl perpetual, traded through the exchange contract. The market ID and
/// units come from the market list and the chain, so only what neither can
/// say is configured here.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PerplVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; must land on the market's price grid.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// The leverage every order is placed at, e.g. 5 for 5x; it sets the
    /// collateral each order locks. Required: the exchange reads zero as its
    /// maximum.
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Defaults to Perpl's mainnet exchange.
    #[serde(default)]
    pub exchange_address: Option<String>,
    /// How long a sent transaction may go unconfirmed before the venue stops.
    #[serde(default)]
    pub pending_timeout_secs: Option<u64>,
    /// How long graceful shutdown waits for cancels to confirm.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// The environment variable holding this venue's signing key; defaults
    /// to `STRATEGY_PRIVATE_KEY`. Venues of one strategy share a key only
    /// where their nonces cannot collide (see [`KeyUse::can_share`]). Not
    /// used with `order_entry` `forwarded`.
    #[serde(default)]
    pub private_key_env: Option<String>,
    /// How orders reach the exchange: `direct` (the default) sends each as
    /// this wallet's own transaction, paying gas; `forwarded` sends them to
    /// Perpl's trading API, whose forwarder submits them and pays the gas.
    #[serde(default)]
    pub order_entry: Option<PerplOrderEntry>,
    /// `forwarded` only, and required there: the wallet that owns the
    /// account. Startup checks that the API key was enrolled for it.
    #[serde(default)]
    pub account_address: Option<String>,
    /// `forwarded` only: the environment variable holding the API key's
    /// token (`X-API-Key`); defaults to `PERPL_API_KEY`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// `forwarded` only: the environment variable holding the API key's
    /// Ed25519 secret, hex; defaults to `PERPL_API_SECRET`.
    #[serde(default)]
    pub api_secret_env: Option<String>,
    /// `forwarded` only: which deployment of Perpl's API; defaults to
    /// mainnet.
    #[serde(default)]
    pub network: Option<PerplNetworkConfig>,
}

/// How a Perpl venue's orders reach the exchange.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PerplOrderEntry {
    /// This wallet's own transactions.
    #[default]
    Direct,
    /// Perpl's order forwarding: the exchange submits and pays the gas.
    Forwarded,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PerplNetworkConfig {
    #[default]
    Mainnet,
    Testnet,
}

/// The environment variables a forwarded Perpl venue reads its API key from
/// when its config names none.
pub const DEFAULT_PERPL_API_KEY_ENV: &str = "PERPL_API_KEY";
pub const DEFAULT_PERPL_API_SECRET_ENV: &str = "PERPL_API_SECRET";

impl PerplVenueConfig {
    pub fn order_entry(&self) -> PerplOrderEntry {
        self.order_entry.unwrap_or_default()
    }

    pub fn forwarded(&self) -> bool {
        self.order_entry() == PerplOrderEntry::Forwarded
    }

    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .unwrap_or(DEFAULT_PERPL_API_KEY_ENV)
    }

    pub fn api_secret_env(&self) -> &str {
        self.api_secret_env
            .as_deref()
            .unwrap_or(DEFAULT_PERPL_API_SECRET_ENV)
    }
}

/// A Bybit spot or linear perpetual market, traded over Bybit V5 websockets
/// (Private WS + Trade WS) and REST with an HMAC API key and secret.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BybitVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; must be a multiple of Bybit's `tickSize`.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Product category: `spot` or `linear` (perpetual).
    #[serde(default)]
    pub category: Option<BybitCategoryConfig>,
    /// Bybit's symbol, e.g. `BTCUSDT`.
    #[serde(default)]
    pub symbol: Option<String>,
    /// Linear perpetual only (required for `linear`, refused for `spot`):
    /// cross-margin leverage, e.g. 5 for 5x. Startup sets it on the account.
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Spot only (required to trade spot live, refused for `linear`): the base
    /// balance the account holds when flat.
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// Defaults to mainnet (production).
    #[serde(default)]
    pub network: Option<BybitNetworkConfig>,
    /// Environment variable holding the Bybit API key; defaults to `BYBIT_API_KEY`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Environment variable holding the Bybit API secret; defaults to `BYBIT_API_SECRET`.
    #[serde(default)]
    pub api_secret_env: Option<String>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BybitCategoryConfig {
    Spot,
    Linear,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BybitNetworkConfig {
    #[default]
    Mainnet,
    Testnet,
}

/// The environment variables a Bybit venue reads its API key and secret from
/// when its config names none.
pub const DEFAULT_BYBIT_API_KEY_ENV: &str = "BYBIT_API_KEY";
pub const DEFAULT_BYBIT_API_SECRET_ENV: &str = "BYBIT_API_SECRET";

impl BybitVenueConfig {
    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .unwrap_or(DEFAULT_BYBIT_API_KEY_ENV)
    }

    pub fn api_secret_env(&self) -> &str {
        self.api_secret_env
            .as_deref()
            .unwrap_or(DEFAULT_BYBIT_API_SECRET_ENV)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HelloTradeNetworkConfig {
    #[default]
    Mainnet,
    Testnet,
}

/// A Binance Spot or USD-M perpetual market, traded over Binance's WebSocket
/// API and User Data Stream. Market filters (tick, step, minimums) are read
/// from `exchangeInfo` at startup.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BinanceVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to: a whole multiple of `PRICE_FILTER.tickSize`.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// `spot` or `perp` (USD-M perpetual). Optional: inferred from `instrument`
    /// when unset, and checked against `instrument` when set.
    #[serde(default)]
    pub category: Option<BinanceCategoryConfig>,
    /// Binance symbol as the venue spells it, e.g. `BTCUSDT`. Required.
    #[serde(default)]
    pub symbol: Option<String>,
    /// USD-M perpetual only: initial leverage, a whole number such as 5 for 5x.
    /// Required for `perp`, forbidden for `spot`.
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Spot only: the base balance the account holds when flat. Required for
    /// `spot` live trading, forbidden for `perp`.
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// Defaults to mainnet (production).
    #[serde(default)]
    pub network: Option<BinanceNetworkConfig>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Environment variable holding the Binance API key; defaults to `BINANCE_API_KEY`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Environment variable holding the Binance API secret (HMAC-SHA256 secret
    /// or Ed25519 PKCS#8 PEM); defaults to `BINANCE_API_SECRET`.
    #[serde(default)]
    pub api_secret_env: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BinanceCategoryConfig {
    Spot,
    Perp,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BinanceNetworkConfig {
    #[default]
    Mainnet,
    Testnet,
}

pub const DEFAULT_BINANCE_API_KEY_ENV: &str = "BINANCE_API_KEY";
pub const DEFAULT_BINANCE_API_SECRET_ENV: &str = "BINANCE_API_SECRET";

impl BinanceVenueConfig {
    /// Resolved category: explicit `category`, or inferred from `instrument`
    /// (`BINANCE.BTCUSDTP` -> `Perp`, `BINANCE.BTCUSDT` -> `Spot`).
    pub fn resolved_category(&self) -> Option<BinanceCategoryConfig> {
        if let Some(category) = self.category {
            return Some(category);
        }
        let symbol = self
            .instrument
            .as_ref()?
            .as_str()
            .strip_prefix("BINANCE.")?;
        Some(if monte_core::is_perp_symbol(symbol) {
            BinanceCategoryConfig::Perp
        } else {
            BinanceCategoryConfig::Spot
        })
    }

    pub fn is_perp(&self) -> bool {
        self.resolved_category() == Some(BinanceCategoryConfig::Perp)
    }

    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .unwrap_or(DEFAULT_BINANCE_API_KEY_ENV)
    }

    pub fn api_secret_env(&self) -> &str {
        self.api_secret_env
            .as_deref()
            .unwrap_or(DEFAULT_BINANCE_API_SECRET_ENV)
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct PostTradeConfig {
    #[serde(default)]
    pub async_queue_capacity: Option<usize>,
    #[serde(flatten)]
    pub params: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyConfig {
    #[serde(default, deserialize_with = "actor_config::deserialize_actors")]
    pub actors: Vec<ActorConfig>,
    #[serde(default)]
    pub signals: Vec<SignalConfig>,
    #[serde(default)]
    pub feeds: Vec<FeedConfig>,
    #[serde(default)]
    pub global_position_projectors: Vec<GlobalPositionProjectorConfig>,
    /// Removed fields, read only so strategy files that still set them to 0
    /// keep loading until they are rewritten; any other value is rejected. A
    /// live run starts from the account, and a simulation from its spec.
    #[serde(default, rename = "starting_position")]
    removed_starting_position: Option<f64>,
    #[serde(default, rename = "starting_positions")]
    removed_starting_positions: BTreeMap<InstrumentId, f64>,
    #[serde(default)]
    pub max_short_position: Option<f64>,
    /// Optional per-instrument price collar in basis points. When set for an
    /// instrument, `SubmitLimit`, `SubmitIoc`, and `ModifyLimit` intents whose
    /// price deviates further than this from the instrument's own book
    /// (excluding own resting orders) are blocked (`ModifyLimit` becomes a
    /// `Cancel`).
    #[serde(default)]
    pub max_order_price_deviation_bps: BTreeMap<InstrumentId, f64>,
    #[serde(default)]
    pub feed_settings: BTreeMap<InstrumentId, FeedSettings>,
    /// Written `pnl_valuation` before the glossary rename; strategy files on
    /// hosts may still say so, and both are read until they are rewritten.
    #[serde(default, alias = "pnl_valuation")]
    pub pnl_mark_signal: Option<PnlMarkSignalConfig>,
    #[serde(deserialize_with = "deserialize_pnl_monitor_params")]
    pub pnl_monitor_params: PnlMonitorParams,
    /// When the strategy may place orders. Outside them it only cancels;
    /// without them it may at any time.
    #[serde(default)]
    pub trading_hours: Option<TradingHours>,
}

/// The runtime config embeds the strategy file, so errors in it say so.
fn deserialize_strategy<'de, D>(deserializer: D) -> Result<StrategyConfig, D::Error>
where
    D: Deserializer<'de>,
{
    actor_config::from_value_at("strategy", Value::deserialize(deserializer)?)
}

fn deserialize_pnl_monitor_params<'de, D>(deserializer: D) -> Result<PnlMonitorParams, D::Error>
where
    D: Deserializer<'de>,
{
    actor_config::from_value_at("pnl_monitor_params", Value::deserialize(deserializer)?)
}

/// What a feed does with its market data, beyond subscribing to it. Keyed by
/// instrument so the feeds themselves stay generated.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeedSettings {
    /// How far from the midpoint a level venue's feed keeps book levels, in
    /// basis points. `0` keeps every level. Order-by-order venues keep every
    /// level whatever this says.
    #[serde(default)]
    pub max_book_depth_bps: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum PnlMarkSignalConfig {
    Single(SignalId),
    ByInstrument(BTreeMap<InstrumentId, SignalId>),
}

impl PnlMarkSignalConfig {
    pub fn single(signal_id: impl Into<SignalId>) -> Self {
        Self::Single(signal_id.into())
    }

    pub fn signal_ids(&self) -> Vec<(Option<&InstrumentId>, &SignalId)> {
        match self {
            Self::Single(signal_id) => vec![(None, signal_id)],
            Self::ByInstrument(signals) => signals
                .iter()
                .map(|(instrument, signal_id)| (Some(instrument), signal_id))
                .collect(),
        }
    }
}

impl<'de> Deserialize<'de> for PnlMarkSignalConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum RawPnlMarkSignalConfig {
            Single(SignalId),
            ByInstrument(BTreeMap<InstrumentId, SignalId>),
        }

        match RawPnlMarkSignalConfig::deserialize(deserializer)? {
            RawPnlMarkSignalConfig::Single(signal_id) => Ok(Self::Single(signal_id)),
            RawPnlMarkSignalConfig::ByInstrument(signals) => Ok(Self::ByInstrument(signals)),
        }
    }
}

impl StrategyConfig {
    /// Whether the file still names `starting_position` or
    /// `starting_positions`. Validation has already rejected any value but 0;
    /// the field only needs deleting.
    pub fn names_removed_starting_position(&self) -> bool {
        self.removed_starting_position.is_some() || !self.removed_starting_positions.is_empty()
    }

    pub fn from_json(input: &str) -> Result<Self, ConfigError> {
        Self::from_json_with_registry(input, &ValidationRegistry::default())
    }

    pub fn from_json_with_registry(
        input: &str,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        let config = serde_json::from_str(input)?;
        Self::validate_and_return(config, registry)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_with_registry(&ValidationRegistry::default())
    }

    pub fn validate_with_registry(&self, registry: &ValidationRegistry) -> Result<(), ConfigError> {
        let mut errors = Vec::new();
        let signal_graph = validate_signals(&self.signals, registry, &mut errors);
        let global_projectors =
            validate_global_position_projectors(&self.global_position_projectors, &mut errors);
        validate_actors(
            &self.actors,
            &signal_graph.signal_ids,
            &global_projectors,
            &mut errors,
        );
        validate_feeds(&self.feeds, &mut errors);
        validate_feed_settings(&self.feed_settings, &self.feeds, &mut errors);
        validate_removed_starting_positions(
            self.removed_starting_position,
            &self.removed_starting_positions,
            &mut errors,
        );
        validate_optional_non_negative_number(
            self.max_short_position,
            "max_short_position",
            &mut errors,
        );
        validate_max_order_price_deviation_bps(
            &self.max_order_price_deviation_bps,
            &self.actors,
            &self.feeds,
            &mut errors,
        );
        validate_pnl_mark_signal(
            self.pnl_mark_signal.as_ref(),
            self,
            "pnl_mark_signal",
            &mut errors,
        );
        validate_pnl_monitor_params(&self.pnl_monitor_params, &mut errors);
        finish_validation(errors)
    }

    fn validate_and_return(
        config: Self,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        config.validate_with_registry(registry)?;
        Ok(config)
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct StrategyRunConfig {
    pub strategy: StrategyConfig,
    #[serde(default)]
    pub init_ts: Option<Value>,
    pub start_ts: Value,
    pub end_ts: Value,
    #[serde(flatten)]
    pub params: Map<String, Value>,
}

impl StrategyRunConfig {
    pub fn from_json(input: &str) -> Result<Self, ConfigError> {
        Self::from_json_with_registry(input, &ValidationRegistry::default())
    }

    pub fn from_json_with_registry(
        input: &str,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        let config = serde_json::from_str(input)?;
        Self::validate_and_return(config, registry)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_with_registry(&ValidationRegistry::default())
    }

    pub fn validate_with_registry(&self, registry: &ValidationRegistry) -> Result<(), ConfigError> {
        self.strategy.validate_with_registry(registry)
    }

    fn validate_and_return(
        config: Self,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        config.validate_with_registry(registry)?;
        Ok(config)
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct SignalSamplingConfig {
    #[serde(default)]
    pub samplers: Vec<SamplerConfig>,
    #[serde(default)]
    pub signals: Vec<SignalConfig>,
    pub output_signals: Vec<SignalId>,
    #[serde(default)]
    pub lookaheads: Vec<LookaheadConfig>,
    #[serde(default)]
    pub feeds: Vec<FeedConfig>,
    #[serde(default)]
    pub feed_settings: BTreeMap<InstrumentId, FeedSettings>,
    #[serde(default)]
    pub init_ts: Option<Value>,
    #[serde(default)]
    pub start_ts: Option<Value>,
    #[serde(default)]
    pub end_ts: Option<Value>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub output_path: Option<String>,
    #[serde(default)]
    pub output_format: Option<String>,
}

impl SignalSamplingConfig {
    pub fn from_json(input: &str) -> Result<Self, ConfigError> {
        Self::from_json_with_registry(input, &ValidationRegistry::default())
    }

    pub fn from_json_with_registry(
        input: &str,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        let config = serde_json::from_str(input)?;
        Self::validate_and_return(config, registry)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_with_registry(&ValidationRegistry::default())
    }

    pub fn validate_with_registry(&self, registry: &ValidationRegistry) -> Result<(), ConfigError> {
        let mut errors = Vec::new();
        let signal_graph = validate_signals(&self.signals, registry, &mut errors);
        validate_output_signals(&self.output_signals, &signal_graph.signal_ids, &mut errors);
        validate_lookaheads(&self.lookaheads, &signal_graph.signal_ids, &mut errors);
        validate_samplers(
            &self.samplers,
            registry,
            &signal_graph.signal_ids,
            &mut errors,
        );
        validate_feeds(&self.feeds, &mut errors);
        validate_feed_settings(&self.feed_settings, &self.feeds, &mut errors);
        validate_output_format(self.output_format.as_deref(), &mut errors);
        finish_validation(errors)
    }

    fn validate_and_return(
        config: Self,
        registry: &ValidationRegistry,
    ) -> Result<Self, ConfigError> {
        config.validate_with_registry(registry)?;
        Ok(config)
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct SignalConfig {
    #[serde(default)]
    pub id: Option<SignalId>,
    #[serde(default, rename = "type")]
    pub signal_type: Option<String>,
    #[serde(flatten)]
    pub params: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct GlobalPositionProjectorConfig {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default, rename = "type")]
    pub projector_type: Option<String>,
    #[serde(flatten)]
    pub params: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct SamplerConfig {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default, rename = "type")]
    pub sampler_type: Option<String>,
    #[serde(flatten)]
    pub params: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct LookaheadConfig {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default, rename = "type")]
    pub lookahead_type: Option<String>,
    #[serde(flatten)]
    pub params: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct FeedConfig {
    #[serde(flatten)]
    pub params: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PnlMonitorParams {
    #[serde(default)]
    pub drawdown_reduce: Option<f64>,
    #[serde(default)]
    pub drawdown_shutdown: Option<f64>,
    /// Written `pnl_valuation_resume_delay_seconds` before the glossary
    /// rename; read either way.
    #[serde(default, alias = "pnl_valuation_resume_delay_seconds")]
    pub pnl_mark_resume_delay_seconds: Option<f64>,
}

#[cfg(test)]
mod tests;

/// A strategy config no longer sets where a run starts: live, the account
/// knows (a perpetual's position, a spot account's base balance against the
/// venue's `target_base_quantity`), and a simulation sets `starting_positions`
/// in its spec. Files that still say 0 load, so prod strategies keep
/// restarting until they are rewritten.
fn validate_removed_starting_positions(
    starting_position: Option<f64>,
    starting_positions: &BTreeMap<InstrumentId, f64>,
    errors: &mut Vec<ValidationError>,
) {
    const MOVED: &str = "was removed from the strategy config: a live run starts from the \
                         account, and a simulation sets starting_positions in its spec";
    if starting_position.is_some_and(|position| position != 0.0) {
        errors.push(ValidationError::new("starting_position", MOVED));
    }
    for (instrument, position) in starting_positions {
        if *position != 0.0 {
            errors.push(ValidationError::new(
                format!("starting_positions.{instrument}"),
                MOVED,
            ));
        }
    }
}
