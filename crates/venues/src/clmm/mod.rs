//! Shared concentrated-liquidity (Uniswap v3 and v4) naming, math, ABI, and
//! on-chain order entry on Monad.
//!
//! Naming rule: `<VENUE>.<chain ID>.<BASE><QUOTE>_<fee>`, with `currency0`
//! (`token0`) the base and `currency1` the quote.

pub mod abi;
pub mod balances;
pub mod live;
pub mod math;
mod reconcile;
pub mod venue;

#[cfg(test)]
mod tests;

use crate::evm::market_definition::{NATIVE_SYMBOL, Token, symbol_part};

/// Monad mainnet's chain ID.
pub const MONAD_CHAIN_ID: u64 = 143;
/// Base mainnet's chain ID.
pub const BASE_CHAIN_ID: u64 = 8453;

/// The chain's wrapped native token, WMON, named for the native token, as
/// Crystal names it: a WMON pool and a native MON pool trade the same thing.
pub const MONAD_WRAPPED_NATIVE: &str = "0x3bd359c1119da7da1d913d1c4d2b7c461115433a";
/// Base's wrapped native token, WETH (the OP Stack predeploy).
pub const BASE_WRAPPED_NATIVE: &str = "0x4200000000000000000000000000000000000006";

/// The chain's native token: its symbol and its wrapped token's address.
fn native(chain_id: u64) -> Option<(&'static str, &'static str)> {
    match chain_id {
        MONAD_CHAIN_ID => Some((NATIVE_SYMBOL, MONAD_WRAPPED_NATIVE)),
        BASE_CHAIN_ID => Some(("ETH", BASE_WRAPPED_NATIVE)),
        _ => None,
    }
}

/// Refuse a chain whose tokens this rule cannot name. Naming knows the native
/// token of Monad (`MON`, the zero address and WMON) and Base (`ETH`, the zero
/// address and WETH) and nothing else's, so a pool on another chain would name
/// its native token wrongly.
pub fn ensure_known_chain(venue: &str, chain_id: u64) -> Result<(), String> {
    if native(chain_id).is_some() {
        return Ok(());
    }
    Err(format!(
        "{venue} on chain {chain_id} is not supported: only Monad ({MONAD_CHAIN_ID}) and Base \
         ({BASE_CHAIN_ID}) have their native token and deployments known"
    ))
}

/// Currencies a pair is quoted in. A pool with one of these as `currency0`
/// and not as `currency1` would be named the wrong way round.
const QUOTE_CURRENCIES: &[&str] = &["USDC", "AUSD", "USDT", "USDT0"];

/// What a pool's two currencies are called.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PairName {
    /// The base's display name: its symbol, or `MON`.
    pub base: String,
    pub quote: String,
    /// The instrument ID: `<venue>.<chain ID>.<BASE><QUOTE>_<fee>`.
    pub instrument: String,
}

/// The name a token goes by on chain `chain_id`: the chain's native symbol
/// for the native token and its wrapped token, else the token's own symbol.
fn display(chain_id: u64, token: &Token) -> String {
    match native(chain_id) {
        Some((symbol, wrapped))
            if token.address.eq_ignore_ascii_case(wrapped)
                || token.address == Token::native().address =>
        {
            symbol.to_owned()
        }
        _ => token.symbol.clone(),
    }
}

/// The name of `pool` on `venue` on chain `chain_id`, trading `currency0`
/// against `currency1` at `fee` pips.
pub fn pair_name(
    venue: &str,
    chain_id: u64,
    pool: &str,
    currency0: &Token,
    currency1: &Token,
    fee: u32,
) -> Result<PairName, String> {
    ensure_known_chain(venue, chain_id)?;
    let base = display(chain_id, currency0);
    let quote = display(chain_id, currency1);
    let base_part = symbol_part(venue, &base)?;
    let quote_part = symbol_part(venue, &quote)?;
    if QUOTE_CURRENCIES.contains(&base_part.as_str())
        && !QUOTE_CURRENCIES.contains(&quote_part.as_str())
    {
        return Err(format!(
            "{venue} pool {pool} trades {quote} for {base}, which would name it the wrong \
             way round; a pool whose base would be currency1 is not recorded"
        ));
    }
    Ok(PairName {
        instrument: format!("{venue}.{chain_id}.{base_part}{quote_part}_{fee}"),
        base,
        quote,
    })
}
