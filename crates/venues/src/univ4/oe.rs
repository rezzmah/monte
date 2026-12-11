//! Uniswap v4 live order entry on Monad or Base via `MonteClmmExecutor`.

use crate::clmm::abi::ClmmTarget;
use crate::clmm::live::{
    ClmmLiveSettings, ClmmLiveVenue, ClmmRpcConfig, connect_clmm_venue, spawn_clmm_live_venue,
};
use crate::clmm::venue::{ClmmExecutionVenue, ClmmPoolParams};
use crate::evm::hex::parse_contract_address;
use crate::evm::rpc::JsonRpc;
use crate::evm::transport::{RPC_TIMEOUT, RpcTransport};
use crate::univ4::{PoolKey, definition, pool_manager};
use monte_core::InstrumentId;
use monte_execution::ExecutionError;

pub type Univ4RpcConfig = ClmmRpcConfig;
pub type Univ4LiveSettings = ClmmLiveSettings;
pub type Univ4LiveVenue = ClmmLiveVenue;

/// Read a Uniswap v4 pool's on-chain parameters via `definition::fetch_definition`
/// and build [`ClmmPoolParams`], on whichever chain `rpc_url` serves.
/// `pool_manager_address` defaults to Uniswap's pool manager on that chain.
pub fn fetch_params(
    rpc_url: &str,
    pool_manager_address: Option<&str>,
    key: PoolKey,
    executor_address: &str,
    instrument: InstrumentId,
    range_tick_spacings: u32,
) -> Result<ClmmPoolParams, ExecutionError> {
    let rpc = JsonRpc::new(rpc_url, Some(RPC_TIMEOUT))?;
    let chain_id = rpc.hex_u64("eth_chainId", serde_json::json!([]))?;
    let pool_manager_address = match pool_manager_address {
        Some(address) => address,
        None => pool_manager(chain_id).map_err(ExecutionError::new)?,
    };
    let pool_manager = parse_contract_address(pool_manager_address)
        .map_err(|e| ExecutionError::new(e.to_string()))?;
    let executor =
        parse_contract_address(executor_address).map_err(|e| ExecutionError::new(e.to_string()))?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|e| ExecutionError::new(format!("tokio runtime: {e}")))?;
    let call = |to: String, data: Vec<u8>| {
        let res = rpc.eth_call(&to, &data).map_err(|e| e.to_string());
        async move { res }
    };
    let def = rt
        .block_on(definition::fetch_definition(
            &call,
            chain_id,
            pool_manager_address,
            &key,
        ))
        .map_err(ExecutionError::new)?;
    if def.instrument != instrument.as_str() {
        return Err(ExecutionError::new(format!(
            "UNIV4 pool {} resolves to {}, not configured {instrument}",
            key.id_hex(),
            def.instrument
        )));
    }
    let params = ClmmPoolParams {
        chain_id,
        instrument,
        target: ClmmTarget::V4 { pool_manager, key },
        executor,
        base_decimals: def.base_decimals,
        quote_decimals: def.quote_decimals,
        fee_pips: def.fee,
        tick_spacing: def.tick_spacing,
        range_tick_spacings,
    };
    params.validate()?;
    Ok(params)
}

pub fn connect_univ4(
    config: Univ4RpcConfig,
    params: ClmmPoolParams,
) -> Result<ClmmExecutionVenue<RpcTransport>, ExecutionError> {
    connect_clmm_venue("UNIV4", config, params)
}

pub fn spawn_univ4_live_venue(
    venue: ClmmExecutionVenue<RpcTransport>,
    settings: Univ4LiveSettings,
) -> Result<Univ4LiveVenue, ExecutionError> {
    spawn_clmm_live_venue("UNIV4", "univ4-oe", venue, settings)
}
