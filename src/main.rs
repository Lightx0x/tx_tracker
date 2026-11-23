use futures_util::stream::{StreamExt, select_all};
use solana_commitment_config::CommitmentConfig;
use solana_pubsub_client::nonblocking::pubsub_client::PubsubClient;
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use solana_rpc_client_api::config::{
    RpcTransactionConfig, RpcTransactionLogsConfig, RpcTransactionLogsFilter,
};
use solana_signature::Signature;
use solana_transaction_status_client_types::UiTransactionEncoding;
use std::str::FromStr;

const WS_URL: &str = "wss://api.devnet.solana.com";
const RPC_URL: &str = "https://api.devnet.solana.com";
const WATCHED_ATAS: &[&str] = &[
    "CmgLzDskHpzYkfBQ39ttoRzjpL3xoM8CjWJzf4ysSyjm",
    "HmAqmAiqxxTYgMRfaEQwM6Ae4uexLFnRsC6sZWGaEVKc",
];

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = PubsubClient::new(WS_URL).await?;
    let rpc = RpcClient::new(RPC_URL.to_string());

    let mut streams = Vec::new();

    for ata in WATCHED_ATAS {
        let filter = RpcTransactionLogsFilter::Mentions(vec![ata.to_string()]);
        let config = RpcTransactionLogsConfig {
            commitment: Some(CommitmentConfig::finalized()),
        };
        let (stream, _unsubscribe) = client.logs_subscribe(filter, config).await?;
        streams.push(stream.map(move |update| (*ata, update)));
        println!("subscribed to {ata}");
    }

    println!("waiting...");
    let mut all = select_all(streams);
    while let Some((ata, update)) = all.next().await {
        println!(
            "[{ata}] slot {} sig {} err {:?}",
            update.context.slot, update.value.signature, update.value.err
        );

        let sig = Signature::from_str(&update.value.signature)?;
        let tx_config = RpcTransactionConfig {
            encoding: Some(UiTransactionEncoding::Json),
            commitment: Some(CommitmentConfig::finalized()),
            max_supported_transaction_version: Some(0),
            min_context_slot: None,
        };
        let tx = rpc.get_transaction_with_config(&sig, tx_config).await?;
        println!("{tx:#?}");
    }

    Ok(())
}
