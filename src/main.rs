use futures_util::StreamExt;
use solana_commitment_config::CommitmentConfig;
use solana_pubsub_client::nonblocking::pubsub_client::PubsubClient;
use solana_rpc_client_api::config::{RpcTransactionLogsConfig, RpcTransactionLogsFilter};

const WS_URL: &str = "wss://api.devnet.solana.com";
const WATCHED_ATA: &str = "CmgLzDskHpzYkfBQ39ttoRzjpL3xoM8CjWJzf4ysSyjm";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = PubsubClient::new(WS_URL).await?;

    let filter = RpcTransactionLogsFilter::Mentions(vec![WATCHED_ATA.to_string()]);
    let config = RpcTransactionLogsConfig {
        commitment: Some(CommitmentConfig::finalized()),
    };

    let (mut stream, _unsubscribe) = client.logs_subscribe(filter, config).await?;
    println!("subscribed to {WATCHED_ATA}, waiting...");

    while let Some(update) = stream.next().await {
        println!(
            "slot: {}; sig: {}; err: {:?}",
            update.context.slot, update.value.signature, update.value.err
        );
    }

    Ok(())
}
