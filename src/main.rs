use futures_util::stream::{StreamExt, select_all};
use solana_commitment_config::CommitmentConfig;
use solana_pubsub_client::nonblocking::pubsub_client::PubsubClient;
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use solana_rpc_client_api::config::{
    RpcTransactionConfig, RpcTransactionLogsConfig, RpcTransactionLogsFilter,
};
use solana_signature::Signature;
use solana_transaction_status_client_types::{
    EncodedConfirmedTransactionWithStatusMeta, EncodedTransaction, UiMessage,
    UiTransactionEncoding, UiTransactionTokenBalance, option_serializer::OptionSerializer,
};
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

        let mut fetched = None;
        for attempt in 1..=5 {
            match rpc.get_transaction_with_config(&sig, tx_config).await {
                Ok(tx) => {
                    fetched = Some(tx);
                    break;
                }
                Err(e) => {
                    println!("  attempt {attempt} failed: {e}");
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                }
            }
        }
        let Some(tx) = fetched else {
            println!("  gave up on {sig}");
            continue;
        };

        match token_delta(&tx, ata) {
            Some(delta) => println!("  change for {ata}: {delta}"),
            None => println!("  could not compute change for {ata}"),
        }
    }

    Ok(())
}

fn token_delta(tx: &EncodedConfirmedTransactionWithStatusMeta, ata: &str) -> Option<i64> {
    // 1. the account list
    let EncodedTransaction::Json(ui_tx) = &tx.transaction.transaction else {
        return None;
    };

    let UiMessage::Raw(msg) = &ui_tx.message else {
        return None;
    };

    // 2. position of our ATA in it
    let index = msg.account_keys.iter().position(|key| key == ata)? as u8;

    // 3. both balance lists
    let meta = tx.transaction.meta.as_ref()?;
    let OptionSerializer::Some(pre) = &meta.pre_token_balances else {
        return None;
    };

    let OptionSerializer::Some(post) = &meta.post_token_balances else {
        return None;
    };

    // 4. post - pre (missing = 0)
    let pre_amount = amount_at(pre, index);
    let post_amount = amount_at(post, index);
    Some(post_amount - pre_amount)
}

fn amount_at(balances: &[UiTransactionTokenBalance], index: u8) -> i64 {
    balances
        .iter()
        .find(|b| b.account_index == index)
        .and_then(|b| b.ui_token_amount.amount.parse().ok())
        .unwrap_or(0)
}
