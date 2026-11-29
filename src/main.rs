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
use std::collections::HashSet;
use std::str::FromStr;

// const WS_URL: &str = "wss://api.devnet.solana.com";
// const RPC_URL: &str = "https://api.devnet.solana.com";
// const WATCHED_ATAS: &[&str] = &[
//     "CmgLzDskHpzYkfBQ39ttoRzjpL3xoM8CjWJzf4ysSyjm",
//     "HmAqmAiqxxTYgMRfaEQwM6Ae4uexLFnRsC6sZWGaEVKc",
// ];

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenvy::dotenv().ok();
    let rpc_url =
        std::env::var("RPC_URL").unwrap_or_else(|_| "https://api.devnet.solana.com".to_string());
    let ws_url =
        std::env::var("WS_URL").unwrap_or_else(|_| "wss://api.devnet.solana.com".to_string());
    let database_url = std::env::var("DATABASE_URL")?;
    let rpc = RpcClient::new(rpc_url.to_string());
    let db = sqlx::PgPool::connect(&database_url).await?;
    let app = axum::Router::new()
        .route("/wallets/{ata}/movements", axum::routing::get(movements))
        .with_state(db.clone());
    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    let listener = tokio::net::TcpListener::bind(&bind_addr).await?;
    tokio::spawn(async move { axum::serve(listener, app).await });
    println!("api on http://{bind_addr}");

    let watched_atas: Vec<(String,)> = sqlx::query_as(
        "
        SELECT token_account FROM watched_wallets
        ",
    )
    .fetch_all(&db)
    .await?;

    println!(
        "connected to postgres, {} watched wallet",
        watched_atas.len()
    );

    let mut backoff = 1;
    let mut seen: HashSet<(String, String)> = HashSet::new();

    loop {
        let client = match PubsubClient::new(&ws_url).await {
            Ok(c) => c,
            Err(e) => {
                println!("connect failed: {e}, retrying in {backoff}s");
                tokio::time::sleep(std::time::Duration::from_secs(backoff)).await;
                backoff = (backoff * 2).min(60);
                continue;
            }
        };
        backoff = 1;

        let mut streams = Vec::new();
        for (ata,) in &watched_atas {
            let filter = RpcTransactionLogsFilter::Mentions(vec![ata.clone()]);
            let config = RpcTransactionLogsConfig {
                commitment: Some(CommitmentConfig::finalized()),
            };
            let (stream, _unsubscribe) = client.logs_subscribe(filter, config).await?;
            let ata_clone = ata.clone();

            streams.push(stream.map(move |update| (ata_clone.clone(), update)));
            println!("subscribed to {}", &ata);
        }

        for (ata,) in &watched_atas {
            catch_up(&rpc, &db, &ata, &mut seen).await?;
        }

        println!("waiting...");

        let (mut slots, _slot_unsub) = client.slot_subscribe().await?;
        let mut all = select_all(streams);
        let period = std::time::Duration::from_secs(600);
        let mut sweep = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        loop {
            tokio::select! {
                _ = sweep.tick() => {
                    for (ata,) in &watched_atas {
                        catch_up(&rpc, &db, ata, &mut seen).await?;
                    }
                },
                item = all.next() => match item {
                    Some((ata, update)) => {
                        println!(
                            "[{}] slot {} sig {} err {:?}",
                            ata, update.context.slot, update.value.signature, update.value.err
                        );

                        let sig = Signature::from_str(&update.value.signature)?;

                        process_signature(&rpc, &db, &sig, &ata, &mut seen).await?;
                    },
                    None => { println!("stream ended"); break; }
                },
                tick = tokio::time::timeout
                    (std::time::Duration::from_secs(10), slots.next()) => match tick {
                    Ok(Some(_)) => {}                       // heartbeat: alive, keep going
                    _ => { println!("no slot for 10s, connection dead, reconnecting"); break; }
                },
            }
        }
    }
}

#[derive(serde::Serialize, sqlx::FromRow)]
struct MovementRow {
    signature: String,
    slot: i64,
    amount_change: i64,
    success: bool,
}

async fn movements(
    axum::extract::State(db): axum::extract::State<sqlx::PgPool>,
    axum::extract::Path(ata): axum::extract::Path<String>,
) -> Result<axum::Json<Vec<MovementRow>>, axum::http::StatusCode> {
    let rows = sqlx::query_as::<_, MovementRow>(
        "SELECT m.signature, t.slot, m.amount_change, t.success
         FROM token_movements m
         JOIN transactions t ON t.signature = m.signature
         WHERE m.token_account = $1
         ORDER BY t.slot DESC
         LIMIT 50",
    )
    .bind(ata)
    .fetch_all(&db)
    .await
    .map_err(|_| axum::http::StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(axum::Json(rows))
}

struct Movement {
    owner: String,
    mint: String,
    amount_change: i64,
}

fn token_movement(tx: &EncodedConfirmedTransactionWithStatusMeta, ata: &str) -> Option<Movement> {
    let EncodedTransaction::Json(ui_tx) = &tx.transaction.transaction else {
        return None;
    };
    let UiMessage::Raw(msg) = &ui_tx.message else {
        return None;
    };
    let index = msg.account_keys.iter().position(|key| key == ata)? as u8;

    let meta = tx.transaction.meta.as_ref()?;
    let OptionSerializer::Some(pre) = &meta.pre_token_balances else {
        return None;
    };
    let OptionSerializer::Some(post) = &meta.post_token_balances else {
        return None;
    };

    // owner + mint: from whichever entry exists (post, else pre)
    let entry = post
        .iter()
        .chain(pre.iter())
        .find(|b| b.account_index == index)?;
    let OptionSerializer::Some(owner) = &entry.owner else {
        return None;
    };

    Some(Movement {
        owner: owner.clone(),
        mint: entry.mint.clone(),
        amount_change: amount_at(post, index) - amount_at(pre, index),
    })
}

fn amount_at(balances: &[UiTransactionTokenBalance], index: u8) -> i64 {
    balances
        .iter()
        .find(|b| b.account_index == index)
        .and_then(|b| b.ui_token_amount.amount.parse().ok())
        .unwrap_or(0)
}

async fn process_signature(
    rpc: &RpcClient,
    db: &sqlx::PgPool,
    sig: &Signature,
    ata: &str,
    seen: &mut HashSet<(String, String)>,
) -> Result<(), Box<dyn std::error::Error>> {
    if !seen.insert((sig.to_string(), ata.to_string())) {
        return Ok(());
    }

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
        return Ok(());
    };

    let Some(meta) = tx.transaction.meta.as_ref() else {
        println!("  no meta for {sig}");
        return Ok(());
    };

    let Some(m) = token_movement(&tx, &ata) else {
        println!("  could not compute change for {}", ata);
        return Ok(());
    };

    let mut dbtx = db.begin().await?;
    sqlx::query(
        "INSERT INTO transactions (signature, slot, fee, success)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (signature) DO NOTHING",
    )
    .bind(sig.to_string())
    .bind(tx.slot as i64)
    .bind(meta.fee as i64)
    .bind(meta.err.is_none())
    .execute(&mut *dbtx)
    .await?;
    println!("  change for {}: {}", ata, m.amount_change);

    sqlx::query(
        "INSERT INTO token_movements (signature, token_account, owner, mint, amount_change)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (signature, token_account) DO NOTHING",
    )
    .bind(sig.to_string())
    .bind(ata)
    .bind(&m.owner)
    .bind(&m.mint)
    .bind(&m.amount_change)
    .execute(&mut *dbtx)
    .await?;
    dbtx.commit().await?;

    Ok(())
}

async fn catch_up(
    rpc: &RpcClient,
    db: &sqlx::PgPool,
    ata: &str,
    seen: &mut HashSet<(String, String)>,
) -> Result<(), Box<dyn std::error::Error>> {
    // last saved signature for this ATA (None if we've never seen it)
    let last_signature: Option<String> = sqlx::query_scalar(
        "SELECT m.signature FROM token_movements m
         JOIN transactions t ON t.signature = m.signature
         WHERE m.token_account = $1
         ORDER BY t.slot DESC
         LIMIT 1",
    )
    .bind(ata)
    .fetch_optional(db)
    .await?;

    let Some(last) = last_signature else {
        println!("  no history for {ata}, skipping catch-up");
        return Ok(());
    };

    // list every signature newer than `last`
    let config = solana_rpc_client::rpc_client::GetConfirmedSignaturesForAddress2Config {
        before: None,
        until: Some(Signature::from_str(&last)?),
        limit: None,
        commitment: Some(CommitmentConfig::finalized()),
    };
    let address = solana_pubkey::Pubkey::from_str(ata)?;
    let missed = rpc
        .get_signatures_for_address_with_config(&address, config)
        .await?;
    println!("  catch-up {ata}: {} missed", missed.len());

    // process them oldest first
    for status in missed.iter().rev() {
        let sig = Signature::from_str(&status.signature)?;
        process_signature(rpc, db, &sig, ata, seen).await?;
    }
    Ok(())
}
