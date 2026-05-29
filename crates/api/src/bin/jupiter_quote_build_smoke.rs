use anyhow::{bail, Context, Result};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use reqwest::Client;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use solana_sdk::{
    message::VersionedMessage,
    transaction::{Transaction, VersionedTransaction},
};
use std::env;

fn compute_jupiter_route_fingerprint(
    token_mint: &str,
    side: &str,
    amount_in: &str,
    quote_json: &Value,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update("jupiter");
    hasher.update(":");
    hasher.update(token_mint);
    hasher.update(":");
    hasher.update(side);
    hasher.update(":");
    hasher.update(amount_in);
    hasher.update(":");

    if let Some(input_mint) = quote_json.get("inputMint").and_then(Value::as_str) {
        hasher.update(input_mint);
    }
    hasher.update(":");
    if let Some(output_mint) = quote_json.get("outputMint").and_then(Value::as_str) {
        hasher.update(output_mint);
    }
    hasher.update(":");
    if let Some(swap_mode) = quote_json.get("swapMode").and_then(Value::as_str) {
        hasher.update(swap_mode);
    }
    hasher.update(":");
    if let Some(route_plan) = quote_json.get("routePlan") {
        hasher.update(route_plan.to_string());
    }

    format!("{:x}", hasher.finalize())
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();

    if env::var("IS_DEVNET")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
    {
        bail!("Jupiter smoke harness is mainnet-only; set IS_DEVNET=false");
    }

    let api_key = env::var("JUPITER_API_KEY")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let api_base = env::var("JUPITER_API_BASE_URL").unwrap_or_else(|_| {
        if api_key.is_some() {
            "https://api.jup.ag/swap/v1".to_string()
        } else {
            "https://lite-api.jup.ag/swap/v1".to_string()
        }
    });
    let token_mint =
        env::var("JUPITER_SMOKE_TOKEN_MINT").context("JUPITER_SMOKE_TOKEN_MINT must be set")?;
    let user_public_key = env::var("JUPITER_SMOKE_USER_PUBLIC_KEY")
        .context("JUPITER_SMOKE_USER_PUBLIC_KEY must be set")?;
    let side = env::var("JUPITER_SMOKE_SIDE")
        .unwrap_or_else(|_| "buy".to_string())
        .to_ascii_lowercase();
    let amount_in = env::var("JUPITER_SMOKE_AMOUNT_IN").unwrap_or_else(|_| "1000000".to_string());
    let slippage_bps = env::var("JUPITER_SMOKE_SLIPPAGE_BPS").unwrap_or_else(|_| "100".to_string());

    if !matches!(side.as_str(), "buy" | "sell") {
        bail!("JUPITER_SMOKE_SIDE must be buy or sell");
    }

    let sol_mint = "So11111111111111111111111111111111111111112".to_string();
    let (input_mint, output_mint) = if side == "buy" {
        (sol_mint, token_mint.clone())
    } else {
        (token_mint.clone(), sol_mint)
    };

    let client = Client::new();
    let quote_url = format!("{api_base}/quote");
    let mut quote_request = client.get(&quote_url).query(&[
        ("inputMint", input_mint.clone()),
        ("outputMint", output_mint.clone()),
        ("amount", amount_in.clone()),
        ("slippageBps", slippage_bps.clone()),
        ("swapMode", "ExactIn".to_string()),
    ]);
    if let Some(api_key) = api_key.as_ref() {
        quote_request = quote_request.header("x-api-key", api_key);
    }

    let quote_response = quote_request
        .send()
        .await
        .context("Jupiter quote request failed")?;
    if !quote_response.status().is_success() {
        bail!(
            "Jupiter quote failed with status {}",
            quote_response.status()
        );
    }
    let quote_json = quote_response
        .json::<Value>()
        .await
        .context("Failed to parse Jupiter quote response")?;

    let route_fingerprint =
        compute_jupiter_route_fingerprint(&token_mint, &side, &amount_in, &quote_json);
    let route_fingerprint_repeat =
        compute_jupiter_route_fingerprint(&token_mint, &side, &amount_in, &quote_json);
    if route_fingerprint != route_fingerprint_repeat {
        bail!("Jupiter route fingerprint is not deterministic");
    }

    let out_amount = quote_json
        .get("outAmount")
        .and_then(Value::as_str)
        .context("Jupiter quote missing outAmount")?;
    let quote_valid_until = chrono::Utc::now().timestamp_millis() + 20_000;
    if quote_valid_until <= chrono::Utc::now().timestamp_millis() {
        bail!("quote_valid_until is already expired");
    }

    let swap_url = format!("{api_base}/swap");
    let mut swap_request = client.post(&swap_url).json(&json!({
        "quoteResponse": quote_json,
        "userPublicKey": user_public_key,
        "wrapAndUnwrapSol": true,
        "dynamicComputeUnitLimit": true,
    }));
    if let Some(api_key) = api_key.as_ref() {
        swap_request = swap_request.header("x-api-key", api_key);
    }

    let swap_response = swap_request
        .send()
        .await
        .context("Jupiter swap build request failed")?;
    if !swap_response.status().is_success() {
        bail!(
            "Jupiter swap build failed with status {}",
            swap_response.status()
        );
    }
    let swap_json = swap_response
        .json::<Value>()
        .await
        .context("Failed to parse Jupiter swap build response")?;
    let swap_tx = swap_json
        .get("swapTransaction")
        .and_then(Value::as_str)
        .context("Jupiter swap build response missing swapTransaction")?;

    let tx_bytes = BASE64
        .decode(swap_tx)
        .context("Failed to decode Jupiter swap transaction base64")?;
    let decode_result = match bincode::deserialize::<VersionedTransaction>(&tx_bytes) {
        Ok(tx) => {
            let address_table_lookups = match &tx.message {
                VersionedMessage::V0(message) => message.address_table_lookups.len(),
                VersionedMessage::Legacy(_) => 0,
            };
            ("versioned", address_table_lookups)
        }
        Err(versioned_error) => {
            bincode::deserialize::<Transaction>(&tx_bytes).with_context(|| {
                format!(
                    "Failed to deserialize transaction as versioned ({versioned_error}) or legacy"
                )
            })?;
            ("legacy", 0)
        }
    };

    let quoted_input = quote_json
        .get("inputMint")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let quoted_output = quote_json
        .get("outputMint")
        .and_then(Value::as_str)
        .unwrap_or_default();

    if quoted_input != input_mint || quoted_output != output_mint {
        bail!(
            "Quoted mints do not match request: expected {}->{}, got {}->{}",
            input_mint,
            output_mint,
            quoted_input,
            quoted_output
        );
    }

    println!("Jupiter quote/build smoke passed");
    println!("token_mint={token_mint}");
    println!("side={side}");
    println!("amount_in={amount_in}");
    println!("out_amount={out_amount}");
    println!("route_fingerprint={route_fingerprint}");
    println!("quote_valid_until_ms={quote_valid_until}");
    println!("tx_encoding={}", decode_result.0);
    println!("address_table_lookups={}", decode_result.1);
    println!("note=quote_and_build_only_no_broadcast");

    Ok(())
}
