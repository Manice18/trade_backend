use anyhow::{anyhow, Result};
use bs58;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};

pub fn verify_ed25519_signature(
    wallet_address: &str,
    message: &str,
    signature_base58: &str,
) -> Result<()> {
    let pubkey_bytes = bs58::decode(wallet_address)
        .into_vec()
        .map_err(|e| anyhow!("Invalid wallet address: {e}"))?;

    if pubkey_bytes.len() != 32 {
        return Err(anyhow!(
            "Invalid public key length: expected 32 bytes, got {}",
            pubkey_bytes.len()
        ));
    }

    let verifying_key =
        VerifyingKey::from_bytes(&pubkey_bytes.try_into().expect("length checked"))?;

    let signature_bytes = bs58::decode(signature_base58)
        .into_vec()
        .map_err(|e| anyhow!("Invalid signature encoding: {e}"))?;

    if signature_bytes.len() != 64 {
        return Err(anyhow!(
            "Invalid signature length: expected 64 bytes, got {}",
            signature_bytes.len()
        ));
    }

    let signature = Signature::from_bytes(&signature_bytes.try_into().expect("length checked"));

    verifying_key
        .verify(message.as_bytes(), &signature)
        .map_err(|e| anyhow!("Signature verification failed: {e}"))
}
