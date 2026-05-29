pub const MAINNET_USDC_MINT_STR: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
pub const DEVNET_USDC_MINT_STR: &str = "4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU";
pub const USDC_DECIMALS: u8 = 6;

pub fn current_cluster_uses_mainnet() -> bool {
    !std::env::var("IS_DEVNET")
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

pub fn current_cluster_usdc_mint_str() -> &'static str {
    if current_cluster_uses_mainnet() {
        MAINNET_USDC_MINT_STR
    } else {
        DEVNET_USDC_MINT_STR
    }
}

pub fn is_current_cluster_usdc_mint(mint: &str) -> bool {
    mint == current_cluster_usdc_mint_str()
}
