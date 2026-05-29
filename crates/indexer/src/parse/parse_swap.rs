pub fn parse_swap_instruction(
    data: &[u8],
) -> Result<(u64, u64), Box<dyn std::error::Error + Send + Sync>> {
    // Skip the 8-byte discriminator
    let mut offset = 8;

    // Read amount_in (u64)
    let amount_in = u64::from_le_bytes([
        data[offset],
        data[offset + 1],
        data[offset + 2],
        data[offset + 3],
        data[offset + 4],
        data[offset + 5],
        data[offset + 6],
        data[offset + 7],
    ]);
    offset += 8;

    // Read minimum_amount_out (u64)
    let minimum_amount_out = u64::from_le_bytes([
        data[offset],
        data[offset + 1],
        data[offset + 2],
        data[offset + 3],
        data[offset + 4],
        data[offset + 5],
        data[offset + 6],
        data[offset + 7],
    ]);

    Ok((amount_in, minimum_amount_out))
}
