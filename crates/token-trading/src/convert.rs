//! Type conversion utilities between different Solana crate versions.
//!
//! Due to spl-token using older solana-* crates (v2.x) while solana-sdk uses
//! newer crates (v3.x), we need to convert between instruction and pubkey types.

use solana_sdk::{
    instruction::{AccountMeta as SdkAccountMeta, Instruction as SdkInstruction},
    pubkey::Pubkey as SdkPubkey,
};
use spl_token::solana_program::{
    instruction::{AccountMeta as SplAccountMeta, Instruction as SplInstruction},
    pubkey::Pubkey as SplPubkey,
};

/// Convert an SPL instruction to an SDK instruction.
///
/// This handles the version mismatch between spl-token (using solana 2.x types)
/// and solana-sdk (using solana 3.x types).
pub fn spl_to_sdk_instruction(spl_ix: SplInstruction) -> SdkInstruction {
    SdkInstruction {
        program_id: spl_to_sdk_pubkey(&spl_ix.program_id),
        accounts: spl_ix
            .accounts
            .into_iter()
            .map(|acc| SdkAccountMeta {
                pubkey: spl_to_sdk_pubkey(&acc.pubkey),
                is_signer: acc.is_signer,
                is_writable: acc.is_writable,
            })
            .collect(),
        data: spl_ix.data,
    }
}

/// Convert an SPL pubkey to an SDK pubkey.
pub fn spl_to_sdk_pubkey(spl_pk: &SplPubkey) -> SdkPubkey {
    SdkPubkey::new_from_array(spl_pk.to_bytes())
}

/// Convert an SDK pubkey to an SPL pubkey.
pub fn sdk_to_spl_pubkey(sdk_pk: &SdkPubkey) -> SplPubkey {
    SplPubkey::new_from_array(sdk_pk.to_bytes())
}

/// Convert an SDK instruction to an SPL instruction.
pub fn sdk_to_spl_instruction(sdk_ix: SdkInstruction) -> SplInstruction {
    SplInstruction {
        program_id: sdk_to_spl_pubkey(&sdk_ix.program_id),
        accounts: sdk_ix
            .accounts
            .into_iter()
            .map(|acc| SplAccountMeta {
                pubkey: sdk_to_spl_pubkey(&acc.pubkey),
                is_signer: acc.is_signer,
                is_writable: acc.is_writable,
            })
            .collect(),
        data: sdk_ix.data,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pubkey_roundtrip() {
        let original = SdkPubkey::new_unique();
        let spl = sdk_to_spl_pubkey(&original);
        let back = spl_to_sdk_pubkey(&spl);
        assert_eq!(original, back);
    }

    #[test]
    fn test_instruction_roundtrip() {
        let original = SdkInstruction {
            program_id: SdkPubkey::new_unique(),
            accounts: vec![SdkAccountMeta {
                pubkey: SdkPubkey::new_unique(),
                is_signer: true,
                is_writable: true,
            }],
            data: vec![1, 2, 3, 4],
        };

        let spl = sdk_to_spl_instruction(original.clone());
        let back = spl_to_sdk_instruction(spl);

        assert_eq!(original.program_id, back.program_id);
        assert_eq!(original.data, back.data);
        assert_eq!(original.accounts.len(), back.accounts.len());
    }
}
