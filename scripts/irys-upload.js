#!/usr/bin/env node
/**
 * Irys Upload Script
 *
 * Uploads data to Irys (Arweave bundler) using the official SDK.
 * Called from Rust backend via subprocess.
 *
 * Usage:
 *   node irys-upload.js --data <base64> --content-type <mime> [--network <devnet|mainnet>]
 *
 * Environment:
 *   IRYS_PRIVATE_KEY - Base58 encoded 64-byte Ed25519 keypair
 *   IRYS_NETWORK - Network to use (devnet/mainnet), defaults to devnet
 *
 * Output (JSON):
 *   Success: { "id": "...", "url": "https://gateway.irys.xyz/..." }
 *   Error: { "error": "error message" }
 */

const { Uploader } = require("@irys/upload");
const { Solana } = require("@irys/upload-solana");
const bs58Module = require("bs58");
// bs58 v6 uses default export
const bs58 = bs58Module.default || bs58Module;

async function main() {
    try {
        // Parse command line arguments
        const args = parseArgs(process.argv.slice(2));

        if (!args.data) {
            throw new Error("Missing required argument: --data");
        }
        if (!args.contentType) {
            throw new Error("Missing required argument: --content-type");
        }

        // Get network from args or env
        const network = args.network || process.env.IRYS_NETWORK || "devnet";

        // Get private key from env
        const privateKeyBase58 = process.env.IRYS_PRIVATE_KEY;
        if (!privateKeyBase58) {
            throw new Error("IRYS_PRIVATE_KEY environment variable is required");
        }

        // Decode the private key (64-byte keypair format)
        const keypairBytes = bs58.decode(privateKeyBase58);
        if (keypairBytes.length !== 64) {
            throw new Error(`Invalid private key length: expected 64, got ${keypairBytes.length}`);
        }

        // Irys SDK expects the full 64-byte keypair as base58
        const walletKey = privateKeyBase58;

        // Decode the data from base64
        const dataBuffer = Buffer.from(args.data, "base64");

        // Create the Irys uploader
        let uploaderBuilder = Uploader(Solana).withWallet(walletKey);

        if (network === "devnet") {
            // Devnet requires a devnet RPC URL
            const rpcUrl = process.env.SOLANA_RPC_URL || "https://api.devnet.solana.com";
            uploaderBuilder = uploaderBuilder.withRpc(rpcUrl).devnet();
        } else {
            // Mainnet - use configured RPC or default
            const rpcUrl = process.env.SOLANA_RPC_URL;
            if (rpcUrl) {
                uploaderBuilder = uploaderBuilder.withRpc(rpcUrl);
            }
        }

        const irysUploader = await uploaderBuilder;

        // Prepare tags
        const tags = [
            { name: "Content-Type", value: args.contentType }
        ];

        // Add any extra tags passed via --tag arguments
        if (args.tags && args.tags.length > 0) {
            for (const tag of args.tags) {
                const [name, value] = tag.split("=");
                if (name && value) {
                    tags.push({ name, value });
                }
            }
        }

        // Upload the data
        const receipt = await irysUploader.upload(dataBuffer, { tags });

        // Build response
        const response = {
            id: receipt.id,
            url: `https://gateway.irys.xyz/${receipt.id}`
        };

        // Output JSON response
        console.log(JSON.stringify(response));
        process.exit(0);

    } catch (error) {
        // Output error as JSON
        const errorResponse = {
            error: error.message || String(error)
        };
        console.log(JSON.stringify(errorResponse));
        process.exit(1);
    }
}

function parseArgs(argv) {
    const args = {
        data: null,
        contentType: null,
        network: null,
        tags: []
    };

    for (let i = 0; i < argv.length; i++) {
        switch (argv[i]) {
            case "--data":
                args.data = argv[++i];
                break;
            case "--content-type":
                args.contentType = argv[++i];
                break;
            case "--network":
                args.network = argv[++i];
                break;
            case "--tag":
                args.tags.push(argv[++i]);
                break;
        }
    }

    return args;
}

main();
