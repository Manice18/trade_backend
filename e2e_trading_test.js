#!/usr/bin/env node

/**
 * E2E Trading Flow Test for stream.fun
 *
 * This script validates the complete trading flow on staging:
 * - Creates SSH tunnel to staging database via bastion
 * - Creates/validates dev user account
 * - Authenticates via dev login endpoint
 * - Creates a new token
 * - Executes multiple buy orders
 * - Subscribes to WebSocket for OHLCV updates
 * - Validates chart history API
 * - Executes sell order
 * - Verifies user profile
 * - Checks for errors
 *
 * Usage:
 *   node e2e_trading_test.js --env .env.trading-test
 */

const fs = require("fs");
const path = require("path");
const { spawn, execSync } = require("child_process");
const { Client: PgClient } = require("pg");
const WebSocket = require("ws");
const {
  ensureDirForFile,
  loadEnvFile,
  parseArgs,
  parseCsv,
} = require("./utils");

// === Configuration Loading ===
const args = parseArgs(process.argv.slice(2));
const envPath = args.env || path.join(__dirname, ".env.trading-test");
loadEnvFile(envPath);

const API_BASE_URL = (process.env.API_BASE_URL || "http://localhost:3000").replace(/\/$/, "");
const TRADE_API_VERSION = (process.env.TRADE_API_VERSION || args.tradeVersion || "v1").toLowerCase();
const TRADE_BASE_PATH = TRADE_API_VERSION === "v2" ? "/api/v2/trade" : "/api/v1/trade";
const DEV_AUTH_TOKEN = process.env.DEV_AUTH_TOKEN || "secret123";
const USE_LOCAL_DB = process.env.USE_LOCAL_DB === "true";
const BASTION_IP = process.env.BASTION_IP;
const RDS_ENDPOINT = process.env.RDS_ENDPOINT;
// For local DB we default to 5432, for SSH tunnel we keep 5434 as before
const DB_LOCAL_PORT = Number(process.env.DB_LOCAL_PORT || (USE_LOCAL_DB ? 5432 : 5434));
const DB_HOST = process.env.DB_HOST || "localhost";
const DB_PORT = Number(process.env.DB_PORT || DB_LOCAL_PORT);
const DB_USER = process.env.DB_USER || "streamfun_admin";
const DB_PASSWORD = process.env.DB_PASSWORD;
const DB_NAME = process.env.DB_NAME || "streamfun";

const TEST_USER = process.env.TEST_USER || "trader_dev";
const TEST_USER_ID = process.env.TEST_USER_ID || "44444444-4444-4444-4444-444444444444";
const TEST_USER_EMAIL = process.env.TEST_USER_EMAIL || "trader@example.com";

const TOKEN_NAME = process.env.TOKEN_NAME || "E2ETestToken";
const TOKEN_SYMBOL = process.env.TOKEN_SYMBOL || "E2E";
const TOKEN_DESCRIPTION = process.env.TOKEN_DESCRIPTION || "End-to-end test token";
// Many backends require a metadata URI on token creation.
// For local/dev testing, you can point this at any reachable JSON (or your own uploaded metadata).
const TOKEN_URI =
  process.env.TOKEN_URI ||
  process.env.URI ||
  "https://gateway.irys.xyz/44CoUxuWqRd824AhVCAnBDnpv3zAz3mvahpGvmGu9dHz";
// NOTE: keep as string/number for JSON payloads; convert explicitly when doing BigInt math.
const PS_BASE_TOKEN_AMOUNT = process.env.PS_BASE_TOKEN_AMOUNT || 100000;
const EXISTING_TOKEN_MINT = process.env.EXISTING_TOKEN_MINT;

const BUY_ORDER_COUNT = Number(process.env.BUY_ORDER_COUNT || 5);
const BUY_BASE_AMOUNT = Number(process.env.BUY_BASE_AMOUNT || 50000000);
const SELL_AMOUNT = process.env.SELL_AMOUNT || "50000000000";

const WS_URL = process.env.WS_URL || "wss://api-staging.stream.fun/ws/v1";
const OHLC_INTERVAL_MS = Number(process.env.OHLC_INTERVAL_MS || 60000);
const WS_LISTEN_DURATION_SECONDS = Number(process.env.WS_LISTEN_DURATION_SECONDS || 30);

const CHART_INTERVALS = parseCsv(process.env.CHART_INTERVALS || "1s,1m,5m,15m,1h,4h,1d");
const CHART_LIMIT = Number(process.env.CHART_LIMIT || 100);

const REPORT_PATH = args.out || process.env.REPORT_PATH || path.join(__dirname, "trading_test_report.json");
const DETAILED_LOG_PATH = args.log || process.env.DETAILED_LOG_PATH || path.join(__dirname, "trading_test_detailed.log");
const VERBOSE = process.env.VERBOSE === "true" || args.verbose === "true";

const REQUEST_TIMEOUT_MS = Number(process.env.REQUEST_TIMEOUT_MS || 30000);
const TOKEN_CREATE_TIMEOUT_MS = Number(process.env.TOKEN_CREATE_TIMEOUT_MS || 60000);
const TRADE_TIMEOUT_MS = Number(process.env.TRADE_TIMEOUT_MS || 30000);
const TRADE_STATUS_POLL_INTERVAL_MS = Number(process.env.TRADE_STATUS_POLL_INTERVAL_MS || 2000);
const TRADE_STATUS_TIMEOUT_MS = Number(process.env.TRADE_STATUS_TIMEOUT_MS || 90000);

// === State Management ===
let dbClient = null;
let sshTunnelActive = false;
let shuttingDown = false;
let wsConnection = null;
let detailedLogStream = null;
let authToken = null;
let serverWalletAddress = null;
let tokenMint = null;
let giftVaultAddress = null;
let stickerCollectionAddress = null;
let stickerMint = null;
let authUserId = null;

const report = {
  startTime: new Date().toISOString(),
  config: {
    apiBaseUrl: API_BASE_URL,
    tradeApiVersion: TRADE_API_VERSION,
    testUser: TEST_USER,
    buyOrderCount: BUY_ORDER_COUNT,
    chartIntervals: CHART_INTERVALS,
  },
  setup: {},
  authentication: {},
  tokenCreation: {},
  buyOrders: [],
  sellOrder: {},
  websocket: {
    connected: false,
    subscribed: false,
    ohlcEvents: [],
    tradeEvents: [],
    mcapEvents: [],
    userTransactionEvents: [],
  },
  chartHistory: [],
  userTokenAccountInit: {},
  vestingInfo: {},
  vestingClaim: {},
  giftVault: {
    status: {},
    creation: {},
    stickerCollection: {
      existingCollections: {},
      creation: {},
      priceUpdate: {},
      purchase: {},
      burn: {},
    },
  },
  userProfile: {},
  latency: {},
  validation: {
    passed: 0,
    failed: 0,
    details: [],
  },
  detailedLogs: [],
  summary: { allPassed: false },
};

// === Utility Functions ===
function initDetailedLog() {
  ensureDirForFile(DETAILED_LOG_PATH);
  detailedLogStream = fs.createWriteStream(DETAILED_LOG_PATH, { flags: "w" });
  detailedLogStream.write(`=== E2E Trading Test Detailed Log ===\n`);
  detailedLogStream.write(`Started: ${new Date().toISOString()}\n\n`);
}

function log(message) {
  const timestamp = new Date().toISOString();
  console.log(`[${timestamp}] ${message}`);
  if (detailedLogStream) {
    detailedLogStream.write(`[${timestamp}] ${message}\n`);
  }
}

function logDetailed(category, message, data = null) {
  const timestamp = new Date().toISOString();
  const entry = { timestamp, category, message, data };
  report.detailedLogs.push(entry);

  if (detailedLogStream) {
    detailedLogStream.write(`[${timestamp}] [${category.toUpperCase()}] ${message}\n`);
    if (data) {
      detailedLogStream.write(`Data: ${JSON.stringify(data, null, 2)}\n`);
    }
    detailedLogStream.write("\n");
  }

  if (VERBOSE && data) {
    console.log(`[${timestamp}] [${category.toUpperCase()}] ${message}`);
    console.log(JSON.stringify(data, null, 2));
  }
}

function logSuccess(message, data = null) {
  log(`SUCCESS: ${message}`);
  logDetailed("success", message, data);
  report.validation.passed++;
  report.validation.details.push({ status: "pass", message, data });
}

function logError(message, data = null) {
  log(`ERROR: ${message}`);
  logDetailed("error", message, data);
  report.validation.failed++;
  report.validation.details.push({ status: "fail", message, data });
}

function logWarning(message, data = null) {
  log(`WARNING: ${message}`);
  logDetailed("warning", message, data);
}

function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function fetchWithTimeout(url, options = {}, timeoutMs = REQUEST_TIMEOUT_MS) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), timeoutMs);

  try {
    const response = await fetch(url, {
      ...options,
      signal: controller.signal,
    });
    clearTimeout(timeout);
    return response;
  } catch (error) {
    clearTimeout(timeout);
    throw error;
  }
}

// === SSH Tunnel Management ===
async function setupSshTunnel() {
  // When using a local database, skip SSH tunnel entirely
  if (USE_LOCAL_DB) {
    log("USE_LOCAL_DB=true - skipping SSH tunnel setup and using local database");
    sshTunnelActive = false;
    return { success: true, message: "Using local DB, SSH tunnel skipped" };
  }

  log("Setting up SSH tunnel to staging database...");

  try {
    // Check if tunnel already exists
    try {
      execSync(`pgrep -f "ssh.*${DB_LOCAL_PORT}:${RDS_ENDPOINT}:5432"`, { stdio: "ignore" });
      log(`SSH tunnel already active on port ${DB_LOCAL_PORT}`);
      sshTunnelActive = true;
      return { success: true, message: "Tunnel already active" };
    } catch (e) {
      // Tunnel doesn't exist, create it
    }

    // Create tunnel in background
    const tunnelScript = path.join(__dirname, "../../scripts/staging-tunnel.sh");
    if (fs.existsSync(tunnelScript)) {
      execSync(`"${tunnelScript}" --background --port ${DB_LOCAL_PORT}`, { stdio: "inherit" });
    } else {
      // Fallback: create tunnel manually
      log("Tunnel script not found, creating tunnel manually...");
      spawn("ssh", [
        "-f", "-N", "-L",
        `${DB_LOCAL_PORT}:${RDS_ENDPOINT}:5432`,
        `ec2-user@${BASTION_IP}`,
      ], { detached: true, stdio: "ignore" });
    }

    await wait(3000); // Wait for tunnel to establish

    // Verify tunnel is active
    execSync(`pgrep -f "ssh.*${DB_LOCAL_PORT}:${RDS_ENDPOINT}:5432"`, { stdio: "ignore" });
    sshTunnelActive = true;
    log("SSH tunnel established successfully");
    return { success: true, message: "Tunnel created" };
  } catch (error) {
    return { success: false, message: error.message };
  }
}

// === Database Operations ===
async function connectToDatabase() {
  if (!DB_PASSWORD) {
    throw new Error("DB_PASSWORD not set in environment");
  }

  const dbLabel = USE_LOCAL_DB ? "local database" : "staging database";
  log(`Connecting to ${dbLabel}...`);
  
  const dbConfig = {
    host: DB_HOST,
    port: DB_PORT,
    user: DB_USER,
    password: DB_PASSWORD,
    database: DB_NAME,
  };
  
  // Only use SSL for remote/staging databases, not local
  if (!USE_LOCAL_DB) {
    dbConfig.ssl = { rejectUnauthorized: false };
  }
  
  dbClient = new PgClient(dbConfig);

  await dbClient.connect();
  log("Database connection established");
}

async function disconnectFromDatabase() {
  if (dbClient) {
    await dbClient.end();
    log("Database disconnected");
  }
}

async function createDevUserIfNeeded() {
  log(`Checking if user ${TEST_USER} exists...`);

  const checkQuery = `SELECT id, username, server_wallet_address FROM users WHERE id = $1 OR username = $2`;
  const result = await dbClient.query(checkQuery, [TEST_USER_ID, TEST_USER]);

  if (result.rows.length > 0) {
    log(`User ${TEST_USER} already exists (ID: ${result.rows[0].id})`);
    return { created: false, user: result.rows[0] };
  }

  log(`Creating user ${TEST_USER}...`);
  const insertQuery = `
    INSERT INTO users (
      id, username, email,
      wallet_provider, wallet_type,
      privy_user_id, delegation_status,
      created_at, updated_at
    )
    VALUES ($1, $2, $3, 'privy', 'privy_embedded', $4, 'active', NOW(), NOW())
    RETURNING id, username, server_wallet_address
  `;

  const insertResult = await dbClient.query(insertQuery, [
    TEST_USER_ID,
    TEST_USER,
    TEST_USER_EMAIL,
    `did:privy:${TEST_USER}_test`,
  ]);

  log(`User ${TEST_USER} created successfully`);
  return { created: true, user: insertResult.rows[0] };
}

// === Authentication ===
async function devLogin() {
  log(`Authenticating as ${TEST_USER}...`);
  const startTime = Date.now();

  const response = await fetchWithTimeout(`${API_BASE_URL}/api/v1/auth/dev/login`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      username: TEST_USER,
      dev_token: DEV_AUTH_TOKEN,
    }),
  });

  const latency = Date.now() - startTime;
  report.latency.devLogin = latency;

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Dev login failed (${response.status}): ${text}`);
  }

  const data = await response.json();
  authToken = data.token;
  serverWalletAddress = data.user?.server_wallet_address;
  authUserId = data.user?.id;

  report.authentication = {
    success: true,
    latencyMs: latency,
    hasToken: !!authToken,
    serverWalletAddress,
    userId: authUserId,
    username: data.user?.username,
  };

  log(`Authentication successful (${latency}ms)`);
  log(`Server wallet address: ${serverWalletAddress || "NOT SET - will be created"}`);

  return data;
}

// === Token Operations ===
async function createToken() {
  if (EXISTING_TOKEN_MINT) {
    log(`Using existing token: ${EXISTING_TOKEN_MINT}`);
    tokenMint = EXISTING_TOKEN_MINT;
    report.tokenCreation = { skipped: true, existingMint: EXISTING_TOKEN_MINT };
    return { token_mint: EXISTING_TOKEN_MINT };
  }

  log("Creating new token...");
  const startTime = Date.now();

  const response = await fetchWithTimeout(
    `${API_BASE_URL}/api/v1/token/create`,
    {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        name: TOKEN_NAME,
        symbol: TOKEN_SYMBOL,
        description: TOKEN_DESCRIPTION,
        uri: TOKEN_URI,
        ps_base_token_amount: PS_BASE_TOKEN_AMOUNT,
      }),
    },
    TOKEN_CREATE_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;
  report.latency.tokenCreate = latency;

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Token creation failed (${response.status}): ${text}`);
  }

  const data = await response.json();
  tokenMint = data.token_mint;

  report.tokenCreation = {
    success: true,
    latencyMs: latency,
    tokenMint: data.token_mint,
    poolAddress: data.pool_address,
    signature: data.signature,
  };

  log(`Token created: ${tokenMint} (${latency}ms)`);
  return data;
}

// === Private Stream Config ===
async function updatePrivateStreamTokenAmount(newAmount) {
  log(`Updating private stream base token amount to ${newAmount}...`);
  const startTime = Date.now();

  const response = await fetchWithTimeout(
    `${API_BASE_URL}/api/v1/token/private-stream/update-amount`,
    {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        token_mint: tokenMint,
        ps_base_amount: newAmount,
      }),
    },
    TRADE_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;

  if (!response.ok) {
    const text = await response.text();
    throw new Error(
      `Update private stream token amount failed (${response.status}): ${text}`
    );
  }

  const data = await response.json();
  log(`Private stream token amount updated (${latency}ms):`);
  log(`  Signature: ${data.signature}`);

  return {
    success: true,
    latencyMs: latency,
    signature: data.signature,
  };
}

// === Vesting Operations ===
async function getVestingInfo(tokenMint) {
  log(`Getting vesting info for token: ${tokenMint}`);
  const startTime = Date.now();

  const response = await fetchWithTimeout(
    `${API_BASE_URL}/api/v1/token/${tokenMint}/vesting`,
    {
      method: "GET",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
    },
    REQUEST_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Get vesting info failed (${response.status}): ${text}`);
  }

  const data = await response.json();
  log(`Vesting info retrieved (${latency}ms):`);
  log(`  Base locker: ${data.base_locker}`);
  log(`  Escrow address: ${data.escrow_address}`);
  log(`  Claimable amount: ${data.claimable_amount}`);
  log(`  Total claimed: ${data.total_claimed_amount}`);
  log(`  Cliff time: ${new Date(data.cliff_time * 1000).toISOString()}`);
  log(`  Frequency: ${data.frequency}s`);
  log(`  Amount per period: ${data.amount_per_period}`);

  return {
    success: true,
    latencyMs: latency,
    data,
  };
}

async function claimVesting(tokenMint, maxAmount = null) {
  log(`Claiming vested tokens for token: ${tokenMint}${maxAmount ? ` (max: ${maxAmount})` : ""}`);
  const startTime = Date.now();

  const body = maxAmount ? { max_amount: String(maxAmount) } : {};

  const response = await fetchWithTimeout(
    `${API_BASE_URL}/api/v1/token/${tokenMint}/vesting/claim`,
    {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(body),
    },
    TRADE_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Claim vesting failed (${response.status}): ${text}`);
  }

  const data = await response.json();
  log(`Vesting claim successful (${latency}ms):`);
  log(`  Signature: ${data.signature}`);
  log(`  Amount claimed: ${data.amount_claimed}`);
  log(`  Escrow address: ${data.escrow_address}`);

  return {
    success: true,
    latencyMs: latency,
    signature: data.signature,
    amountClaimed: data.amount_claimed,
    escrowAddress: data.escrow_address,
  };
}

// === User Token Account Operations ===
async function initializeUserTokenAccount(tokenMint) {
  log(`Initializing user token account for token: ${tokenMint}`);
  const startTime = Date.now();

  const response = await fetchWithTimeout(
    `${API_BASE_URL}/api/v1/token/${tokenMint}/initialize-account`,
    {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
    },
    REQUEST_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Initialize user token account failed (${response.status}): ${text}`);
  }

  const data = await response.json();
  log(`User token account initialized (${latency}ms):`);
  log(`  Signature: ${data.signature}`);
  log(`  User token account: ${data.user_token_account}`);

  return {
    success: true,
    latencyMs: latency,
    signature: data.signature,
    userTokenAccount: data.user_token_account,
  };
}

// === Trading Operations ===
async function getQuote(side, amount) {
  const url = `${API_BASE_URL}${TRADE_BASE_PATH}/quote?token_mint=${tokenMint}&side=${side}&amount=${amount}`;
  const response = await fetchWithTimeout(url);

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Quote failed (${response.status}): ${text}`);
  }

  return response.json();
}

async function waitForTradeStatus(identifier, startTimeMs) {
  const statusUrl = `${API_BASE_URL}${TRADE_BASE_PATH}/status/${identifier}`;
  const deadline = Date.now() + TRADE_STATUS_TIMEOUT_MS;
  const headers = authToken ? { "Authorization": `Bearer ${authToken}` } : {};

  while (Date.now() < deadline) {
    const response = await fetchWithTimeout(
      statusUrl,
      { headers },
      REQUEST_TIMEOUT_MS
    );
    if (!response.ok) {
      const text = await response.text();
      return {
        success: false,
        status: "unknown",
        error: `Status check failed (${response.status}): ${text}`,
        confirmationLatencyMs: Date.now() - startTimeMs,
      };
    }

    const data = await response.json();
    const status = (data.status || "").toLowerCase();

    if (status === "confirmed" || status === "failed") {
      return {
        success: status === "confirmed",
        status,
        signature: data.signature,
        amountOut: data.amount_out,
        price: data.price,
        confirmationLatencyMs: Date.now() - startTimeMs,
      };
    }

    await wait(TRADE_STATUS_POLL_INTERVAL_MS);
  }

  return {
    success: false,
    status: "timeout",
    error: "Timed out waiting for trade confirmation",
    confirmationLatencyMs: Date.now() - startTimeMs,
  };
}

function normalizeString(value) {
  return (value || "").toString().toLowerCase();
}

async function waitForUserTransactionEvent({
  expectedStatus,
  expectedTradeType,
  expectedAmountIn,
  expectedSignature,
  expectedTokenMint,
  startTimeMs,
  timeoutMs = TRADE_STATUS_TIMEOUT_MS,
}) {
  const deadline = Date.now() + timeoutMs;
  const statusMatch = normalizeString(expectedStatus);
  const tradeTypeMatch = normalizeString(expectedTradeType);
  const amountMatch =
    expectedAmountIn !== undefined && expectedAmountIn !== null
      ? String(expectedAmountIn)
      : null;

  while (Date.now() < deadline) {
    const match = report.websocket.userTransactionEvents.find((event) => {
      if (!event?.data) {
        return false;
      }

      if (startTimeMs && event.receivedAtMs < startTimeMs) {
        return false;
      }

      if (statusMatch && normalizeString(event.data.status) !== statusMatch) {
        return false;
      }

      if (tradeTypeMatch && normalizeString(event.data.trade_type) !== tradeTypeMatch) {
        return false;
      }

      if (expectedTokenMint && event.data.token_mint !== expectedTokenMint) {
        return false;
      }

      if (amountMatch && event.data.amount_in !== amountMatch) {
        return false;
      }

      if (expectedSignature && event.data.signature !== expectedSignature) {
        return false;
      }

      return true;
    });

    if (match) {
      return {
        ...match,
        latencyMs: startTimeMs ? match.receivedAtMs - startTimeMs : null,
      };
    }

    await wait(200);
  }

  return null;
}

async function executeBuy(amountSol, orderNum) {
  log(`Executing buy order #${orderNum} (${amountSol} lamports)...`);
  const startTime = Date.now();
  const isV2 = TRADE_API_VERSION === "v2";
  const wsEnabled = report.websocket.connected && wsConnection;
  const wsPendingPromise = wsEnabled && isV2
    ? waitForUserTransactionEvent({
        expectedStatus: "pending",
        expectedTradeType: "buy",
        expectedAmountIn: String(amountSol),
        expectedTokenMint: tokenMint,
        startTimeMs: startTime,
      })
    : Promise.resolve(null);
  const wsConfirmedPromise = wsEnabled
    ? waitForUserTransactionEvent({
        expectedStatus: "confirmed",
        expectedTradeType: "buy",
        expectedAmountIn: String(amountSol),
        expectedTokenMint: tokenMint,
        startTimeMs: startTime,
      })
    : Promise.resolve(null);

  const response = await fetchWithTimeout(
    `${API_BASE_URL}${TRADE_BASE_PATH}/buy`,
    {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        token_mint: tokenMint,
        amount_sol: String(amountSol),
        minimum_tokens_out: "0",
        idempotency_key: `buy-e2e-${Date.now()}-${orderNum}`,
      }),
    },
    TRADE_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;

  if (!response.ok) {
    const text = await response.text();
    return {
      success: false,
      orderNum,
      error: `Buy failed (${response.status}): ${text}`,
      latencyMs: latency,
    };
  }

  const data = await response.json();

  let confirmationLatencyMs = latency;
  let status = "confirmed";
  let signature = data.signature;
  let amountReceived = data.amount_received;
  let price = data.price;

  if (TRADE_API_VERSION === "v2") {
    const identifier = data.signature || data.order_id;
    const statusResult = await waitForTradeStatus(identifier, startTime);
    confirmationLatencyMs = statusResult.confirmationLatencyMs;
    status = statusResult.status;
    signature = statusResult.signature || signature;
    amountReceived = statusResult.amountOut || amountReceived;
    price = statusResult.price || price;
    if (!statusResult.success) {
      return {
        success: false,
        orderNum,
        latencyMs: latency,
        confirmationLatencyMs,
        error: statusResult.error || `Buy not confirmed (status=${status})`,
      };
    }
  }

  const wsPendingEvent = await wsPendingPromise;
  const wsConfirmedEvent = await wsConfirmedPromise;
  const wsPendingLatencyMs = wsPendingEvent ? wsPendingEvent.latencyMs : null;
  const wsConfirmedLatencyMs = wsConfirmedEvent ? wsConfirmedEvent.latencyMs : null;

  if (wsPendingLatencyMs !== null) {
    log(`WS pending received in ${wsPendingLatencyMs}ms`);
  }
  if (wsConfirmedLatencyMs !== null) {
    log(`WS confirmed received in ${wsConfirmedLatencyMs}ms`);
  }

  const result = {
    success: true,
    orderNum,
    latencyMs: latency,
    confirmationLatencyMs,
    wsPendingLatencyMs,
    wsConfirmedLatencyMs,
    signature,
    amountReceived,
    amountSpent: data.amount_spent || String(amountSol),
    price,
    status,
  };

  const displaySig = signature ? signature.substring(0, 16) : "pending";
  log(
    `Buy #${orderNum} complete: ${confirmationLatencyMs}ms (${TRADE_API_VERSION}) - ${displaySig}...`
  );
  return result;
}

async function executeSell(amountTokens) {
  log(`Executing sell order (${amountTokens} tokens)...`);
  const startTime = Date.now();
  const isV2 = TRADE_API_VERSION === "v2";
  const wsEnabled = report.websocket.connected && wsConnection;
  const wsPendingPromise = wsEnabled && isV2
    ? waitForUserTransactionEvent({
        expectedStatus: "pending",
        expectedTradeType: "sell",
        expectedAmountIn: String(amountTokens),
        expectedTokenMint: tokenMint,
        startTimeMs: startTime,
      })
    : Promise.resolve(null);
  const wsConfirmedPromise = wsEnabled
    ? waitForUserTransactionEvent({
        expectedStatus: "confirmed",
        expectedTradeType: "sell",
        expectedAmountIn: String(amountTokens),
        expectedTokenMint: tokenMint,
        startTimeMs: startTime,
      })
    : Promise.resolve(null);

  const response = await fetchWithTimeout(
    `${API_BASE_URL}${TRADE_BASE_PATH}/sell`,
    {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        token_mint: tokenMint,
        amount_tokens: String(amountTokens),
        minimum_sol_out: "0",
        idempotency_key: `sell-e2e-${Date.now()}`,
      }),
    },
    TRADE_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;
  report.latency.sellOrder = latency;

  if (!response.ok) {
    const text = await response.text();
    return {
      success: false,
      error: `Sell failed (${response.status}): ${text}`,
      latencyMs: latency,
    };
  }

  const data = await response.json();

  let confirmationLatencyMs = latency;
  let status = "confirmed";
  let signature = data.signature;
  let amountReceived = data.amount_received;
  let price = data.price;

  if (TRADE_API_VERSION === "v2") {
    const identifier = data.signature || data.order_id;
    const statusResult = await waitForTradeStatus(identifier, startTime);
    confirmationLatencyMs = statusResult.confirmationLatencyMs;
    status = statusResult.status;
    signature = statusResult.signature || signature;
    amountReceived = statusResult.amountOut || amountReceived;
    price = statusResult.price || price;
    if (!statusResult.success) {
      report.sellOrder = {
        success: false,
        latencyMs: latency,
        confirmationLatencyMs,
        error: statusResult.error || `Sell not confirmed (status=${status})`,
      };
      return report.sellOrder;
    }
  }

  const wsPendingEvent = await wsPendingPromise;
  const wsConfirmedEvent = await wsConfirmedPromise;
  const wsPendingLatencyMs = wsPendingEvent ? wsPendingEvent.latencyMs : null;
  const wsConfirmedLatencyMs = wsConfirmedEvent ? wsConfirmedEvent.latencyMs : null;

  if (wsPendingLatencyMs !== null) {
    log(`WS pending received in ${wsPendingLatencyMs}ms`);
  }
  if (wsConfirmedLatencyMs !== null) {
    log(`WS confirmed received in ${wsConfirmedLatencyMs}ms`);
  }

  report.sellOrder = {
    success: true,
    latencyMs: latency,
    confirmationLatencyMs,
    wsPendingLatencyMs,
    wsConfirmedLatencyMs,
    signature,
    amountReceived,
    amountSpent: data.amount_spent || String(amountTokens),
    price,
    status,
  };

  const displaySig = signature ? signature.substring(0, 16) : "pending";
  log(
    `Sell complete: ${confirmationLatencyMs}ms (${TRADE_API_VERSION}) - ${displaySig}...`
  );
  return report.sellOrder;
}

// === WebSocket Operations ===
function buildWebSocketUrl() {
  if (!authToken) {
    return WS_URL;
  }

  try {
    const url = new URL(WS_URL);
    url.searchParams.set("token", authToken);
    return url.toString();
  } catch (error) {
    logWarning(`Failed to append auth token to WS_URL: ${error.message}`);
    return WS_URL;
  }
}

function connectWebSocket() {
  return new Promise((resolve, reject) => {
    const wsUrl = buildWebSocketUrl();
    log(`Connecting to WebSocket: ${wsUrl}`);
    wsConnection = new WebSocket(wsUrl);

    const timeout = setTimeout(() => {
      reject(new Error("WebSocket connection timeout"));
    }, 10000);

    wsConnection.on("open", () => {
      clearTimeout(timeout);
      log("WebSocket connected");
      report.websocket.connected = true;
      resolve();
    });

    wsConnection.on("error", (error) => {
      clearTimeout(timeout);
      reject(error);
    });

    wsConnection.on("message", (data) => {
      try {
        const msg = JSON.parse(data.toString());
        handleWebSocketMessage(msg);
      } catch (e) {
        logWarning(`Failed to parse WebSocket message: ${e.message}`);
      }
    });

    wsConnection.on("close", () => {
      log("WebSocket disconnected");
    });
  });
}

function handleWebSocketMessage(msg) {
  const timestamp = new Date().toISOString();

  if (msg.type === "subscribed") {
    log(`Subscribed to channels: ${msg.channels?.join(", ")}`);
    report.websocket.subscribed = true;
  } else if (msg.type === "ohlc" || msg.type === "ohlcsnapshot" || msg.type === "ohlc_snapshot") {
    log(`OHLC Event: ${msg.type}`);
    report.websocket.ohlcEvents.push({ timestamp, type: msg.type, data: msg.data || msg.candles });
    logDetailed("websocket", `OHLC ${msg.type}`, msg);
  } else if (msg.type === "trade" || msg.type === "tradessnapshot" || msg.type === "trades_snapshot") {
    log(`Trade Event: ${msg.type}`);
    report.websocket.tradeEvents.push({ timestamp, type: msg.type, data: msg.data || msg.trades });
    logDetailed("websocket", `Trade ${msg.type}`, msg);
  } else if (msg.type === "usertransaction") {
    log(`User Transaction Event: ${msg.data?.status || "unknown"}`);
    report.websocket.userTransactionEvents.push({
      timestamp,
      receivedAtMs: Date.now(),
      data: msg.data,
    });
    logDetailed("websocket", "User transaction", msg);
  } else if (msg.type === "tokendetails" || msg.type === "tokendetailssnapshot" || msg.type === "token_details_snapshot") {
    log(`Market Cap Event: ${msg.type}`);
    report.websocket.mcapEvents.push({ timestamp, type: msg.type, data: msg.data });
    logDetailed("websocket", `Market Cap ${msg.type}`, msg);
  } else if (msg.type === "pong") {
    // Ignore pong
  } else if (msg.type === "error") {
    logWarning(`WebSocket error: ${msg.message}`);
  } else {
    logDetailed("websocket", `Unknown message type: ${msg.type}`, msg);
  }
}

function subscribeToChannels() {
  if (!wsConnection || wsConnection.readyState !== WebSocket.OPEN) {
    throw new Error("WebSocket not connected");
  }

  const channels = [
    `ohlc:${tokenMint}:${OHLC_INTERVAL_MS}`,
    `trades:${tokenMint}`,
    `token:${tokenMint}`,
  ];

  if (authUserId) {
    channels.push(`user:${authUserId}:transactions`);
  }

  log(`Subscribing to: ${channels.join(", ")}`);

  // Note: Use "method" not "type" for client messages
  wsConnection.send(JSON.stringify({
    method: "subscribe",
    channels,
    id: 1,
  }));
}

function closeWebSocket() {
  if (wsConnection) {
    wsConnection.close();
    wsConnection = null;
  }
}

// === Chart History API ===
async function testChartHistory() {
  log("Testing chart history API...");

  for (const interval of CHART_INTERVALS) {
    const startTime = Date.now();
    const url = `${API_BASE_URL}/api/v1/chart/history?token_mint=${tokenMint}&interval=${interval}&limit=${CHART_LIMIT}`;

    try {
      const response = await fetchWithTimeout(url);
      const latency = Date.now() - startTime;

      if (!response.ok) {
        const text = await response.text();
        report.chartHistory.push({
          interval,
          success: false,
          error: `${response.status}: ${text}`,
          latencyMs: latency,
        });
        logError(`Chart ${interval}: Failed (${response.status})`);
        continue;
      }

      const data = await response.json();
      const candleCount = data.candles?.length || 0;

      report.chartHistory.push({
        interval,
        success: true,
        latencyMs: latency,
        candleCount,
        intervalMs: data.interval_ms,
      });

      log(`Chart ${interval}: ${latency}ms, ${candleCount} candles`);
    } catch (error) {
      report.chartHistory.push({
        interval,
        success: false,
        error: error.message,
        latencyMs: Date.now() - startTime,
      });
      logError(`Chart ${interval}: ${error.message}`);
    }
  }
}

// === Gift Vault Operations ===
async function getGiftVaultStatus() {
  log("Checking gift vault status...");
  const startTime = Date.now();

  const response = await fetchWithTimeout(
    `${API_BASE_URL}/api/v1/gift-vault/status`,
    {
      method: "GET",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
    },
    REQUEST_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Get gift vault status failed (${response.status}): ${text}`);
  }

  const data = await response.json();
  log(`Gift vault status retrieved (${latency}ms):`);
  log(`  Exists: ${data.exists}`);
  if (data.gift_vault_address) {
    log(`  Address: ${data.gift_vault_address}`);
    giftVaultAddress = data.gift_vault_address;
  }

  return {
    success: true,
    latencyMs: latency,
    data,
  };
}

async function createGiftVault() {
  log("Creating gift vault...");
  const startTime = Date.now();

  const response = await fetchWithTimeout(
    `${API_BASE_URL}/api/v1/gift-vault/create`,
    {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
    },
    TRADE_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Create gift vault failed (${response.status}): ${text}`);
  }

  const data = await response.json();
  giftVaultAddress = data.gift_vault;
  log(`Gift vault created (${latency}ms):`);
  log(`  Signature: ${data.signature}`);
  log(`  Gift vault: ${giftVaultAddress}`);

  return {
    success: true,
    latencyMs: latency,
    signature: data.signature,
    giftVault: giftVaultAddress,
  };
}

async function getStickerCollections() {
  log("Getting sticker collections...");
  const startTime = Date.now();

  const response = await fetchWithTimeout(
    `${API_BASE_URL}/api/v1/gift-vault/collections`,
    {
      method: "GET",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
    },
    REQUEST_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Get sticker collections failed (${response.status}): ${text}`);
  }

  const data = await response.json();
  log(`Sticker collections retrieved (${latency}ms):`);
  log(`  Found ${data.collections.length} collection(s)`);
  data.collections.forEach((c, idx) => {
    log(`  Collection ${idx + 1}: ${c.name} (count: ${c.collection_count})`);
  });

  return {
    success: true,
    latencyMs: latency,
    collections: data.collections,
  };
}

async function createStickerCollection(collectionCount = 0) {
  log(`Creating sticker collection #${collectionCount}...`);
  const startTime = Date.now();

  const requestBody = {
    name: `Test Sticker Collection ${collectionCount}`,
    symbol: `TSC${collectionCount}`,
    uri: TOKEN_URI, // Reuse token URI for testing
    total_supply: 1000000,
    price: 1000000, // 0.001 SOL in lamports
    is_one_time_use: true,
    is_private_stream: false,
    collection_count: collectionCount,
  };

  const response = await fetchWithTimeout(
    `${API_BASE_URL}/api/v1/gift-vault/sticker-collection/create`,
    {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(requestBody),
    },
    TRADE_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Create sticker collection failed (${response.status}): ${text}`);
  }

  const data = await response.json();
  stickerCollectionAddress = data.sticker_collection;
  stickerMint = data.mint; // Mint is now returned from the API
  log(`Sticker collection created (${latency}ms):`);
  log(`  Signature: ${data.signature}`);
  log(`  Sticker collection: ${stickerCollectionAddress}`);
  log(`  Mint: ${stickerMint}`);

  return {
    success: true,
    latencyMs: latency,
    signature: data.signature,
    stickerCollection: stickerCollectionAddress,
    mint: stickerMint,
    requestBody,
  };
}

async function updateStickerCollectionPrice(newPrice) {
  log(`Updating sticker collection price to ${newPrice} lamports...`);
  const startTime = Date.now();

  const requestBody = {
    new_price: newPrice,
    gift_vault: giftVaultAddress,
    sticker_collection: stickerCollectionAddress,
  };

  const response = await fetchWithTimeout(
    `${API_BASE_URL}/api/v1/gift-vault/sticker-collection/update-price`,
    {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(requestBody),
    },
    TRADE_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Update sticker collection price failed (${response.status}): ${text}`);
  }

  const data = await response.json();
  log(`Sticker collection price updated (${latency}ms):`);
  log(`  Signature: ${data.signature}`);

  return {
    success: true,
    latencyMs: latency,
    signature: data.signature,
  };
}

async function buySticker(amount, creatorTokenAccount) {
  log(`Buying ${amount} stickers...`);
  const startTime = Date.now();

  const requestBody = {
    gift_vault: giftVaultAddress,
    sticker_collection: stickerCollectionAddress,
    mint: stickerMint,
    creator_token_account: creatorTokenAccount,
    amount: amount,
  };

  const response = await fetchWithTimeout(
    `${API_BASE_URL}/api/v1/gift-vault/sticker/buy`,
    {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(requestBody),
    },
    TRADE_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Buy sticker failed (${response.status}): ${text}`);
  }

  const data = await response.json();
  log(`Sticker purchase successful (${latency}ms):`);
  log(`  Signature: ${data.signature}`);

  return {
    success: true,
    latencyMs: latency,
    signature: data.signature,
  };
}

async function burnSticker(amount) {
  log(`Burning ${amount} stickers...`);
  const startTime = Date.now();

  const requestBody = {
    gift_vault: giftVaultAddress,
    sticker_collection: stickerCollectionAddress,
    mint: stickerMint,
    amount: amount,
  };

  const response = await fetchWithTimeout(
    `${API_BASE_URL}/api/v1/gift-vault/sticker/burn`,
    {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${authToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(requestBody),
    },
    TRADE_TIMEOUT_MS
  );

  const latency = Date.now() - startTime;

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Burn sticker failed (${response.status}): ${text}`);
  }

  const data = await response.json();
  log(`Sticker burn successful (${latency}ms):`);
  log(`  Signature: ${data.signature}`);

  return {
    success: true,
    latencyMs: latency,
    signature: data.signature,
  };
}

// === User Profile ===
async function verifyUserProfile() {
  log("Verifying user profile...");
  const startTime = Date.now();

  const url = `${API_BASE_URL}/api/v1/users/${TEST_USER}/profile?include=header,token,activities,assets`;

  try {
    const response = await fetchWithTimeout(url);
    const latency = Date.now() - startTime;
    report.latency.userProfile = latency;

    if (!response.ok) {
      const text = await response.text();
      throw new Error(`Profile fetch failed (${response.status}): ${text}`);
    }

    const profileResponse = await response.json();
    // API wraps response in 'data' field
    const profile = profileResponse.data || profileResponse;

    report.userProfile = {
      success: true,
      latencyMs: latency,
      hasHeader: !!profile.header,
      username: profile.header?.username,
      walletAddress: profile.header?.wallet_address,
      serverWalletAddress: profile.header?.server_wallet_address,
      activitiesCount: profile.activities?.activities?.length || 0,
      assetsCount: profile.assets?.tokens?.length || 0,
    };

    log(`Profile fetched: ${latency}ms`);
    log(`  Username: ${profile.header?.username}`);
    log(`  Activities: ${report.userProfile.activitiesCount}`);
    log(`  Assets: ${report.userProfile.assetsCount}`);

    // Validations
    if (profile.header?.username !== TEST_USER) {
      logError(`Username mismatch: expected ${TEST_USER}, got ${profile.header?.username}`);
    } else {
      logSuccess(`Username matches: ${TEST_USER}`);
    }

    if (report.userProfile.activitiesCount > 0) {
      logSuccess(`User has ${report.userProfile.activitiesCount} activities`);
    } else {
      logWarning("No activities found in profile");
    }

    return profile;
  } catch (error) {
    report.userProfile = { success: false, error: error.message };
    logError(`Profile verification failed: ${error.message}`);
    throw error;
  }
}

// === Main Test Flow ===
async function runTest() {
  try {
    initDetailedLog();
    log("=== E2E TRADING TEST STARTED ===");
    log(`API Base URL: ${API_BASE_URL}`);
    log(`Test User: ${TEST_USER}`);

    // Phase 1: Setup
    log("\n=== PHASE 1: SETUP ===");
    const tunnelResult = await setupSshTunnel();
    report.setup.sshTunnel = tunnelResult;

    if (!tunnelResult.success) {
      throw new Error(`Failed to setup SSH tunnel: ${tunnelResult.message}`);
    }

    await connectToDatabase();
    report.setup.database = { connected: true };

    const userResult = await createDevUserIfNeeded();
    report.setup.user = userResult;

    // Phase 2: Authentication
    log("\n=== PHASE 2: AUTHENTICATION ===");
    const authResult = await devLogin();

    if (!serverWalletAddress) {
      log("\n*** SERVER WALLET NOT SET ***");
      log("The dev login endpoint should create a server wallet automatically.");
      log("If this failed, please check Privy configuration on staging.");
      log("You may need to manually airdrop SOL after the wallet is created.");
    } else {
      logSuccess(`Server wallet address: ${serverWalletAddress}`);
      log("\n*** ACTION REQUIRED ***");
      log(`Please airdrop devnet SOL to: ${serverWalletAddress}`);
      log("Waiting 5 seconds for you to see this...");
      await wait(5000);
    }

    // Phase 3: Token Creation
    log("\n=== PHASE 3: TOKEN CREATION ===");
    try {
      await createToken();
      logSuccess(`Token created: ${tokenMint}`);
    } catch (error) {
      logError(`Token creation failed: ${error.message}`);
      log("Continuing with test using placeholder or skipping token-dependent tests...");

      // If no token, we can't continue with trading tests
      if (!tokenMint) {
        throw new Error("Cannot continue without a token. Please provide EXISTING_TOKEN_MINT or fix token creation.");
      }
    }

    // Phase 4: Initialize User Token Account
    log("\n=== PHASE 4: INITIALIZE USER TOKEN ACCOUNT ===");

    try {
      const initResult = await initializeUserTokenAccount(tokenMint);
      report.userTokenAccountInit = initResult;

      if (initResult.success) {
        if (initResult.signature === "already_initialized") {
          logSuccess("User token account already exists");
        } else {
          logSuccess(`User token account initialized: ${initResult.userTokenAccount}`);
        }
      }
    } catch (error) {
      logError(`User token account initialization failed: ${error.message}`);
      report.userTokenAccountInit = {
        success: false,
        error: error.message,
      };
      // Continue anyway - the trading service will try to create it automatically
      logWarning("Continuing with buy orders - account may be created automatically during swap");
    }

    // Phase 5: Update Private Stream Token Amount
    log("\n=== PHASE 5: UPDATE PRIVATE STREAM TOKEN AMOUNT ===");
    try {
      const updatedAmountBigInt = BigInt(PS_BASE_TOKEN_AMOUNT) * 2n;
      if (updatedAmountBigInt > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new Error(
          `PS amount too large for JS number: ${updatedAmountBigInt.toString()} (max safe: ${Number.MAX_SAFE_INTEGER})`
        );
      }
      const updatePsResult = await updatePrivateStreamTokenAmount(Number(updatedAmountBigInt));
      report.privateStream = updatePsResult;
      if (updatePsResult.success) {
        logSuccess("Private stream base token amount updated via API");
      }
    } catch (error) {
      logError(`Update private stream token amount failed: ${error.message}`);
      report.privateStream = { success: false, error: error.message };
    }

    // Phase 5.5: WebSocket Setup (for user-perceived latency)
    log("\n=== PHASE 5.5: WEBSOCKET SETUP ===");
    try {
      await connectWebSocket();
      subscribeToChannels();
      logSuccess("WebSocket connected and subscribed");
    } catch (error) {
      logError(`WebSocket setup failed: ${error.message}`);
    }

    // Phase 6: Buy Orders
    log("\n=== PHASE 6: BUY ORDERS ===");

    // First get a quote
    try {
      const quote = await getQuote("buy", BUY_BASE_AMOUNT);
      log(`Quote received: ${quote.output_amount} tokens for ${quote.input_amount} lamports`);
      logDetailed("quote", "Buy quote", quote);
    } catch (error) {
      logWarning(`Quote failed: ${error.message}`);
    }

    // Execute buy orders
    const buyResults = [];
    const buyStartTime = Date.now();
    for (let i = 1; i <= BUY_ORDER_COUNT; i++) {
      try {
        const amount = BUY_BASE_AMOUNT * i;
        const result = await executeBuy(amount, i);
        buyResults.push(result);

        if (result.success) {
          logSuccess(`Buy order #${i} executed`);
        } else {
          logError(`Buy order #${i} failed: ${result.error}`);
        }

        // Small delay between orders
        if (i < BUY_ORDER_COUNT) {
          await wait(1000);
        }
      } catch (error) {
        logError(`Buy order #${i} exception: ${error.message}`);
        buyResults.push({ success: false, orderNum: i, error: error.message });
      }
    }
    const buyEndTime = Date.now();
    report.buyOrders = buyResults;

    // Calculate average buy latency
    const successfulBuys = buyResults.filter(r => r.success);
    if (successfulBuys.length > 0) {
      const avgLatency = successfulBuys.reduce((sum, r) => sum + (r.confirmationLatencyMs || r.latencyMs), 0) / successfulBuys.length;
      report.latency.avgBuyOrder = Math.round(avgLatency);
      log(`Average buy latency: ${report.latency.avgBuyOrder}ms`);
    }

    const wsConfirmedBuys = successfulBuys.filter(r => r.wsConfirmedLatencyMs !== null && r.wsConfirmedLatencyMs !== undefined);
    if (wsConfirmedBuys.length > 0) {
      const avgWsConfirmed = wsConfirmedBuys.reduce((sum, r) => sum + r.wsConfirmedLatencyMs, 0) / wsConfirmedBuys.length;
      report.latency.avgBuyWsConfirmed = Math.round(avgWsConfirmed);
      log(`Average WS-confirmed buy latency: ${report.latency.avgBuyWsConfirmed}ms`);
    }

    const wsPendingBuys = successfulBuys.filter(r => r.wsPendingLatencyMs !== null && r.wsPendingLatencyMs !== undefined);
    if (wsPendingBuys.length > 0) {
      const avgWsPending = wsPendingBuys.reduce((sum, r) => sum + r.wsPendingLatencyMs, 0) / wsPendingBuys.length;
      report.latency.avgBuyWsPending = Math.round(avgWsPending);
      log(`Average WS-pending buy latency: ${report.latency.avgBuyWsPending}ms`);
    }

    // Throughput estimate for buy orders
    const buyDurationSeconds = Math.max((buyEndTime - buyStartTime) / 1000, 0.001);
    report.throughput = report.throughput || {};
    report.throughput.buyOrdersPerSecond = Number((successfulBuys.length / buyDurationSeconds).toFixed(3));
    log(`Buy throughput: ${report.throughput.buyOrdersPerSecond} orders/sec`);

    // Phase 7: WebSocket & Chart
    log("\n=== PHASE 7: WEBSOCKET & CHART ===");

    try {
      if (!report.websocket.connected) {
        await connectWebSocket();
        subscribeToChannels();
        logSuccess("WebSocket connected and subscribed");
      }

      log(`Listening for WebSocket events for ${WS_LISTEN_DURATION_SECONDS}s...`);
      await wait(WS_LISTEN_DURATION_SECONDS * 1000);

      if (report.websocket.ohlcEvents.length > 0) {
        logSuccess(`Received ${report.websocket.ohlcEvents.length} OHLC events`);
      } else {
        logWarning("No OHLC events received");
      }

      if (report.websocket.tradeEvents.length > 0) {
        logSuccess(`Received ${report.websocket.tradeEvents.length} trade events`);
      } else {
        logWarning("No trade events received");
      }

      if (report.websocket.mcapEvents.length > 0) {
        logSuccess(`Received ${report.websocket.mcapEvents.length} market cap events`);
      } else {
        logWarning("No market cap events received");
      }
    } catch (error) {
      logError(`WebSocket failed: ${error.message}`);
    }

    // Test chart history API
    await testChartHistory();
    const successfulCharts = report.chartHistory.filter(c => c.success);
    if (successfulCharts.length === CHART_INTERVALS.length) {
      logSuccess(`All ${CHART_INTERVALS.length} chart intervals working`);
    } else {
      logWarning(`Only ${successfulCharts.length}/${CHART_INTERVALS.length} chart intervals working`);
    }

    // Phase 7: Sell Order
    log("\n=== PHASE 7: SELL ORDER ===");

    try {
      const sellResult = await executeSell(SELL_AMOUNT);
      if (sellResult.success) {
        logSuccess("Sell order executed");
        if (sellResult.wsConfirmedLatencyMs !== null && sellResult.wsConfirmedLatencyMs !== undefined) {
          log(`WS-confirmed sell latency: ${sellResult.wsConfirmedLatencyMs}ms`);
        }
        if (sellResult.wsPendingLatencyMs !== null && sellResult.wsPendingLatencyMs !== undefined) {
          log(`WS-pending sell latency: ${sellResult.wsPendingLatencyMs}ms`);
        }

        // Wait a bit for WebSocket events
        log("Waiting for WebSocket events after sell...");
        await wait(5000);

        const tradeEventsAfterSell = report.websocket.tradeEvents.filter(
          e => new Date(e.timestamp) > new Date(Date.now() - 10000)
        );
        if (tradeEventsAfterSell.length > 0) {
          logSuccess("Received trade event after sell");
        } else {
          logWarning("No trade event received after sell");
        }
      } else {
        logError(`Sell order failed: ${sellResult.error}`);
      }
    } catch (error) {
      logError(`Sell order exception: ${error.message}`);
      report.sellOrder = { success: false, error: error.message };
    }

    // Phase 8: Gift Vault Operations
    log("\n=== PHASE 8: GIFT VAULT OPERATIONS ===");

    try {
      // 8.1: Check gift vault status
      log("\n--- 8.1: Check Gift Vault Status ---");
      const statusResult = await getGiftVaultStatus();
      report.giftVault.status = statusResult;

      if (statusResult.data.exists) {
        logSuccess("Gift vault already exists");
        giftVaultAddress = statusResult.data.gift_vault_address;
      } else {
        log("Gift vault does not exist, creating...");
        // 8.2: Create gift vault
        log("\n--- 8.2: Create Gift Vault ---");
        const createResult = await createGiftVault();
        report.giftVault.creation = createResult;

        if (createResult.success) {
          logSuccess(`Gift vault created: ${giftVaultAddress}`);
        } else {
          logError("Gift vault creation failed");
        }
      }

      // 8.3: Get existing collections and create new one
      log("\n--- 8.3: Get Sticker Collections & Create New One ---");
      try {
        // First, get existing collections
        const collectionsResult = await getStickerCollections();
        report.giftVault.stickerCollection.existingCollections = collectionsResult;

        let nextCollectionCount = 0;
        if (collectionsResult.success && collectionsResult.collections.length > 0) {
          log(`Found ${collectionsResult.collections.length} existing collection(s)`);
          // Find the highest collection_count and increment
          const maxCount = Math.max(
            ...collectionsResult.collections.map((c) => c.collection_count)
          );
          nextCollectionCount = maxCount + 1;
          log(`Next collection count will be: ${nextCollectionCount}`);
        } else {
          log("No existing collections found, starting with collection count 0");
        }

        // Create new sticker collection with the next collection_count
        const collectionResult = await createStickerCollection(nextCollectionCount);
        report.giftVault.stickerCollection.creation = collectionResult;

        if (collectionResult.success) {
          logSuccess(`Sticker collection created: ${stickerCollectionAddress}`);
          logSuccess(`Mint address: ${stickerMint}`);
          logSuccess(`Collection count: ${nextCollectionCount}`);
          // Wait a bit for transaction to confirm
          await wait(2000);
        } else {
          logError("Sticker collection creation failed");
        }
      } catch (error) {
        logError(`Sticker collection creation failed: ${error.message}`);
        report.giftVault.stickerCollection.creation = {
          success: false,
          error: error.message,
        };
      }

      // 8.4: Update sticker collection price
      log("\n--- 8.4: Update Sticker Collection Price ---");
      if (stickerCollectionAddress) {
        try {
          const newPrice = 2000000; // 0.002 SOL
          const priceUpdateResult = await updateStickerCollectionPrice(newPrice);
          report.giftVault.stickerCollection.priceUpdate = priceUpdateResult;

          if (priceUpdateResult.success) {
            logSuccess(`Price updated to ${newPrice} lamports`);
            await wait(2000);
          }
        } catch (error) {
          logError(`Price update failed: ${error.message}`);
          report.giftVault.stickerCollection.priceUpdate = {
            success: false,
            error: error.message,
          };
        }
      } else {
        logWarning("Skipping price update - no sticker collection created");
      }

      // 8.5: Buy sticker
      log("\n--- 8.5: Buy Sticker ---");
      if (stickerCollectionAddress && stickerMint && serverWalletAddress) {
        try {
          // For testing, we'll use the server wallet as the creator token account
          // In a real scenario, this would be a different account
          // Note: The buy_sticker API expects a creator_token_account which receives payment
          // We'll need to derive or use an ATA for the creator
          // For now, using serverWalletAddress as placeholder - this may need adjustment
          const buyResult = await buySticker(1, serverWalletAddress);
          report.giftVault.stickerCollection.purchase = buyResult;

          if (buyResult.success) {
            logSuccess("Sticker purchased successfully");
            await wait(2000);
          }
        } catch (error) {
          logError(`Sticker purchase failed: ${error.message}`);
          report.giftVault.stickerCollection.purchase = {
            success: false,
            error: error.message,
          };
        }
      } else {
        logWarning(
          `Skipping sticker purchase - missing required data: ` +
          `stickerCollection=${!!stickerCollectionAddress}, ` +
          `stickerMint=${!!stickerMint}, ` +
          `serverWallet=${!!serverWalletAddress}`
        );
      }

      // 8.6: Burn sticker (if one-time use)
      log("\n--- 8.6: Burn Sticker ---");
      if (stickerCollectionAddress && stickerMint) {
        try {
          const burnResult = await burnSticker(1);
          report.giftVault.stickerCollection.burn = burnResult;

          if (burnResult.success) {
            logSuccess("Sticker burned successfully");
          }
        } catch (error) {
          logError(`Sticker burn failed: ${error.message}`);
          report.giftVault.stickerCollection.burn = {
            success: false,
            error: error.message,
          };
        }
      } else {
        logWarning(
          `Skipping sticker burn - missing required data: ` +
          `stickerCollection=${!!stickerCollectionAddress}, ` +
          `stickerMint=${!!stickerMint}`
        );
      }
    } catch (error) {
      logError(`Gift vault operations failed: ${error.message}`);
      report.giftVault.error = error.message;
    }

    // Phase 9: Vesting Claim
    log("\n=== PHASE 9: VESTING CLAIM ===");

    try {
      // First, get vesting info
      const vestingInfo = await getVestingInfo("HcPHsSAmy5kwprpRPakeiDVFENQ77Y9vdJMki41reSTM"); // replace with the token mint to claim vesting amount from
      report.vestingInfo = vestingInfo;

      if (vestingInfo.data.claimable_amount > 0) {
        log(`Claimable amount: ${vestingInfo.data.claimable_amount}`);
        log("Attempting to claim vested tokens...");

        const claimResult = await claimVesting("HcPHsSAmy5kwprpRPakeiDVFENQ77Y9vdJMki41reSTM"); // replace with the token mint to claim vesting amount from
        report.vestingClaim = claimResult;

        if (claimResult.success) {
          logSuccess(`Vesting claim successful: ${claimResult.amountClaimed} tokens`);
          logSuccess(`Transaction signature: ${claimResult.signature}`);

          // Wait a bit and check vesting info again to verify claim
          log("Waiting 3 seconds before verifying claim...");
          await wait(3000);

          const vestingInfoAfter = await getVestingInfo("HcPHsSAmy5kwprpRPakeiDVFENQ77Y9vdJMki41reSTM"); // replace with the token mint to claim vesting amount from
          const newClaimable = vestingInfoAfter.data.claimable_amount;
          const claimedAmount = BigInt(vestingInfo.data.claimable_amount) - BigInt(newClaimable);

          if (claimedAmount > 0n) {
            logSuccess(`Verified: ${claimedAmount} tokens were claimed`);
          } else {
            logWarning("Claim may not have updated yet, or no tokens were actually claimable");
          }
        } else {
          logError("Vesting claim failed");
        }
      } else {
        logWarning(`No tokens available to claim (claimable: ${vestingInfo.data.claimable_amount})`);
        log("This is expected if the cliff period hasn't passed or all tokens have been claimed");
        report.vestingClaim = {
          success: false,
          skipped: true,
          reason: "No claimable tokens available",
        };
      }
    } catch (error) {
      logError(`Vesting claim test failed: ${error.message}`);
      report.vestingClaim = {
        success: false,
        error: error.message,
      };
    }

    // Phase 10: User Profile
    log("\n=== PHASE 10: USER PROFILE ===");

    try {
      await verifyUserProfile();
    } catch (error) {
      logError(`Profile verification failed: ${error.message}`);
    }

    // Close WebSocket
    closeWebSocket();

  } catch (error) {
    log(`ERROR: Test failed: ${error.message}`);
    report.error = error.message;
    report.stack = error.stack;
  } finally {
    await cleanup();
  }
}

async function cleanup() {
  if (shuttingDown) {
    return;
  }
  shuttingDown = true;

  log("\n=== CLEANUP ===");

  closeWebSocket();
  await disconnectFromDatabase();

  // Generate summary
  report.endTime = new Date().toISOString();
  report.summary = {
    allPassed: report.validation.failed === 0 && report.validation.passed > 0,
    totalChecks: report.validation.passed + report.validation.failed,
    passed: report.validation.passed,
    failed: report.validation.failed,
    latencySummary: report.latency,
    throughputSummary: report.throughput,
  };

  // Write report
  ensureDirForFile(REPORT_PATH);
  fs.writeFileSync(REPORT_PATH, JSON.stringify(report, null, 2));

  // Close log stream
  if (detailedLogStream) {
    detailedLogStream.write(`\n=== Test Complete ===\n`);
    detailedLogStream.write(`End Time: ${report.endTime}\n`);
    detailedLogStream.write(`Result: ${report.summary.allPassed ? "ALL PASSED" : "SOME FAILURES"}\n`);
    detailedLogStream.end();
  }

  log("\n=== TEST SUMMARY ===");
  log(`Total checks: ${report.summary.totalChecks}`);
  log(`Passed: ${report.summary.passed}`);
  log(`Failed: ${report.summary.failed}`);
  log(`Result: ${report.summary.allPassed ? "ALL PASSED" : "SOME FAILURES"}`);
  log(`\nLatency Summary:`);
  Object.entries(report.latency).forEach(([key, value]) => {
    log(`  ${key}: ${value}ms`);
  });
  if (report.throughput) {
    log(`\nThroughput Summary:`);
    Object.entries(report.throughput).forEach(([key, value]) => {
      log(`  ${key}: ${value}`);
    });
  }
  log(`\nDetailed report: ${REPORT_PATH}`);
  log(`Detailed logs: ${DETAILED_LOG_PATH}`);

  if (serverWalletAddress) {
    log(`\nServer wallet for future tests: ${serverWalletAddress}`);
  }
  if (tokenMint) {
    log(`Token mint for future tests: ${tokenMint}`);
  }
  if (giftVaultAddress) {
    log(`Gift vault for future tests: ${giftVaultAddress}`);
  }
  if (stickerCollectionAddress) {
    log(`Sticker collection for future tests: ${stickerCollectionAddress}`);
  }

  process.exit(report.summary.allPassed ? 0 : 1);
}

// === Signal Handlers ===
process.on("SIGINT", async () => {
  log("\nReceived SIGINT, cleaning up...");
  await cleanup();
});

process.on("uncaughtException", async (error) => {
  log(`Uncaught exception: ${error.message}`);
  report.error = error.message;
  report.stack = error.stack;
  await cleanup();
});

// === Entry Point ===
runTest().catch(async (error) => {
  log(`Test runner failed: ${error.message}`);
  report.error = error.message;
  report.stack = error.stack;
  await cleanup();
});
