const fs = require("fs");
const path = require("path");

/**
 * Ensures the directory for a file path exists
 */
function ensureDirForFile(filePath) {
  const dir = path.dirname(filePath);
  if (!fs.existsSync(dir)) {
    fs.mkdirSync(dir, { recursive: true });
  }
}

/**
 * Load environment variables from a file
 */
function loadEnvFile(envPath) {
  if (!fs.existsSync(envPath)) {
    console.warn(`Warning: Environment file not found: ${envPath}`);
    return;
  }

  const content = fs.readFileSync(envPath, "utf-8");
  const lines = content.split("\n");

  for (const line of lines) {
    const trimmed = line.trim();
    // Skip empty lines and comments
    if (!trimmed || trimmed.startsWith("#")) {
      continue;
    }

    // Parse KEY=VALUE format
    const equalIndex = trimmed.indexOf("=");
    if (equalIndex === -1) {
      continue;
    }

    const key = trimmed.substring(0, equalIndex).trim();
    const value = trimmed.substring(equalIndex + 1).trim();

    // Remove quotes if present
    const unquotedValue = value.replace(/^["']|["']$/g, "");

    // Only set if not already in environment
    if (!process.env[key]) {
      process.env[key] = unquotedValue;
    }
  }
}

/**
 * Parse command line arguments
 */
function parseArgs(argv) {
  const args = {};

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg.startsWith("--")) {
      const key = arg.substring(2).replace(/-/g, "_");
      const nextArg = argv[i + 1];
      // Check if next arg exists and doesn't start with --
      if (nextArg && !nextArg.startsWith("--")) {
        args[key] = nextArg;
        i++; // Skip next arg
      } else {
        args[key] = true; // Flag without value
      }
    }
  }

  return args;
}

/**
 * Parse a CSV string into an array
 */
function parseCsv(csvString) {
  if (!csvString) {
    return [];
  }
  return csvString.split(",").map((item) => item.trim()).filter((item) => item.length > 0);
}

module.exports = {
  ensureDirForFile,
  loadEnvFile,
  parseArgs,
  parseCsv,
};
