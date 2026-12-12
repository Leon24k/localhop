#!/usr/bin/env node
"use strict";

const crypto = require("node:crypto");
const fs = require("node:fs");
const path = require("node:path");
const os = require("node:os");
const { execFileSync } = require("node:child_process");
const pkg = require("./package.json");

const REPO = "Leon24k/localhop";

function parseExpectedSha256(sumsText, filename) {
  for (const rawLine of sumsText.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line) continue;
    const match = /^([0-9a-fA-F]{64})\s+\*?(.+)$/.exec(line);
    if (match && match[2].trim() === filename) {
      return match[1].toLowerCase();
    }
  }
  return null;
}

function resolveTarget() {
  const { platform, arch } = process;
  if (platform === "darwin" && arch === "arm64") return { target: "aarch64-apple-darwin", ext: "tar.gz", bin: "localhop" };
  if (platform === "darwin" && arch === "x64") return { target: "x86_64-apple-darwin", ext: "tar.gz", bin: "localhop" };
  if (platform === "linux" && arch === "x64") return { target: "x86_64-unknown-linux-gnu", ext: "tar.gz", bin: "localhop" };
  if (platform === "linux" && arch === "arm64") return { target: "aarch64-unknown-linux-gnu", ext: "tar.gz", bin: "localhop" };
  if (platform === "win32" && arch === "x64") return { target: "x86_64-pc-windows-msvc", ext: "zip", bin: "localhop.exe" };
  throw new Error(`Unsupported platform: ${platform}-${arch}. Install via 'cargo install localhop' instead.`);
}

async function main() {
  if (process.env.LOCALHOP_SKIP_DOWNLOAD === "1") {
    return;
  }

  const { target, ext, bin } = resolveTarget();
  const vendorDir = path.join(__dirname, "vendor");
  const binPath = path.join(vendorDir, bin);

  if (fs.existsSync(binPath)) {
    return;
  }

  const tag = `v${pkg.version}`;
  const asset = `localhop-${tag}-${target}.${ext}`;
  const baseUrl = `https://github.com/${REPO}/releases/download/${tag}`;
  const url = `${baseUrl}/${asset}`;
  const sumsUrl = `${baseUrl}/SHA256SUMS.txt`;

  const [res, sumsRes] = await Promise.all([
    fetch(url, { redirect: "follow" }),
    fetch(sumsUrl, { redirect: "follow" }),
  ]);

  if (!res.ok) {
    throw new Error(
      `Failed to download ${url} (HTTP ${res.status}). ` +
        `Make sure GitHub Release ${tag} exists, or install via 'cargo install localhop'.`
    );
  }
  if (!sumsRes.ok) {
    throw new Error(
      `Failed to download ${sumsUrl} (HTTP ${sumsRes.status}). ` +
        `Cannot verify checksum for ${asset}.`
    );
  }

  const sumsText = await sumsRes.text();
  const expectedHash = parseExpectedSha256(sumsText, asset);
  if (!expectedHash) {
    throw new Error(`Checksum for ${asset} not found in SHA256SUMS.txt for release ${tag}.`);
  }

  const buf = Buffer.from(await res.arrayBuffer());
  const actualHash = crypto.createHash("sha256").update(buf).digest("hex");
  if (actualHash !== expectedHash) {
    throw new Error(
      `SHA-256 checksum mismatch for ${asset}: expected ${expectedHash}, got ${actualHash}.`
    );
  }

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "localhop-"));
  const archivePath = path.join(tmpDir, asset);

  try {
    fs.writeFileSync(archivePath, buf);
    fs.mkdirSync(vendorDir, { recursive: true });

    if (ext === "tar.gz") {
      execFileSync("tar", ["-xzf", archivePath, "-C", vendorDir], { stdio: "inherit" });
    } else {
      execFileSync(
        "powershell",
        ["-NoProfile", "-Command", `Expand-Archive -Path '${archivePath}' -DestinationPath '${vendorDir}' -Force`],
        { stdio: "inherit" }
      );
    }

    if (process.platform !== "win32") {
      fs.chmodSync(binPath, 0o755);
    }
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error(`[localhop] ${err.message}`);
  process.exit(1);
});
