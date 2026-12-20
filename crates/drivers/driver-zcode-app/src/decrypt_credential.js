// Runs inside the signed ZCode executable (ELECTRON_RUN_AS_NODE=1 ZCode -e <this file>), because
// the Keychain item that holds the encryption key trusts that application.
// stdin: {"keyring", "credentialsPath", "value"}. stdout: the decrypted key, and nothing else.
// Failures only set an exit code; src/decrypt.rs maps each code to one fixed error text.
"use strict";
const { createDecipheriv, createHash } = require("node:crypto");
const FAILED = { request: 10, keyring: 11, keychain: 12, fingerprint: 13, decrypt: 14 };
const sha256hex = (data) => createHash("sha256").update(data).digest("hex");

async function main(input) {
  let request;
  let parts;
  try {
    request = JSON.parse(input);
    parts = /^enc:v2:os:([a-f0-9]{24}):([\w-]+)\.([\w-]+)\.([\w-]+)$/.exec(request.value);
  } catch {}
  if (!parts) return FAILED.request;

  let entry;
  try {
    const { AsyncEntry } = require(request.keyring);
    entry = new AsyncEntry("ZCode Credential Encryption", sha256hex(request.credentialsPath));
  } catch {
    return FAILED.keyring;
  }

  let encodedKey;
  try {
    encodedKey = await entry.getPassword();
  } catch {}
  if (typeof encodedKey !== "string" || !/^[\w-]{43}$/.test(encodedKey)) return FAILED.keychain;
  const key = Buffer.from(encodedKey, "base64url");
  if (sha256hex(key).slice(0, 24) !== parts[1]) return FAILED.fingerprint;

  let plaintext;
  try {
    const [iv, tag, data] = parts.slice(2).map((part) => Buffer.from(part, "base64url"));
    if (iv.length !== 12 || tag.length !== 16) return FAILED.decrypt;
    const decipher = createDecipheriv("aes-256-gcm", key, iv);
    decipher.setAuthTag(tag);
    plaintext = Buffer.concat([decipher.update(data), decipher.final()]);
  } catch {
    return FAILED.decrypt;
  }
  await new Promise((resolve) => process.stdout.write(plaintext, resolve));
  return 0;
}

const chunks = [];
process.stdin.on("data", (chunk) => chunks.push(chunk));
process.stdin.on("end", () => {
  main(Buffer.concat(chunks).toString("utf8")).then(
    (code) => process.exit(code),
    () => process.exit(FAILED.request),
  );
});
