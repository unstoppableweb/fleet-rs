/**
 * SYNTHETIC KEYS ONLY: the fixed Ed25519/X25519 private keys, nonces and
 * session IDs below are public test vectors, never real device credentials.
 *
 * Generate from a Canopy checkout at commit 9e15457fd7a43a940d6bac36fc0eece476ef9604
 * (with its dependencies installed, see README.md here):
 *   cd <canopy checkout>
 *   node --import tsx <fleet-rs>/crates/fleet-relay/interop/gen-handshake-vectors.mts
 *
 * The script imports Canopy's desktop handshake, device-key, secure-channel
 * and envelope implementations from the current Canopy checkout. It writes
 * only the four JSON fixtures next to this script's fleet-relay checkout.
 */

import assert from "node:assert/strict";
import {
  createCipheriv,
  createHash,
  createHmac,
  createPrivateKey,
  createPublicKey,
  createDecipheriv,
  diffieHellman,
  hkdfSync,
  sign,
  verify,
} from "node:crypto";
import { createRequire, syncBuiltinESMExports } from "node:module";
import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const CANOPY_COMMIT = "9e15457fd7a43a940d6bac36fc0eece476ef9604";
const GENERATOR = "crates/fleet-relay/interop/gen-handshake-vectors.mts";
const scriptDirectory = dirname(fileURLToPath(import.meta.url));
const fixtureDirectory = resolve(scriptDirectory, "../tests/fixtures/canopy");
const canopyRoot = process.cwd();

const canopyPaths = {
  handshake: "apps/desktop-app/src/main/remote-control/crypto/handshake.ts",
  deviceKey: "apps/desktop-app/src/main/remote-control/crypto/device-key.ts",
  secureChannel:
    "apps/desktop-app/src/main/remote-control/crypto/secure-channel.ts",
  envelope: "apps/desktop-app/src/main/remote-control/transport/envelope.ts",
  security: "packages/protocol/src/remote-control/security.ts",
  pairingLink: "packages/protocol/src/remote-control/pairing-link.ts",
  remoteSessionBytes: "packages/remote-session/src/bytes.ts",
  interopTest:
    "apps/desktop-app/src/main/remote-control/__tests__/remote-session-handshake-interop.test.ts",
  contractTest:
    "packages/protocol/src/remote-control/__tests__/remote-control-contract.test.ts",
};

for (const path of Object.values(canopyPaths)) {
  assert.ok(
    existsSync(resolve(canopyRoot, path)),
    `Run this generator from the Canopy checkout root; missing ${path}`,
  );
}

const source = (
  path: string,
  lines: string,
  note?: string,
): { path: string; lines: string; note?: string } => ({
  path,
  lines,
  ...(note === undefined ? {} : { note }),
});

const fixtureSources = (
  canopy: Array<{ path: string; lines: string; note?: string }>,
) => ({
  generator: GENERATOR,
  canopyRepository: {
    name: "Canopy",
    url: "Canopy (not public)",
  },
  canopyCommit: CANOPY_COMMIT,
  canopy,
});

function bytes(start: number, length: number): Buffer {
  return Buffer.from(Array.from({ length }, (_, index) => start + index));
}

function hex(value: Uint8Array): string {
  return Buffer.from(value).toString("hex");
}

function base64url(value: Uint8Array): string {
  return Buffer.from(value).toString("base64url");
}

function lengthPrefixed(value: Uint8Array): Buffer {
  const length = Buffer.alloc(4);
  length.writeUInt32BE(value.byteLength, 0);
  return Buffer.concat([length, Buffer.from(value)]);
}

/** Independent transcript oracle copied from the interop test's protocol oracle. */
function oracleTranscript(fields: {
  purpose: string;
  sessionId: Uint8Array;
  initiatorKey: string;
  responderKey: string;
  commitment: string;
  initiatorEphemeral: string;
  initiatorNonce: string;
  responderEphemeral: string;
  responderNonce: string;
}): Buffer {
  const hash = createHash("sha256");
  for (const part of [
    Buffer.from("canopy-remote-control/1"),
    Buffer.from(fields.purpose),
    Buffer.from(fields.sessionId),
    Buffer.from(fields.initiatorKey, "base64url"),
    Buffer.from(fields.responderKey, "base64url"),
    Buffer.from(fields.commitment, "base64url"),
    Buffer.from(fields.initiatorEphemeral, "base64url"),
    Buffer.from(fields.initiatorNonce, "base64url"),
    Buffer.from(fields.responderEphemeral, "base64url"),
    Buffer.from(fields.responderNonce, "base64url"),
  ]) {
    hash.update(lengthPrefixed(part));
  }
  return hash.digest();
}

/** Independent commitment oracle copied from the interop test. */
function oracleCommitment(ephemeral: string, nonce: string): string {
  return createHash("sha256")
    .update("commit")
    .update(Buffer.from(ephemeral, "base64url"))
    .update(Buffer.from(nonce, "base64url"))
    .digest("base64url");
}

const ed25519Pkcs8Prefix = Buffer.from(
  "302e020100300506032b657004220420",
  "hex",
);
const x25519Pkcs8Prefix = Buffer.from(
  "302e020100300506032b656e04220420",
  "hex",
);

function fixedX25519KeyPair(privateBytes: Buffer) {
  assert.equal(privateBytes.byteLength, 32);
  const privateKey = createPrivateKey({
    key: Buffer.concat([x25519Pkcs8Prefix, privateBytes]),
    format: "der",
    type: "pkcs8",
  });
  return { privateKey, publicKey: createPublicKey(privateKey) };
}

const initiatorSeed = bytes(0x01, 32);
const responderSeed = bytes(0x21, 32);
const initiatorPkcs8 = Buffer.concat([ed25519Pkcs8Prefix, initiatorSeed]);
const responderPkcs8 = Buffer.concat([ed25519Pkcs8Prefix, responderSeed]);
const fixedIdentityPkcs8 =
  "302e020100300506032b6570042204200102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20";
assert.equal(initiatorPkcs8.toString("hex"), fixedIdentityPkcs8);

const initiatorX25519 = fixedX25519KeyPair(bytes(0x41, 32));
const responderX25519 = fixedX25519KeyPair(bytes(0x61, 32));
const initiatorNonce = bytes(0x81, 32);
const responderNonce = bytes(0xa1, 32);
const sessionId = bytes(0x70, 16);

const nodeCrypto = createRequire(import.meta.url)("node:crypto") as {
  generateKeyPairSync: (...args: unknown[]) => unknown;
  randomBytes: (...args: unknown[]) => unknown;
};
const originalGenerateKeyPairSync = nodeCrypto.generateKeyPairSync;
let ephemeralQueue: Array<ReturnType<typeof fixedX25519KeyPair>> = [];
let nonceQueue: Buffer[] = [];

Reflect.set(
  nodeCrypto,
  "generateKeyPairSync",
  (type: string, ...args: unknown[]) => {
    if (type !== "x25519") {
      return originalGenerateKeyPairSync(type, ...args);
    }
    const pair = ephemeralQueue.shift();
    assert.ok(pair, "unexpected X25519 key generation");
    return pair;
  },
);
Reflect.set(nodeCrypto, "randomBytes", (size: number, ...args: unknown[]) => {
  const nonce = nonceQueue.shift();
  assert.ok(nonce, "unexpected random byte request");
  assert.equal(nonce.byteLength, size, "unexpected random byte length");
  if (args.length > 0) {
    throw new Error("The handshake vector must use synchronous randomBytes.");
  }
  return Buffer.from(nonce);
});
syncBuiltinESMExports();

const importCanopy = async <T,>(path: string): Promise<T> =>
  (await import(pathToFileURL(resolve(canopyRoot, path)).href)) as T;

const deviceKey = await importCanopy<{
  importDeviceKeyPair(pkcs8: Buffer): {
    deviceId: string;
    publicKey: string;
    privateKey: ReturnType<typeof createPrivateKey>;
  };
  exportDeviceKeyPair(keyPair: {
    privateKey: ReturnType<typeof createPrivateKey>;
  }): Buffer;
  importEd25519PublicKey(publicKey: string): ReturnType<typeof createPublicKey>;
}>(canopyPaths.deviceKey);

const protocolSecurity = await importCanopy<{
  PAIR_PROOF_LABEL: string;
  decodeCanonicalBase64url(
    value: string,
    byteLength: number,
  ): Uint8Array | null;
}>(canopyPaths.security);

const remoteSessionBytes = await importCanopy<{
  decodeBase64Url(value: string): Uint8Array;
}>(canopyPaths.remoteSessionBytes);

const pairingLink = await importCanopy<{
  buildPairingLink(origin: string, deviceId: string, secret: string): string;
  parsePairingFragment(
    hash: string,
  ): { deviceId: string; secret: string } | null;
}>(canopyPaths.pairingLink);

const handshake = await importCanopy<{
  HANDSHAKE_PROTOCOL: string;
  HandshakeInitiator: new (options: {
    sessionId: Uint8Array;
    purpose: "control" | "pair";
    identity: {
      deviceId: string;
      publicKey: string;
      privateKey: ReturnType<typeof createPrivateKey>;
    };
    peerDeviceId: string;
    pinnedPeerPublicKey: string | null;
  }) => {
    start(): Record<string, unknown>;
    receiveHello2(hello: Record<string, unknown>): Record<string, unknown>;
    receiveHello4(hello: Record<string, unknown>): HandshakeResult;
  };
  HandshakeResponder: new (options: {
    sessionId: Uint8Array;
    identity: {
      deviceId: string;
      publicKey: string;
      privateKey: ReturnType<typeof createPrivateKey>;
    };
    peerDeviceId: string;
    authorize(purpose: "control" | "pair", initiatorKey: string): boolean;
  }) => {
    receiveHello1(hello: Record<string, unknown>): Record<string, unknown>;
    receiveHello3(hello: Record<string, unknown>): {
      hello4: Record<string, unknown>;
      result: HandshakeResult;
    };
  };
}>(canopyPaths.handshake);

type HandshakeResult = {
  purpose: string;
  peerDeviceId: string;
  peerPublicKey: string;
  sendKey: Buffer;
  receiveKey: Buffer;
  transcriptHash: Buffer;
  shortAuthenticationString: string;
  delegation: unknown | null;
};

const secureChannel = await importCanopy<{
  SecureChannel: new (
    sendKey: Buffer,
    receiveKey: Buffer,
  ) => {
    seal(plaintext: Uint8Array, associatedData: Uint8Array): Buffer;
    open(frame: Uint8Array, associatedData: Uint8Array): Buffer;
  };
}>(canopyPaths.secureChannel);

const envelope = await importCanopy<{
  encodeEnvelope(
    type: "data" | "abort",
    sessionId: Buffer,
    body: Uint8Array,
  ): Buffer;
  envelopeHeader(type: "data", sessionId: Buffer): Buffer;
}>(canopyPaths.envelope);

const initiatorIdentity = deviceKey.importDeviceKeyPair(initiatorPkcs8);
const responderIdentity = deviceKey.importDeviceKeyPair(responderPkcs8);
assert.equal(
  initiatorIdentity.publicKey,
  "ebVWLo_mVPlAeLES6KmLp5AfhTrmlb7X4OORC60ElmQ",
);
assert.equal(initiatorIdentity.deviceId, "ZbYGc9btiEvwHCwiLYKtoA");
assert.deepEqual(
  deviceKey.exportDeviceKeyPair(initiatorIdentity),
  initiatorPkcs8,
);

function oracleSeal(
  key: Buffer,
  counter: number,
  plaintext: Buffer,
  associatedData: Buffer,
  id: Buffer,
): Buffer {
  const nonce = Buffer.alloc(12);
  nonce.writeBigUInt64BE(BigInt(counter), 4);
  const cipher = createCipheriv("aes-256-gcm", key, nonce, {
    authTagLength: 16,
  });
  cipher.setAAD(associatedData);
  const counterBytes = Buffer.alloc(8);
  counterBytes.writeBigUInt64BE(BigInt(counter), 0);
  const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()]);
  const frameBody = Buffer.concat([
    counterBytes,
    ciphertext,
    cipher.getAuthTag(),
  ]);
  return Buffer.concat([Buffer.from([0x20]), id, frameBody]);
}

function oracleOpen(
  key: Buffer,
  frame: Buffer,
  associatedData: Buffer,
): Buffer {
  const counter = frame.readBigUInt64BE(17);
  const nonce = Buffer.alloc(12);
  nonce.writeBigUInt64BE(counter, 4);
  const instance = createDecipheriv("aes-256-gcm", key, nonce, {
    authTagLength: 16,
  });
  instance.setAAD(associatedData);
  instance.setAuthTag(frame.subarray(frame.length - 16));
  return Buffer.concat([
    instance.update(frame.subarray(25, frame.length - 16)),
    instance.final(),
  ]);
}

const fixedPlaintexts = (purpose: "control" | "pair") => [
  Buffer.alloc(0),
  Buffer.from(`Canopy ${purpose} frame counter one`, "utf8"),
  Buffer.from(Array.from({ length: 1537 }, (_, index) => index & 0xff)),
];

function runHandshake(purpose: "control" | "pair") {
  ephemeralQueue = [initiatorX25519, responderX25519];
  nonceQueue = [Buffer.from(initiatorNonce), Buffer.from(responderNonce)];

  const initiator = new handshake.HandshakeInitiator({
    sessionId,
    purpose,
    identity: initiatorIdentity,
    peerDeviceId: responderIdentity.deviceId,
    pinnedPeerPublicKey:
      purpose === "control" ? responderIdentity.publicKey : null,
  });
  const responder = new handshake.HandshakeResponder({
    sessionId,
    identity: responderIdentity,
    peerDeviceId: initiatorIdentity.deviceId,
    authorize: () => true,
  });
  const hello1 = initiator.start();
  const hello2 = responder.receiveHello1(hello1);
  const hello3 = initiator.receiveHello2(hello2);
  const { hello4, result: responderResult } = responder.receiveHello3(hello3);
  const initiatorResult = initiator.receiveHello4(hello4);
  assert.equal(
    ephemeralQueue.length,
    0,
    "Canopy did not consume both fixed X25519 keys",
  );
  assert.equal(
    nonceQueue.length,
    0,
    "Canopy did not consume both fixed nonces",
  );
  assert.equal(hello1.protocol, handshake.HANDSHAKE_PROTOCOL);
  assert.equal(hello1.purpose, purpose);
  assert.equal(hello1.initiatorKey, initiatorIdentity.publicKey);
  assert.equal(hello2.responderKey, responderIdentity.publicKey);
  assert.equal(hello2.nonce, base64url(responderNonce));
  assert.equal(hello3.nonce, base64url(initiatorNonce));

  const initiatorEphemeralPublic = initiatorX25519.publicKey.export({
    format: "jwk",
  }).x;
  const responderEphemeralPublic = responderX25519.publicKey.export({
    format: "jwk",
  }).x;
  assert.equal(typeof initiatorEphemeralPublic, "string");
  assert.equal(typeof responderEphemeralPublic, "string");
  const initiatorEphemeral = initiatorEphemeralPublic as string;
  const responderEphemeral = responderEphemeralPublic as string;
  assert.equal(hello2.ephemeral, responderEphemeral);
  assert.equal(hello3.ephemeral, initiatorEphemeral);
  const commitment = oracleCommitment(
    initiatorEphemeral,
    base64url(initiatorNonce),
  );
  assert.equal(hello1.commitment, commitment);

  const transcript = oracleTranscript({
    purpose,
    sessionId,
    initiatorKey: initiatorIdentity.publicKey,
    responderKey: responderIdentity.publicKey,
    commitment,
    initiatorEphemeral,
    initiatorNonce: base64url(initiatorNonce),
    responderEphemeral,
    responderNonce: base64url(responderNonce),
  });
  assert.equal(initiatorResult.purpose, purpose);
  assert.equal(initiatorResult.peerDeviceId, responderIdentity.deviceId);
  assert.equal(initiatorResult.peerPublicKey, responderIdentity.publicKey);
  assert.equal(responderResult.purpose, purpose);
  assert.equal(responderResult.peerDeviceId, initiatorIdentity.deviceId);
  assert.equal(responderResult.peerPublicKey, initiatorIdentity.publicKey);
  assert.equal(initiatorResult.delegation, null);
  assert.equal(responderResult.delegation, null);
  assert.deepEqual(initiatorResult.transcriptHash, transcript);
  assert.deepEqual(responderResult.transcriptHash, transcript);

  const shared = diffieHellman({
    privateKey: initiatorX25519.privateKey,
    publicKey: responderX25519.publicKey,
  });
  assert.deepEqual(
    diffieHellman({
      privateKey: responderX25519.privateKey,
      publicKey: initiatorX25519.publicKey,
    }),
    shared,
  );
  const traffic = Buffer.from(
    hkdfSync(
      "sha256",
      shared,
      transcript,
      `${handshake.HANDSHAKE_PROTOCOL} traffic`,
      64,
    ),
  );
  const initiatorToResponder = traffic.subarray(0, 32);
  const responderToInitiator = traffic.subarray(32, 64);
  const sasBytes = Buffer.from(
    hkdfSync(
      "sha256",
      shared,
      transcript,
      `${handshake.HANDSHAKE_PROTOCOL} sas`,
      4,
    ),
  );
  const sas = String(sasBytes.readUInt32BE(0) % 1_000_000).padStart(6, "0");
  assert.deepEqual(initiatorResult.sendKey, initiatorToResponder);
  assert.deepEqual(initiatorResult.receiveKey, responderToInitiator);
  assert.deepEqual(responderResult.sendKey, responderToInitiator);
  assert.deepEqual(responderResult.receiveKey, initiatorToResponder);
  assert.equal(initiatorResult.shortAuthenticationString, sas);
  assert.equal(responderResult.shortAuthenticationString, sas);

  const hello3Signature = Buffer.from(String(hello3.signature), "base64url");
  const hello4Signature = Buffer.from(String(hello4.signature), "base64url");
  assert.deepEqual(
    hello3Signature,
    sign(
      null,
      Buffer.concat([Buffer.from("initiator"), transcript]),
      initiatorIdentity.privateKey,
    ),
  );
  assert.deepEqual(
    hello4Signature,
    sign(
      null,
      Buffer.concat([Buffer.from("responder"), transcript]),
      responderIdentity.privateKey,
    ),
  );
  assert.equal(
    verify(
      null,
      Buffer.concat([Buffer.from("initiator"), transcript]),
      deviceKey.importEd25519PublicKey(initiatorIdentity.publicKey),
      hello3Signature,
    ),
    true,
  );
  assert.equal(
    verify(
      null,
      Buffer.concat([Buffer.from("responder"), transcript]),
      deviceKey.importEd25519PublicKey(responderIdentity.publicKey),
      hello4Signature,
    ),
    true,
  );

  const associatedData = envelope.envelopeHeader("data", sessionId);
  const initiatorChannel = new secureChannel.SecureChannel(
    initiatorResult.sendKey,
    initiatorResult.receiveKey,
  );
  const responderChannel = new secureChannel.SecureChannel(
    responderResult.sendKey,
    responderResult.receiveKey,
  );
  const plaintexts = fixedPlaintexts(purpose);
  const frames = {
    initiatorToResponder: plaintexts.map((plaintext, counter) => {
      const frame = envelope.encodeEnvelope(
        "data",
        sessionId,
        initiatorChannel.seal(plaintext, associatedData),
      );
      assert.deepEqual(
        frame,
        oracleSeal(
          initiatorToResponder,
          counter,
          plaintext,
          associatedData,
          sessionId,
        ),
      );
      assert.deepEqual(
        oracleOpen(initiatorToResponder, frame, associatedData),
        plaintext,
      );
      assert.deepEqual(
        responderChannel.open(frame.subarray(17), associatedData),
        plaintext,
      );
      return { counter, plaintextHex: hex(plaintext), envelopeHex: hex(frame) };
    }),
    responderToInitiator: plaintexts.map((plaintext, counter) => {
      const frame = envelope.encodeEnvelope(
        "data",
        sessionId,
        responderChannel.seal(plaintext, associatedData),
      );
      assert.deepEqual(
        frame,
        oracleSeal(
          responderToInitiator,
          counter,
          plaintext,
          associatedData,
          sessionId,
        ),
      );
      assert.deepEqual(
        oracleOpen(responderToInitiator, frame, associatedData),
        plaintext,
      );
      assert.deepEqual(
        initiatorChannel.open(frame.subarray(17), associatedData),
        plaintext,
      );
      return { counter, plaintextHex: hex(plaintext), envelopeHex: hex(frame) };
    }),
  };

  const helloBodies = Object.fromEntries(
    [hello1, hello2, hello3, hello4].map((hello, index) => [
      `hello${index + 1}`,
      JSON.stringify(hello),
    ]),
  );
  return {
    purpose,
    sessionId: {
      hex: hex(sessionId),
      base64url: base64url(sessionId),
    },
    identities: {
      initiator: {
        pkcs8Hex: hex(initiatorPkcs8),
        publicKey: initiatorIdentity.publicKey,
        deviceId: initiatorIdentity.deviceId,
      },
      responder: {
        pkcs8Hex: hex(responderPkcs8),
        publicKey: responderIdentity.publicKey,
        deviceId: responderIdentity.deviceId,
      },
    },
    helloBodies,
    commitment: {
      base64url: commitment,
      hex: hex(Buffer.from(commitment, "base64url")),
      initiatorEphemeral: initiatorEphemeral,
      initiatorNonce: base64url(initiatorNonce),
    },
    responderEphemeral: {
      base64url: responderEphemeral,
      nonce: base64url(responderNonce),
    },
    transcript: {
      hex: hex(transcript),
      base64url: base64url(transcript),
    },
    sharedSecretHex: hex(shared),
    signatures: {
      initiator: String(hello3.signature),
      responder: String(hello4.signature),
    },
    trafficKeys: {
      initiatorToResponderHex: hex(initiatorToResponder),
      responderToInitiatorHex: hex(responderToInitiator),
    },
    sas,
    frames,
  };
}

const staticIdentity = deviceKey.importDeviceKeyPair(
  Buffer.from(fixedIdentityPkcs8, "hex"),
);
const identityFixture = {
  source: fixtureSources([
    source(
      canopyPaths.interopTest,
      "91-94",
      "Fixed Ed25519 identity known answer.",
    ),
    source(canopyPaths.deviceKey, "23-37, 56-69"),
  ]),
  pkcs8Hex: fixedIdentityPkcs8,
  publicKey: staticIdentity.publicKey,
  deviceId: staticIdentity.deviceId,
};

const pairingSecretBytes = Buffer.from(
  Array.from({ length: 32 }, (_, index) => 0xa0 + (index % 16)),
);
const pairingTranscript = createHash("sha256")
  .update("canopy transcript vector")
  .digest();
const pairingProof = createHmac("sha256", pairingSecretBytes)
  .update(protocolSecurity.PAIR_PROOF_LABEL)
  .update(pairingTranscript)
  .digest("base64url");
assert.equal(pairingProof, "-Ttu8BAHKxQEEt5u8qgPAY_RZm6c_I2tQEb-YoJAxI0");

const zeroDeviceId = Buffer.alloc(16).toString("base64url");
const zeroSecret = Buffer.alloc(32).toString("base64url");
const canonicalFragment = `#device=${zeroDeviceId}&secret=${zeroSecret}`;
assert.deepEqual(pairingLink.parsePairingFragment(canonicalFragment), {
  deviceId: zeroDeviceId,
  secret: zeroSecret,
});

const invalidFragments = [
  { value: "", source: "remote-control-contract.test.ts:148-158" },
  { value: "#code=123456", source: "remote-control-contract.test.ts:148-158" },
  {
    value: `#device=${zeroDeviceId}`,
    source: "remote-control-contract.test.ts:148-158",
  },
  {
    value: `#secret=${zeroSecret}`,
    source: "remote-control-contract.test.ts:148-158",
  },
  {
    value: `${canonicalFragment}&secret=${zeroSecret}`,
    source: "remote-control-contract.test.ts:148-158",
  },
  {
    value: `${canonicalFragment}=`,
    source: "remote-control-contract.test.ts:148-158",
  },
  {
    value: `${canonicalFragment}&code=1`,
    source: "remote-control-contract.test.ts:148-158",
  },
  {
    value: `#device=${zeroDeviceId}&secret=${zeroSecret.slice(0, -1)}B`,
    source: "remote-control-contract.test.ts:148-158",
  },
  {
    value: `#device=${zeroDeviceId.slice(0, -1)}B&secret=${zeroSecret}`,
    source: "generated",
  },
];
for (const item of invalidFragments) {
  assert.equal(pairingLink.parsePairingFragment(item.value), null, item.value);
}

const validLinkOrigins = [
  {
    origin: "https://example.com",
    expectedOrigin: "https://example.com",
    generated: false,
  },
  {
    origin: "HTTPS://EXAMPLE.COM:443/",
    expectedOrigin: "https://example.com",
    generated: true,
  },
  {
    origin: "https://example.com:",
    expectedOrigin: "https://example.com",
    generated: true,
  },
  {
    origin: "http://LOCALHOST:80/",
    expectedOrigin: "http://localhost",
    generated: true,
  },
  {
    origin: "http://127.0.0.1:8080",
    expectedOrigin: "http://127.0.0.1:8080",
    generated: true,
  },
  {
    origin: "http://[::1]:80",
    expectedOrigin: "http://[::1]",
    generated: true,
  },
];
const linkCases = validLinkOrigins.map((item) => {
  const expected = pairingLink.buildPairingLink(
    item.origin,
    zeroDeviceId,
    zeroSecret,
  );
  assert.equal(
    expected,
    `${item.expectedOrigin}/portal/pair#device=${zeroDeviceId}&secret=${zeroSecret}`,
  );
  return { ...item, expected };
});

const invalidLinkOrigins = [
  {
    origin: "https://user@example.com",
    source: "remote-control-contract.test.ts:160-162",
  },
  {
    origin: "http://example.com",
    source: "remote-control-contract.test.ts:163",
  },
  { origin: "https://example.com/path", source: "generated" },
  { origin: "https://example.com?x=1", source: "generated" },
  { origin: "https://example.com#fragment", source: "generated" },
  { origin: "https://example.com:65536", source: "generated" },
  { origin: "https://[::1", source: "generated" },
  { origin: "http://[::2]", source: "generated" },
  { origin: "http://127.0.0.2", source: "generated" },
  { origin: "ftp://example.com", source: "generated" },
];
for (const item of invalidLinkOrigins) {
  assert.throws(() =>
    pairingLink.buildPairingLink(item.origin, zeroDeviceId, zeroSecret),
  );
}

const zero32 = Buffer.alloc(32);
const zero16 = Buffer.alloc(16);
const noncanonical32 = `${zero32.toString("base64url").slice(0, -1)}B`;
const noncanonical16 = `${zero16.toString("base64url").slice(0, -1)}B`;
const canonicalCases = [
  {
    byteLength: 16,
    value: zero16.toString("base64url"),
    expectedHex: hex(zero16),
    valid: true,
  },
  {
    byteLength: 32,
    value: zero32.toString("base64url"),
    expectedHex: hex(zero32),
    valid: true,
  },
  { byteLength: 32, value: noncanonical32, expectedHex: null, valid: false },
  {
    byteLength: 32,
    value: `${zero32.toString("base64url")}=`,
    expectedHex: null,
    valid: false,
  },
  {
    byteLength: 32,
    value: zero32.toString("base64url").slice(1),
    expectedHex: null,
    valid: false,
  },
  { byteLength: 16, value: noncanonical16, expectedHex: null, valid: false },
  {
    byteLength: 32,
    value: `+${zero32.toString("base64url").slice(1)}`,
    expectedHex: null,
    valid: false,
  },
  {
    byteLength: 32,
    value: `/${zero32.toString("base64url").slice(1)}`,
    expectedHex: null,
    valid: false,
  },
];
for (const item of canonicalCases) {
  assert.equal(
    protocolSecurity.decodeCanonicalBase64url(item.value, item.byteLength) !==
      null,
    item.valid,
    item.value,
  );
}

const lenientCases = [
  { value: "AAAAA", expectedHex: "000000" },
  { value: noncanonical32, expectedHex: "00".repeat(32) },
  { value: "", expectedHex: "" },
  { value: "AA+A", expectedHex: null },
  { value: "AAAA+", expectedHex: null },
  { value: "AAAA/", expectedHex: null },
  { value: "AAAA=", expectedHex: null },
  { value: "AA AA", expectedHex: null },
  { value: "AéA", expectedHex: null },
  { value: "+", expectedHex: null },
];
for (const item of lenientCases) {
  let actualHex: string | null;
  try {
    actualHex = hex(remoteSessionBytes.decodeBase64Url(item.value));
  } catch {
    actualHex = null;
  }
  assert.equal(actualHex, item.expectedHex, item.value);
}

const base64Fixture = {
  source: fixtureSources([
    source(canopyPaths.security, "6-30", "Canonical base64url checks."),
    source(canopyPaths.contractTest, "87-98, 121-138"),
    source(
      canopyPaths.remoteSessionBytes,
      "56-79",
      "Lenient Node-compatible decoder; trailing bits are ignored.",
    ),
  ]),
  canonical: canonicalCases,
  lenient: lenientCases,
};

const pairingFixture = {
  source: fixtureSources([
    source(
      canopyPaths.interopTest,
      "318-331",
      "Fixed transcript-bound HMAC known answer.",
    ),
    source(canopyPaths.security, "6-30, 43"),
    source(canopyPaths.pairingLink, "9-47"),
    source(canopyPaths.contractTest, "140-164"),
  ]),
  proof: {
    label: protocolSecurity.PAIR_PROOF_LABEL,
    secretHex: hex(pairingSecretBytes),
    secretBase64url: base64url(pairingSecretBytes),
    transcriptInputUtf8: "canopy transcript vector",
    transcriptSha256Hex: hex(pairingTranscript),
    expected: pairingProof,
  },
  fragment: {
    valid: canonicalFragment,
    deviceId: zeroDeviceId,
    secret: zeroSecret,
    invalid: invalidFragments,
  },
  links: {
    deviceId: zeroDeviceId,
    secret: zeroSecret,
    validOrigins: linkCases,
    invalidOrigins: invalidLinkOrigins,
  },
};

const vectors = {
  control: runHandshake("control"),
  pair: runHandshake("pair"),
};
assert.equal(ephemeralQueue.length, 0);
assert.equal(nonceQueue.length, 0);

const abortMessage = "Canopy vector: pairing was declined.";
const abortEnvelope = envelope.encodeEnvelope(
  "abort",
  sessionId,
  Buffer.from(JSON.stringify({ message: abortMessage }), "utf8"),
);

const handshakeFixture = {
  source: fixtureSources([
    source(canopyPaths.handshake, "123-190, 227-378, 403-478"),
    source(canopyPaths.deviceKey, "23-37, 56-79"),
    source(canopyPaths.secureChannel, "19-83"),
    source(canopyPaths.envelope, "43-79"),
    source(
      canopyPaths.interopTest,
      "96-138",
      "Independent transcript and commitment oracles.",
    ),
  ]),
  fixedInputs: {
    initiatorEd25519SeedHex: hex(initiatorSeed),
    responderEd25519SeedHex: hex(responderSeed),
    initiatorX25519PrivateHex: hex(bytes(0x41, 32)),
    responderX25519PrivateHex: hex(bytes(0x61, 32)),
    initiatorNonceHex: hex(initiatorNonce),
    responderNonceHex: hex(responderNonce),
    sessionIdHex: hex(sessionId),
  },
  abort: {
    message: abortMessage,
    envelopeHex: hex(abortEnvelope),
  },
  vectors,
};

mkdirSync(fixtureDirectory, { recursive: true });
const fixtures = [
  ["identity.json", identityFixture],
  ["pairing.json", pairingFixture],
  ["base64url.json", base64Fixture],
  ["handshake.json", handshakeFixture],
] as const;
for (const [name, value] of fixtures) {
  writeFileSync(
    resolve(fixtureDirectory, name),
    `${JSON.stringify(value, null, 2)}\n`,
    "utf8",
  );
}

console.log(`Wrote ${fixtures.length} Canopy vectors to ${fixtureDirectory}`);
