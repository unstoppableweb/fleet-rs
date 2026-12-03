import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

function fail(code: string): never {
  throw Object.assign(new Error(), { code });
}

function requiredEnv(name: string): string {
  const value = process.env[name];
  if (value === undefined || value.length === 0) {
    fail(`missing_${name.toLowerCase()}`);
  }
  return value;
}

function decodeBase64Url(value: string): Uint8Array {
  return new Uint8Array(Buffer.from(value, 'base64url'));
}

async function waitForRelay(relay: { connectionStatus: string }): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (relay.connectionStatus !== 'connected') {
    if (
      relay.connectionStatus === 'failed' ||
      relay.connectionStatus === 'unsupported' ||
      relay.connectionStatus === 'unavailable'
    ) {
      fail(`relay_${relay.connectionStatus}`);
    }
    if (Date.now() >= deadline) fail('relay_ready_timeout');
    await new Promise<void>((resolveWait) => setTimeout(resolveWait, 20));
  }
}

async function main(): Promise<Record<string, unknown>> {
  const importRemoteSession = await import(
    pathToFileURL(resolve(process.cwd(), 'packages/remote-session/src/index.ts')).href
  );
  const { REMOTE_PROTOCOL_VERSION } = (await import(
    pathToFileURL(resolve(process.cwd(), 'packages/protocol/src/remote-control/session.ts')).href
  )) as { REMOTE_PROTOCOL_VERSION: number };
  const relayUrl = requiredEnv('RELAY_URL');
  const relayToken = requiredEnv('RELAY_TOKEN');
  const hostDeviceId = requiredEnv('HOST_DEVICE_ID');
  const hostPublicKey = requiredEnv('HOST_PUBLIC_KEY');
  const identityPkcs8 = decodeBase64Url(requiredEnv('CONTROLLER_PKCS8'));
  const pairingSecret = decodeBase64Url(requiredEnv('PAIRING_SECRET'));

  const url = new URL(relayUrl);
  assert.equal(url.protocol, 'ws:');
  assert.equal(url.hostname, '127.0.0.1');

  const identity = await importRemoteSession.importDeviceIdentityPkcs8(identityPkcs8);
  const WebSocketConstructor = globalThis.WebSocket;
  if (typeof WebSocketConstructor !== 'function') {
    fail('node_websocket_unavailable');
  }

  const relay = new importRemoteSession.RelayClient({
    kind: 'browser',
    mintToken: async () => ({
      token: relayToken,
      relayUrl,
      expiresAt: new Date(Date.now() + 60_000).toISOString(),
    }),
    deviceInfo: () => ({
      deviceId: identity.deviceId,
      name: 'Canopy interop controller',
      platform: 'linux',
      appVersion: '1.0.0-interop',
      publicKey: identity.publicKey,
      acceptsRemoteControl: false,
    }),
    createSocket:
      importRemoteSession.createWebSocketRelaySocketFactory(WebSocketConstructor),
  });
  const sessions = new importRemoteSession.RemoteSessionManager({
    transport: relay,
    identity: () => identity,
  });
  let connection: {
    close(): void;
    connect(): Promise<{
      version?: { protocolVersion?: number };
      features?: { controllerProfiles?: boolean; pairingProof?: boolean };
    }>;
    transport: {
      invoke(channel: string, ...args: unknown[]): Promise<unknown>;
    };
  } | null = null;

  try {
    relay.start();
    await waitForRelay(relay);

    // What a deployed browser of this Canopy build sends
    // (apps/web/src/lib/remote-control-direct/owner-host.ts).
    const controller = {
      kind: 'browser',
      version: { protocolVersion: REMOTE_PROTOCOL_VERSION, appVersion: 'portable-interop' },
      minVersion: REMOTE_PROTOCOL_VERSION,
    };
    const proofPairing = await importRemoteSession.pairWithHost({
      sessions,
      hostDeviceId,
      controller,
      request: { name: 'Canopy interop controller', platform: 'linux' },
      proofSecret: pairingSecret,
    });
    assert.equal(proofPairing.approved, true);
    assert.equal(proofPairing.method, 'proof');
    assert.equal(proofPairing.hostDeviceId, hostDeviceId);
    assert.equal(proofPairing.hostPublicKey, hostPublicKey);

    const codePairing = await importRemoteSession.pairWithHost({
      sessions,
      hostDeviceId,
      controller,
      request: { name: 'Canopy interop controller', platform: 'linux' },
    });
    assert.equal(codePairing.approved, true);
    // Canopy names its no-proof SAS flow "sas"; the interop result uses
    // Fleet's "code" label for the same pairing mode.
    assert.equal(codePairing.method, 'sas');
    const codePairingMethod = codePairing.method === 'sas' ? 'code' : null;
    assert.equal(codePairingMethod, 'code');
    const codePairingMatchesHostIdentity =
      codePairing.hostDeviceId === hostDeviceId &&
      codePairing.hostPublicKey === hostPublicKey;
    assert.equal(codePairingMatchesHostIdentity, true);

    const wrongProofSecret = Uint8Array.from(pairingSecret);
    wrongProofSecret[0] ^= 0xff;
    const wrongProofPairing = await importRemoteSession.pairWithHost({
      sessions,
      hostDeviceId,
      controller,
      request: { name: 'Canopy interop controller', platform: 'linux' },
      proofSecret: wrongProofSecret,
    });
    assert.equal(wrongProofPairing.approved, false);
    assert.equal(wrongProofPairing.method, 'proof');

    connection = new importRemoteSession.RemoteControllerConnection({
      sessions,
      host: {
        deviceId: proofPairing.hostDeviceId,
        publicKey: proofPairing.hostPublicKey,
      },
      controller,
      autoReconnect: false,
    });
    const hello = await connection.connect();
    assert.equal(hello.features?.controllerProfiles, true);
    assert.equal(hello.features?.pairingProof, true);

    const echoInput = { message: 'fleet relay interop' };
    const echo = (await connection.transport.invoke('interop.echo', echoInput)) as {
      channel?: unknown;
      args?: unknown;
    };
    assert.equal(echo.channel, 'interop.echo');
    assert.deepEqual(echo.args, [echoInput]);

    return {
      ok: true,
      proofPairing: {
        approved: proofPairing.approved,
        method: proofPairing.method,
        matchesHostIdentity:
          proofPairing.hostDeviceId === hostDeviceId &&
          proofPairing.hostPublicKey === hostPublicKey,
      },
      codePairing: {
        approved: codePairing.approved,
        method: codePairingMethod,
        matchesHostIdentity: codePairingMatchesHostIdentity,
      },
      wrongProofApproved: wrongProofPairing.approved,
      controllerHello: {
        canopyProtocolVersion: REMOTE_PROTOCOL_VERSION,
        protocolVersion: hello.version?.protocolVersion,
        controllerProfiles: hello.features?.controllerProfiles,
        pairingProof: hello.features?.pairingProof,
      },
      echo: { channel: echo.channel, args: echo.args },
    };
  } finally {
    connection?.close();
    sessions.dispose();
    relay.stop();
  }
}

try {
  const result = await main();
  process.stdout.write(`${JSON.stringify(result)}\n`);
} catch (error) {
  const detail =
    error instanceof Error
      ? {
          name: error.name,
          code: typeof Reflect.get(error, 'code') === 'string' ? Reflect.get(error, 'code') : undefined,
        }
      : { name: 'Error' };
  process.stdout.write(`${JSON.stringify({ ok: false, error: detail })}\n`);
  process.exitCode = 1;
}
