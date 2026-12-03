// Phase 04: Canopy's controller, pairer, delegation signer and IPC decoders
// drive fleetd's real HostEnv. No web app, Electron or live Canopy services.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { createRequire, syncBuiltinESMExports } from 'node:module';
import net from 'node:net';
import { resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';
import { runInNewContext } from 'node:vm';

const input = createInterface({ input: process.stdin, terminal: false });
const lines = input[Symbol.asyncIterator]();
const emit = (value: unknown): void => { process.stdout.write(`${JSON.stringify(value)}\n`); };
let scenario = 'setup';

async function receive(): Promise<any> {
  const line = await lines.next();
  assert.equal(line.done, false);
  return JSON.parse(line.value!);
}

async function checkpoint(op: string, fields = {}): Promise<void> {
  emit({ op, ...fields });
  assert.equal((await receive()).ok, true);
}

function pass(name: string, details = {}): void {
  emit({ op: 'pass', scenario: name, ...details });
}

// Enforce loopback before importing upstream code. In addition to checking
// the relay URL, refuse fetch and every TCP connection outside 127.0.0.1.
const connect = net.Socket.prototype.connect;
net.Socket.prototype.connect = function (...args: any[]) {
  // Node normalizes internal connect arguments as [options, callback].
  const options = Array.isArray(args[0]) ? args[0][0] : args[0];
  assert.equal(typeof options, 'object', 'TCP must use explicit loopback options');
  assert.equal(options.host, '127.0.0.1', 'non-loopback TCP forbidden');
  return Reflect.apply(connect, this, args);
};
syncBuiltinESMExports();
globalThis.fetch = async () => { throw new Error('fetch forbidden in interop'); };

async function main(): Promise<void> {
  const config = await receive();
  const source = (path: string) => pathToFileURL(resolve(process.cwd(), path)).href;
  const remote = await import(source('packages/remote-session/src/index.ts'));
  const protocol = await import(source('packages/protocol/src/remote-control/index.ts'));
  const { createIpcCanopyClient } = await import(source('packages/ipc-canopy-client/src/index.ts'));
  const relayUrl = new URL(config.relayUrl);
  assert.equal(relayUrl.protocol, 'ws:');
  assert.equal(relayUrl.hostname, '127.0.0.1');
  assert.equal(typeof globalThis.WebSocket, 'function');

  // The web's parser is private and its module imports Next/server services.
  // Execute the actual schema expression from that checkout, not a local copy.
  const runtime = await readFile(resolve(process.cwd(),
    'apps/web/src/lib/mcp-server/remotes/direct/runtime.ts'), 'utf8');
  const schema = /const InstallIdResultSchema = (z\.object\(\{[\s\S]*?\}\));/.exec(runtime);
  assert.ok(schema, 'Canopy install-id parser moved; inspect its new source');
  const { z } = createRequire(resolve(process.cwd(), 'package.json'))('zod');
  const installIdParser = runInNewContext(schema[1]!, { z }, { timeout: 1000 });

  const fragment = protocol.parsePairingFragment(new URL(config.link).hash);
  assert.ok(fragment, 'Canopy must accept fleet link fragment');
  assert.equal(fragment.deviceId, config.host.deviceId);
  const proofSecret = remote.decodeBase64Url(fragment.secret);
  const browserProfile = remote.webControllerProfile('browser', 'fleet-interop');
  const hostedProfile = remote.webControllerProfile('hosted', 'fleet-interop');
  const handles: any[] = [];
  const connections: any[] = [];

  async function open(fixture: any, kind: 'browser' | 'hosted'): Promise<any> {
    const identity = await remote.importDeviceIdentityPkcs8(remote.decodeBase64Url(fixture.pkcs8));
    const relay = new remote.RelayClient({
      kind,
      mintToken: async () => ({ token: fixture.token, relayUrl: config.relayUrl,
        expiresAt: new Date(Date.now() + 120_000).toISOString() }),
      deviceInfo: () => ({ deviceId: identity.deviceId, publicKey: identity.publicKey,
        name: `Canopy interop ${kind}`, platform: 'linux', appVersion: 'interop',
        acceptsRemoteControl: false }),
      createSocket: remote.createWebSocketRelaySocketFactory(globalThis.WebSocket),
    });
    const handle: any = { identity, relay, removeBeforeHello3: false };
    const transport = {
      onFrame: relay.onFrame.bind(relay),
      onPeerOffline: relay.onPeerOffline.bind(relay),
      onUndeliverable: relay.onUndeliverable.bind(relay),
      sendFrame(peer: string, payload: Uint8Array): boolean {
        if (handle.removeBeforeHello3 && remote.decodeEnvelope(payload)?.type === 'hello3') {
          handle.removeBeforeHello3 = false;
          // Delay only delivery, leaving Canopy's handshake bytes unchanged.
          void checkpoint('remove-before-hello3').then(() => {
            assert.equal(relay.sendFrame(peer, payload), true);
          }).catch(() => handle.sessions.dispose());
          return true;
        }
        return relay.sendFrame(peer, payload);
      },
    };
    handle.sessions = new remote.RemoteSessionManager({ transport, identity: () => identity });
    handle.stop = () => { handle.sessions.dispose(); relay.stop(); };
    handles.push(handle);
    relay.start();
    const deadline = Date.now() + 10_000;
    while (relay.connectionStatus !== 'connected') {
      assert.ok(Date.now() < deadline, 'relay ready timeout');
      assert.ok(!['failed', 'unsupported', 'unavailable'].includes(relay.connectionStatus));
      await new Promise((done) => setTimeout(done, 10));
    }
    return handle;
  }

  function connection(handle: any, controller: any, delegation?: any): any {
    const result = new remote.RemoteControllerConnection({ sessions: handle.sessions,
      host: config.host, controller, delegation, autoReconnect: false });
    connections.push(result);
    return result;
  }

  async function refused(handle: any, profile: any, stage: 'hello1' | 'hello3', delegation?: any) {
    const control = connection(handle, profile, delegation);
    await assert.rejects(control.connect(), (error: any) => {
      assert.ok(remote.isPeerRefusal(error));
      assert.equal(error.code, 'unauthorized_peer');
      assert.equal(error.message, remote.PEER_REFUSAL_MESSAGES[stage]);
      return true;
    });
    control.close();
    pass(scenario, { refusal: remote.PEER_REFUSAL_MESSAGES[stage], code: 'unauthorized_peer' });
  }

  function hello(hello: any, profile: any, required: any): void {
    remote.assertHostSupportsController(hello, profile, required);
    assert.equal(hello.version.protocolVersion, 1022);
  }

  async function snapshot(control: any, args: any): Promise<void> {
    const client = createIpcCanopyClient(control.transport, {
      capabilities: { localExecution: false, terminalPty: false, fileSystemAccess: 'read',
        voice: false, settingsScope: 'api-keys-only', pipelines: 'read-only',
        routing: 'in-memory', overviewNotifications: false },
      openExternalUrl: () => { throw new Error('external URL forbidden'); },
    });
    const value = await client.query('session.snapshot', args);
    // Canopy's adapter currently uses its record decoder. Check the Tier 0
    // shell independently too, so any arbitrary object cannot pass this test.
    for (const key of ['workspaces', 'worktrees', 'chatProjects', 'standaloneChats',
      'chatMessages', 'chatSummaries', 'terminalSessions', 'fileRoots']) {
      assert.deepEqual(value[key], []);
    }
    assert.equal(value.connectionStatus, 'active');
    assert.equal(value.refreshing, false);
  }

  try {
    const browser = await open(config.browser, 'browser');
    scenario = 'unpaired-hello1';
    await refused(browser, browserProfile, 'hello1');

    scenario = 'wrong-proof';
    const wrongSecret = Uint8Array.from(proofSecret);
    wrongSecret[0] ^= 0xff;
    const wrong = await remote.pairWithHost({ sessions: browser.sessions,
      hostDeviceId: fragment.deviceId, controller: browserProfile,
      request: { name: 'Canopy interop browser', platform: 'linux' }, proofSecret: wrongSecret });
    assert.equal(wrong.approved, false);
    assert.equal(wrong.method, 'proof');
    await checkpoint('check-unpaired');
    pass(scenario);

    scenario = 'browser-link-pairing';
    const paired = await remote.pairWithHost({ sessions: browser.sessions,
      hostDeviceId: fragment.deviceId, controller: browserProfile,
      request: { name: 'Canopy interop browser', platform: 'linux' }, proofSecret });
    assert.equal(paired.approved, true);
    assert.equal(paired.method, 'proof');
    assert.equal(paired.hostPublicKey, config.host.publicKey);
    pass(scenario);

    scenario = 'browser-hello-1022-and-decoded-snapshot';
    const browserControl = connection(browser, browserProfile);
    hello(await browserControl.connect(), browserProfile, { pairingProof: true });
    await snapshot(browserControl, {});
    browserControl.close();
    pass(scenario);

    scenario = 'hosted-code-pairing-person-approval';
    const root = await open(config.root, 'hosted');
    let gotCode!: (code: string) => void;
    const code = new Promise<string>((done) => { gotCode = done; });
    let settled = false;
    const pairing = remote.pairWithHost({ sessions: root.sessions,
      hostDeviceId: config.host.deviceId, controller: hostedProfile,
      request: { name: 'Canopy interop hosted root', platform: 'linux' },
      onShortAuthenticationString: gotCode,
    });
    void pairing.then(() => { settled = true; }, () => { settled = true; });
    const sas = await code;
    assert.equal(settled, false);
    await checkpoint('approve', { code: sas });
    const rootPairing = await pairing;
    assert.equal(rootPairing.approved, true);
    assert.equal(rootPairing.method, 'sas');
    assert.equal(rootPairing.hostPublicKey, config.host.publicKey);
    pass(scenario);

    scenario = 'hosted-root-install-id-parser-and-snapshot-refusal';
    const rootControl = connection(root, hostedProfile);
    hello(await rootControl.connect(), hostedProfile, {});
    const install = installIdParser.parse(await rootControl.transport.invoke('remote-control:install-id'));
    assert.equal(install.installId, config.installId);
    await assert.rejects(rootControl.transport.invoke('desktop:session-snapshot', {}),
      (error: any) => error.code === 'remote_channel_unavailable');
    rootControl.close();
    pass(scenario);

    scenario = 'delegated-hosted-hello-1022-and-decoded-snapshots';
    const delegated = await open(config.session, 'hosted');
    // The web runtime signs an ephemeral session with its paired hosted root.
    const delegation = await remote.signHostedDelegation(root.identity,
      delegated.identity.publicKey, Date.now() + 8 * 60_000);
    const delegatedControl = connection(delegated, hostedProfile, delegation);
    hello(await delegatedControl.connect(), hostedProfile, { hostedDelegation: true });
    await snapshot(delegatedControl, {});
    await snapshot(delegatedControl, { includeChatSummaries: true });
    delegatedControl.close();
    pass(scenario);

    scenario = 'malformed-delegation-hello1';
    await refused(delegated, hostedProfile, 'hello1', { ...delegation, signature: 'malformed' });

    browser.stop();
    scenario = 'wrong-kind-hello1';
    // The same key is pinned as browser; the relay now authenticates hosted.
    const wrongKind = await open(config.wrongKind, 'hosted');
    await refused(wrongKind, hostedProfile, 'hello1');
    wrongKind.stop();

    scenario = 'removed-between-hello2-and-hello3';
    const removing = await open(config.browser, 'browser');
    removing.removeBeforeHello3 = true;
    await refused(removing, browserProfile, 'hello3');

    scenario = 'removed-device-hello1';
    await refused(removing, browserProfile, 'hello1');
    emit({ op: 'complete' });
  } finally {
    for (const control of connections) control.close();
    for (const handle of handles) handle.stop();
  }
}

try {
  await main();
} catch {
  // Upstream errors can include tokens or keys. Report only the scenario.
  emit({ op: 'failure', scenario });
  process.exitCode = 1;
} finally {
  input.close();
}
