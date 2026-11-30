import test, { type TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { ShadowCast } from '../core/ShadowCast.js';
import { SignalingClient } from '../signaling/SignalingClient.js';
import { MeshManager } from '../mesh/MeshManager.js';

class MockReconnectSocket {
  static OPEN = 1;
  static CLOSED = 3;
  static instances: MockReconnectSocket[] = [];
  readyState = 0;
  onopen: (() => void) | null = null;
  onclose: (() => void) | null = null;
  onerror: (() => void) | null = null;
  onmessage: ((event: { data: string }) => void) | null = null;
  sent: unknown[] = [];

  constructor(public readonly url: string) {
    MockReconnectSocket.instances.push(this);
  }
  send(data: string) {
    this.sent.push(JSON.parse(data));
  }
  close() {
    this.readyState = MockReconnectSocket.CLOSED;
    this.onclose?.();
  }
  open() {
    this.readyState = MockReconnectSocket.OPEN;
    this.onopen?.();
  }
  receive(message: unknown) {
    this.onmessage?.({ data: JSON.stringify(message) });
  }
}

function installMockSocket(t: TestContext) {
  const original = globalThis.WebSocket;
  MockReconnectSocket.instances = [];
  globalThis.WebSocket = MockReconnectSocket as unknown as typeof WebSocket;
  t.after(() => {
    globalThis.WebSocket = original;
  });
}

test('SignalingClient appends authToken query parameter and auto-reconnects after unexpected drop', async (t) => {
  installMockSocket(t);
  const client = new SignalingClient('ws://localhost:8080/ws', {
    authToken: 'secret-token-123',
    autoReconnect: true,
    maxReconnectAttempts: 3,
    reconnectBaseDelayMs: 15,
    reconnectMaxDelayMs: 50,
  });
  t.after(() => client.disconnect());

  const reconnectingAttempts: number[] = [];
  let reconnectedCount = 0;
  client.onReconnecting((attempt) => reconnectingAttempts.push(attempt));
  client.onReconnected(() => {
    reconnectedCount++;
  });

  const joinPromise = client.connect('alpha-room', 'peer-1');
  const firstSocket = MockReconnectSocket.instances[0];
  assert.equal(firstSocket.url, 'ws://localhost:8080/ws?token=secret-token-123');
  firstSocket.open();
  firstSocket.receive({ type: 'room-peers', room: 'alpha-room', id: 'peer-1', peers: [] });
  await joinPromise;
  assert.equal(client.isConnected, true);

  // Simulate unexpected server drop
  firstSocket.close();
  assert.equal(client.isConnected, false);
  assert.deepEqual(reconnectingAttempts, [1]);

  // Wait for backoff timer to open a second socket
  await new Promise((r) => setTimeout(r, 40));
  assert.equal(MockReconnectSocket.instances.length, 2);
  const secondSocket = MockReconnectSocket.instances[1];
  assert.equal(secondSocket.url, 'ws://localhost:8080/ws?token=secret-token-123');
  secondSocket.open();
  secondSocket.receive({ type: 'room-peers', room: 'alpha-room', id: 'peer-1', peers: [] });
  await new Promise((r) => setTimeout(r, 10));

  assert.equal(client.isConnected, true);
  assert.equal(reconnectedCount, 1);
});

test('MeshManager enforces maxPeers cap for both outgoing and incoming offers', async (t) => {
  const originalRTC = globalThis.RTCPeerConnection;
  class MinimalPC {
    signalingState = 'stable';
    connectionState = 'new';
    iceConnectionState = 'new';
    localDescription: unknown = null;
    remoteDescription: unknown = null;
    createDataChannel() {
      return { readyState: 'connecting', binaryType: 'arraybuffer', close() {} };
    }
    async createOffer() {
      return { type: 'offer', sdp: 'o' };
    }
    async createAnswer() {
      return { type: 'answer', sdp: 'a' };
    }
    async setLocalDescription(d: unknown) {
      this.localDescription = d;
    }
    async setRemoteDescription(d: unknown) {
      this.remoteDescription = d;
    }
    async addIceCandidate() {}
    close() {
      this.signalingState = 'closed';
    }
  }
  (globalThis as unknown as { RTCPeerConnection: unknown }).RTCPeerConnection = MinimalPC;
  t.after(() => {
    globalThis.RTCPeerConnection = originalRTC;
  });

  const sentOffers: string[] = [];
  const sentAnswers: string[] = [];
  const fakeSignaling = {
    sendOffer: (target: string) => {
      sentOffers.push(target);
      return true;
    },
    sendAnswer: (target: string) => {
      sentAnswers.push(target);
      return true;
    },
    sendIceCandidate: () => true,
  } as unknown as SignalingClient;

  const mesh = new MeshManager('peer-0', fakeSignaling, [], { onDataMessage: () => {} }, 2);
  t.after(() => mesh.cleanup());

  await mesh.handleSignalingMessage({
    type: 'room-peers',
    peers: ['peer-1', 'peer-2', 'peer-3', 'peer-4'],
  });
  assert.equal(sentOffers.length, 2, 'Should initiate offers up to maxPeers=2');

  // Incoming offer beyond maxPeers should be ignored
  await mesh.handleSignalingMessage({
    type: 'offer',
    from: 'peer-5',
    sdp: { type: 'offer', sdp: 'v=0' },
  });
  assert.equal(sentAnswers.length, 0, 'Should ignore incoming offers when already at maxPeers');
});

test('ShadowCast supports AbortSignal cancellation, preload, and cache/stats inspection', async (t) => {
  const client = new ShadowCast({
    cache: { driver: 'memory' },
    autoReconnect: false,
  });
  t.after(() => client.destroy());

  let resolveSlow!: (res: Response) => void;
  t.mock.method(globalThis, 'fetch', async (url: string) => {
    if (url.endsWith('/slow.txt')) {
      return new Promise<Response>((resolve) => {
        resolveSlow = resolve;
      });
    }
    return new Response(`body-for-${url}`, { headers: { 'Content-Type': 'text/plain' } });
  });

  // 1. Pre-aborted signal rejects immediately
  const preAborted = new AbortController();
  preAborted.abort(new Error('already canceled'));
  await assert.rejects(
    client.requestAssetBlob('https://example.com/a.txt', { signal: preAborted.signal }),
    /already canceled/
  );

  // 2. Coalesced request: aborting caller 1 does not break caller 2
  const caller1Abort = new AbortController();
  const p1 = client.requestAssetBlob('https://example.com/slow.txt', { signal: caller1Abort.signal });
  const p2 = client.requestAssetBlob('https://example.com/slow.txt');
  await new Promise((r) => setTimeout(r, 10));
  caller1Abort.abort(new Error('caller1 aborted'));
  await assert.rejects(p1, /caller1 aborted/);
  resolveSlow(new Response('slow-data'));
  const blob2 = await p2;
  assert.equal(await blob2.text(), 'slow-data');

  // 3. Preload warms cache and getCacheStats reflects entries and bytes
  const results = await client.preload([
    'https://example.com/one.txt',
    'https://example.com/two.txt',
  ]);
  assert.equal(results.every((r) => r.status === 'fulfilled'), true);

  const cacheStats = await client.getCacheStats();
  assert.equal(cacheStats.entriesCount, 3);
  assert.ok(cacheStats.sizeBytes > 0);
  assert.equal(client.connectionState, 'disconnected');
  assert.deepEqual(client.getPeerIds(), []);
  assert.equal(client.stats.p2pOffloadRatio, 0);
});
