import { SignalingMessagePayload } from '../core/types.js';

export type SignalingMessageHandler = (msg: SignalingMessagePayload) => void;

export interface SignalingClientOptions {
  connectTimeoutMs?: number;
  authToken?: string;
  autoReconnect?: boolean;
  maxReconnectAttempts?: number;
  reconnectBaseDelayMs?: number;
  reconnectMaxDelayMs?: number;
}

interface Connection {
  socket: WebSocket;
  room: string;
  peerId: string;
  ready: boolean;
  joined: Promise<void>;
  finish: (error?: Error) => void;
}

const MAX_TIMER_MS = 2_147_483_647;

function buildSocketUrl(baseUrl: string, authToken?: string): string {
  if (!authToken) return baseUrl;
  try {
    const parsed = new URL(baseUrl);
    if (!parsed.searchParams.has('token')) {
      parsed.searchParams.set('token', authToken);
    }
    return parsed.toString();
  } catch {
    const separator = baseUrl.includes('?') ? '&' : '?';
    return `${baseUrl}${separator}token=${encodeURIComponent(authToken)}`;
  }
}

export class SignalingClient {
  private connection: Connection | null = null;
  private messageHandlers = new Set<SignalingMessageHandler>();
  private closeHandlers = new Set<() => void>();
  private reconnectingHandlers = new Set<(attempt: number) => void>();
  private reconnectedHandlers = new Set<() => void>();

  private readonly connectTimeoutMs: number;
  private readonly authToken?: string;
  private readonly autoReconnect: boolean;
  private readonly maxReconnectAttempts: number;
  private readonly reconnectBaseDelayMs: number;
  private readonly reconnectMaxDelayMs: number;

  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectAttempts = 0;
  private lastSession: { room: string; peerId: string } | null = null;

  constructor(
    public readonly url: string,
    optionsOrTimeout: number | SignalingClientOptions = 10000
  ) {
    const opts: SignalingClientOptions = typeof optionsOrTimeout === 'number'
      ? { connectTimeoutMs: optionsOrTimeout }
      : optionsOrTimeout;
    this.connectTimeoutMs = Number.isFinite(opts.connectTimeoutMs) && opts.connectTimeoutMs! > 0
      ? Math.min(opts.connectTimeoutMs!, MAX_TIMER_MS)
      : 10000;
    this.authToken = opts.authToken || undefined;
    this.autoReconnect = opts.autoReconnect ?? false;
    this.maxReconnectAttempts = Number.isFinite(opts.maxReconnectAttempts) && opts.maxReconnectAttempts! >= 0
      ? Math.floor(opts.maxReconnectAttempts!)
      : 10;
    this.reconnectBaseDelayMs = Number.isFinite(opts.reconnectBaseDelayMs) && opts.reconnectBaseDelayMs! > 0
      ? opts.reconnectBaseDelayMs!
      : 1000;
    this.reconnectMaxDelayMs = Number.isFinite(opts.reconnectMaxDelayMs) && opts.reconnectMaxDelayMs! > 0
      ? Math.min(opts.reconnectMaxDelayMs!, MAX_TIMER_MS)
      : 30000;
  }

  async connect(room: string, peerId: string): Promise<void> {
    if (!room || !peerId) {
      throw new Error('[SignalingClient] Room and peer IDs are required');
    }

    const current = this.connection;
    if (current?.room === room && current.peerId === peerId) {
      return current.joined;
    }

    this.cancelReconnect();
    this.lastSession = null;
    this.reconnectAttempts = 0;
    return this.open(room, peerId);
  }

  private async open(room: string, peerId: string): Promise<void> {
    const current = this.connection;
    const reuseSocket = this.isConnected && current?.peerId === peerId;
    if (!reuseSocket) this.close(new Error('[SignalingClient] Connection canceled'));
    const socket = reuseSocket ? current.socket : new WebSocket(buildSocketUrl(this.url, this.authToken));
    let finish!: Connection['finish'];
    const joined = new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.close(new Error(`[SignalingClient] Room join timed out after ${this.connectTimeoutMs}ms`));
      }, this.connectTimeoutMs);
      finish = (error) => {
        clearTimeout(timer);
        if (error) reject(error);
        else resolve();
      };
    });
    const connection: Connection = { socket, room, peerId, ready: false, joined, finish };
    this.connection = connection;

    const sendJoin = () => {
      if (this.connection !== connection) return;
      try {
        socket.send(JSON.stringify({ type: 'join', room, from: peerId }));
      } catch (cause) {
        this.close(new Error('[SignalingClient] Failed to send room join', { cause }));
      }
    };
    socket.onopen = sendJoin;
    socket.onmessage = ({ data }) => {
      if (this.connection !== connection || typeof data !== 'string') return;
      let msg: SignalingMessagePayload;
      try {
        msg = JSON.parse(data);
      } catch {
        return;
      }
      if (!msg || typeof msg.type !== 'string') return;

      if (!connection.ready) {
        if (msg.type === 'error') {
          this.close(new Error(msg.error || '[SignalingClient] Room join failed'));
          return;
        }
        if (msg.type !== 'room-peers' || !Array.isArray(msg.peers)) return;
        if (msg.room !== undefined && msg.room !== room) return;
        if (msg.id !== undefined && msg.id !== peerId) {
          this.close(new Error('[SignalingClient] Room acknowledgment did not match the request'));
          return;
        }
        connection.ready = true;
        this.reconnectAttempts = 0;
        this.lastSession = { room, peerId };
        connection.finish();
      }
      // The initial server-generated ID predates room admission.
      if (msg.type === 'self-id') return;
      for (const handler of Array.from(this.messageHandlers)) {
        try {
          handler(msg);
        } catch (err) {
          console.error('[SignalingClient] Error in message handler:', err);
        }
      }
    };
    socket.onerror = () => {
      if (this.connection === connection) this.close(new Error('[SignalingClient] WebSocket error'), true);
    };
    socket.onclose = () => {
      if (this.connection === connection) this.close(new Error('[SignalingClient] WebSocket closed'), true);
    };
    if (reuseSocket) sendJoin();
    return joined;
  }

  private cancelReconnect(): void {
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private scheduleReconnect(): void {
    if (!this.autoReconnect || !this.lastSession) return;
    if (this.reconnectAttempts >= this.maxReconnectAttempts) {
      for (const handler of Array.from(this.closeHandlers)) {
        try {
          handler();
        } catch (err) {
          console.error('[SignalingClient] Error in close handler:', err);
        }
      }
      return;
    }

    const attempt = ++this.reconnectAttempts;
    const expDelay = Math.min(
      this.reconnectBaseDelayMs * 2 ** (attempt - 1),
      this.reconnectMaxDelayMs
    );
    const jitter = expDelay * (0.2 * Math.random());
    const delayMs = Math.min(Math.round(expDelay + jitter), this.reconnectMaxDelayMs);
    const session = this.lastSession;

    this.reconnectTimer = setTimeout(async () => {
      this.reconnectTimer = null;
      if (this.lastSession !== session) return;
      try {
        await this.open(session.room, session.peerId);
      } catch {
        if (this.lastSession === session) this.scheduleReconnect();
        return;
      }
      if (!this.isConnected || this.connection?.room !== session.room ||
          this.connection.peerId !== session.peerId) return;
      for (const handler of Array.from(this.reconnectedHandlers)) {
        try {
          handler();
        } catch (err) {
          console.error('[SignalingClient] Error in reconnected handler:', err);
        }
      }
    }, delayMs);

    for (const handler of Array.from(this.reconnectingHandlers)) {
      try {
        handler(attempt);
      } catch (err) {
        console.error('[SignalingClient] Error in reconnecting handler:', err);
      }
    }
  }

  private close(error: Error, notify = false): void {
    const connection = this.connection;
    if (!connection) return;
    this.connection = null;
    const { socket } = connection;
    socket.onopen = socket.onmessage = socket.onerror = socket.onclose = null;
    connection.finish(error);
    try {
      socket.close();
    } catch {
      // The transport may already be closed.
    }

    if (notify && connection.ready) {
      if (this.autoReconnect && this.lastSession && this.reconnectAttempts < this.maxReconnectAttempts) {
        this.scheduleReconnect();
        return;
      }
      for (const handler of Array.from(this.closeHandlers)) {
        try {
          handler();
        } catch (err) {
          console.error('[SignalingClient] Error in close handler:', err);
        }
      }
    }
  }

  onMessage(handler: SignalingMessageHandler): () => void {
    this.messageHandlers.add(handler);
    return () => this.messageHandlers.delete(handler);
  }

  onClose(handler: () => void): () => void {
    this.closeHandlers.add(handler);
    return () => this.closeHandlers.delete(handler);
  }

  onReconnecting(handler: (attempt: number) => void): () => void {
    this.reconnectingHandlers.add(handler);
    return () => this.reconnectingHandlers.delete(handler);
  }

  onReconnected(handler: () => void): () => void {
    this.reconnectedHandlers.add(handler);
    return () => this.reconnectedHandlers.delete(handler);
  }

  send(msg: SignalingMessagePayload): boolean {
    if (!this.connection || !this.isConnected) return false;
    try {
      this.connection.socket.send(JSON.stringify(msg));
      return true;
    } catch (err) {
      console.warn('[SignalingClient] Failed to send message:', err);
      return false;
    }
  }

  sendOffer(target: string, from: string, sdp: RTCSessionDescriptionInit): boolean {
    return this.send({ type: 'offer', target, from, sdp });
  }

  sendAnswer(target: string, from: string, sdp: RTCSessionDescriptionInit): boolean {
    return this.send({ type: 'answer', target, from, sdp });
  }

  sendIceCandidate(target: string, from: string, candidate: RTCIceCandidateInit): boolean {
    return this.send({ type: 'ice-candidate', target, from, candidate });
  }

  disconnect(notifyClose: boolean = false): void {
    this.cancelReconnect();
    this.lastSession = null;
    this.reconnectAttempts = 0;
    this.close(new Error('[SignalingClient] Connection canceled'), notifyClose);
  }

  get isConnected(): boolean {
    const connection = this.connection;
    return connection !== null && connection.ready && connection.socket.readyState === WebSocket.OPEN;
  }
}
