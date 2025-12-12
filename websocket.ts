export type RetryOptions = {
  /** 最大リトライ回数（デフォルト 1 回） */
  maxRetries?: number;
  /** リトライ前の待ち時間(ms)（デフォルト 0ms） */
  delayMs?: number;
};

export type WebSocketClientOptions = {
  retry?: RetryOptions;
};

/**
 * シンプルな WebSocket クライアント
 * - 自動再接続（maxRetries / delayMs）
 * - send() ごとに 1 回だけレスポンスを待つ（リクエスト/レスポンス 1 対 1 前提）
 */
export class WebSocketClient {
  private readonly url: string;
  private readonly maxRetries: number;
  private readonly retryDelayMs: number;

  private ws: WebSocket | null = null;
  private connecting: Promise<WebSocket> | null = null;

  private manuallyClosed = false;
  private retryCount = 0;

  // 「いま待っているレスポンス」
  private pendingResolve: ((value: any) => void) | null = null;
  private pendingReject: ((reason?: any) => void) | null = null;

  constructor(url: string, options?: WebSocketClientOptions) {
    this.url = url;
    this.maxRetries = options?.retry?.maxRetries ?? 1;
    this.retryDelayMs = options?.retry?.delayMs ?? 0;

    // とりあえず最初の接続を開始
    this.connect();
  }

    private connect(): Promise<WebSocket> {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      return Promise.resolve(this.ws);
    }
    if (this.connecting) {
      return this.connecting;
    }

    this.manuallyClosed = false;

    this.connecting = new Promise<WebSocket>((resolve, reject) => {
      const ws = new WebSocket(this.url);
      this.ws = ws;

      ws.addEventListener("open", () => {
        this.retryCount = 0;
        this.connecting = null;
        resolve(ws);
      });

      ws.addEventListener("message", (event) => {
        if (this.pendingResolve) {
          const resolvePending = this.pendingResolve;
          this.pendingResolve = null;
          this.pendingReject = null;
          resolvePending(event.data);
        }
      });

      ws.addEventListener("error", (ev) => {
        // error は close につながる前提だが、
        // 「接続確立前のエラー」の場合は connect() を reject しておく
        if (this.connecting) {
          this.connecting = null;
          reject(ev);
        }
        // 自動リトライ自体は close 側で実施
      });

      ws.addEventListener("close", (event) => {
        // 未解決の send() があればエラーにする
        if (this.pendingReject) {
          const rejectPending = this.pendingReject;
          this.pendingResolve = null;
          this.pendingReject = null;
          rejectPending(new Error(`WebSocket disconnected (code=${event.code})`));
        }

        this.ws = null;

        if (this.manuallyClosed) {
          // 明示的に close() された場合は自動リトライしないが、
          // まだ connect() が待たれているなら reject してあげる
          if (this.connecting) {
            this.connecting = null;
            reject(new Error("WebSocketClient was closed manually"));
          }
          return;
        }

        // ★ここが重要★
        // 接続が OPEN になる前に close された場合、
        // this.connecting が残っている = connect() の Promise が pending のまま。
        // これを reject しないと send() がいつまでも待ち続けてしまう。
        if (this.connecting) {
          this.connecting = null;
          reject(new Error(`WebSocket closed before open (code=${event.code})`));
        }

        // 自動リトライ
        console.log(`WebSocket closed (code=${event.code}), retrying...`);
        this.handleReconnect();
      });
    });

    return this.connecting;
  }

  /** リトライロジック */
  private handleReconnect() {
    if (this.retryCount >= this.maxRetries) {
      this.connecting = null;
      return;
    }

    this.retryCount += 1;
    const delay = this.retryDelayMs;

    if (delay > 0) {
      setTimeout(() => {
        this.connect();
      }, delay);
    } else {
      this.connect();
    }
  }

  /** 接続が OPEN になるまで待つ */
  private async ensureConnected(): Promise<WebSocket> {
    // すでに開いている
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      return this.ws;
    }

    const sock = await this.connect();

    if (sock.readyState !== WebSocket.OPEN) {
      throw new Error("WebSocket is not open");
    }

    return sock;
  }

  /**
   * メッセージを送り、1 回分のレスポンスを待つ
   * - 1 回に 1 つの `send()` を前提（同時に複数送らない想定）
   */
  async send(message: string): Promise<any> {
    const sock = await this.ensureConnected();

    // すでに別の pending がある場合はエラーにしておく
    if (this.pendingResolve || this.pendingReject) {
      throw new Error("Another request is already pending");
    }

    return new Promise<any>((resolve, reject) => {
      this.pendingResolve = resolve;
      this.pendingReject = reject;

      try {
        sock.send(message);
      } catch (err) {
        this.pendingResolve = null;
        this.pendingReject = null;
        reject(err);
      }
    });
  }

  /** 明示的にクライアントを閉じる（ここからは自動リトライしない） */
  close() {
    this.manuallyClosed = true;

    if (this.ws) {
      this.ws.close();
      this.ws = null;
    }

    // 進行中の接続があればキャンセル扱い
    if (this.connecting) {
      this.connecting
        .catch(() => {
          /* noop */
        })
        .finally(() => {
          this.connecting = null;
        });
    }

    // pending があれば reject
    if (this.pendingReject) {
      const rejectPending = this.pendingReject;
      this.pendingResolve = null;
      this.pendingReject = null;
      rejectPending(new Error("WebSocketClient was closed manually"));
    }
  }
}