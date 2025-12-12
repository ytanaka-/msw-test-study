import { setupServer } from "msw/node";
import { ws } from "msw";
import { WebSocketClient } from "./websocket";
import { afterAll, afterEach, beforeAll, expect, test } from "vitest";

let connectionCount = 0;

const WS_URL = 'ws://localhost:8080'
const interceptor = ws.link(WS_URL)

const handlers = [
  interceptor.addEventListener("connection", ({ client }) => {
    connectionCount += 1;
    console.log(`connection: ${connectionCount} 回目`);

    // --- 1 回目は強制 close ---
    if (connectionCount === 1) {
      console.log("1 回目は強制 close");
      client.close(4500, "forced-close");
      return;
    }

    // --- 2 回目以降は正常にメッセージを処理 ---
    client.addEventListener("message", (event) => {
      console.log("message event received");
      const text = String(event.data);
      console.log("received:", text);

      if (text === "disconnect") {
        client.close(4000, "client requested disconnect");
        return;
      }

      // echo を返す
      client.send(`echo: ${text}`);
    });
  }),
];

const server = setupServer(...handlers)

beforeAll(() => {
  server.listen();
});

afterEach(() => {
  server.resetHandlers();
  connectionCount = 0;
});

afterAll(() => {
  server.close();
});

test("1 回目の接続失敗後に WebSocketClient が再接続してメッセージを送受信できる", async () => {
  const client = new WebSocketClient(WS_URL, {
    retry: {
      maxRetries: 3,
      delayMs: 0, // テストなのでディレイは 0
    },
  });

  await expect(client.send('first')).rejects.toThrow();

  // 自動再接続する時間をほんの少し与える（setTimeout 0 で十分なことが多い）
  await new Promise((r) => setTimeout(r, 10));

  // 🟢 2 回目の send は、再接続後なので echo が返ってくることを期待
  await expect(client.send('second')).resolves.toBe('echo: second');

  client.close();
});

test("1 回目は通常送信後にサーバーが close しても自動再接続して再送信できる", async () => {
  // このテスト専用の WebSocket 振る舞いに差し替え
  server.resetHandlers(
    interceptor.addEventListener("connection", ({ client }) => {
      connectionCount += 1;
      console.log(`connection: ${connectionCount} 回目`);

      let messageCount = 0;

      client.addEventListener("message", (event) => {
        messageCount += 1;
        if (messageCount === 2) {
          console.log("2 回目のメッセージで接続切れ");
          client.close(4001, "close-after-first-message");
        }
        const text = String(event.data);
        console.log("received:", text);

        client.send(`echo: ${text}`);
      });
    })
  );

  const client = new WebSocketClient(WS_URL, {
    retry: {
      maxRetries: 3,
      delayMs: 0,
    },
  });

  // 🟢 1 回目の send は普通に echo が返る
  await expect(client.send("first")).resolves.toBe("echo: first");

  await expect(client.send("second")).rejects.toThrow();

  // ↑のレスポンスを返した直後にサーバー側が close 済みなので、
  // WebSocketClient 側では自動リトライによる再接続が走る想定

  // （念のため、再接続の tick を少し待つ）
  await new Promise((r) => setTimeout(r, 10));

  // 🟢 2 回目の send は「再接続後」のソケットで echo が返る
  await expect(client.send("third")).resolves.toBe("echo: third");

  client.close();
});