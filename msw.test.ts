import { beforeAll, afterEach, afterAll, it, expect, describe, beforeEach } from 'vitest'
import { setupServer } from 'msw/node';
import { ws } from 'msw'
import { WebSocketClient } from './websocket';

const WS_URL = 'ws://localhost:8080'

describe('WebSocket Echo Test', () => {
  let client: WebSocketClient;
  const interceptor = ws.link(WS_URL)
  const handlers = [
    interceptor.addEventListener('connection', ({ client, server }) => {
      console.log('Client connected')
      // client(web)側からの message
      client.addEventListener('message', (event) => {
        const text = String(event.data)
        console.log('Client sent:', text)

        if (text === 'disconnect') {
          client.close(4000, 'Client requested disconnect')
          return
        }
        // 受け取ったメッセージをそのままweb側に返す
        client.send(`echo: ${text}`)
      })
    }),
  ]
  const server = setupServer(...handlers)

  beforeAll(() => {
    server.listen();
  })
  beforeEach(() => {
    client = new WebSocketClient(WS_URL);
  })
  afterEach(() => {
    client.close()
    server.resetHandlers()
  })
  afterAll(() => {
    server.close()
  })

  describe('WebSocketClient', () => {

    it('msw のモックから echo レスポンスを受け取れる', async () => {
      const reply = await client.send('hello')
      // `echo: ${event.data}` を返すようにしてます
      expect(reply).toBe('echo: hello')
    })

    it('途中でサーバに切断された場合は Error を投げる', async () => {
      const reply = await client.send('hello')
      expect(reply).toBe('echo: hello')
      // error起こしてみる
      await expect(client.send('disconnect')).rejects.toThrowError(
        Error('WebSocket disconnected (code=4000)'),
      )
    })
  });
});
