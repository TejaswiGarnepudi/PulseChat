import { createChatServer } from './app.js';

const server = await createChatServer();

server.httpServer.listen(server.config.port, () => {
  console.log(
    `Realtime chat server listening on http://localhost:${server.config.port} (storage: ${server.storageMode})`
  );
});

async function shutdown() {
  await server.close();
  process.exit(0);
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
