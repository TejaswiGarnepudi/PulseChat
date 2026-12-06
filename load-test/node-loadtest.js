/**
 * Zero-dependency Node 22+/24+ WebSocket & History load-test script.
 * Usage:
 *   node load-test/node-loadtest.js --url http://localhost:3000 --connections 50 --messages 5
 */
import crypto from 'node:crypto';

function parseArgs(argv) {
  const opts = {
    url: 'http://127.0.0.1:3000',
    connections: 50,
    messages: 4,
  };
  for (let i = 0; i < argv.length; i += 1) {
    if (argv[i] === '--url' && argv[i + 1]) opts.url = argv[++i];
    if (argv[i] === '--connections' && argv[i + 1]) opts.connections = Number(argv[++i]);
    if (argv[i] === '--messages' && argv[i + 1]) opts.messages = Number(argv[++i]);
  }
  return opts;
}

function percentile(sorted, p) {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[idx];
}

async function register(baseUrl, username) {
  const res = await fetch(`${baseUrl}/register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ username, password: 'password123' }),
  });
  if (!res.ok) {
    throw new Error(`Register failed (${res.status}): ${await res.text()}`);
  }
  return res.json();
}

async function run() {
  const opts = parseArgs(process.argv.slice(2));
  const wsBase = opts.url.replace(/^http/, 'ws');
  const tag = Date.now();

  console.log(
    `Running load test against ${opts.url} (${opts.connections} WS connections, ${opts.messages} msgs/conn)...`
  );

  // Create sender accounts + 1 recipient
  const recipient = await register(opts.url, `lt_recv_${tag}`);
  const senders = [];
  for (let i = 0; i < opts.connections; i += 1) {
    const user = await register(opts.url, `lt_u_${tag}_${i}`);
    const convRes = await fetch(`${opts.url}/conversations`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${user.token}`,
      },
      body: JSON.stringify({ recipientId: recipient.user.id }),
    });
    const { conversation } = await convRes.json();
    senders.push({ ...user, conversationId: conversation.id });
  }

  const ackLatencies = [];
  const historyLatencies = [];
  let rateLimited = 0;
  let failed = 0;

  // Measure history fetch latency
  for (const s of senders) {
    const t0 = performance.now();
    const res = await fetch(`${opts.url}/conversations/${s.conversationId}/messages?limit=30`, {
      headers: { Authorization: `Bearer ${s.token}` },
    });
    historyLatencies.push(performance.now() - t0);
    if (!res.ok) failed += 1;
  }

  // Open N WebSocket connections and send messages
  const startWall = performance.now();
  await Promise.all(
    senders.map(
      (s) =>
        new Promise((resolve) => {
          const ws = new WebSocket(`${wsBase}?token=${encodeURIComponent(s.token)}`);
          const sentAt = new Map();
          let acked = 0;

          const finishTimer = setTimeout(() => {
            ws.close();
            resolve();
          }, 15000);

          ws.addEventListener('open', () => {
            for (let m = 0; m < opts.messages; m += 1) {
              const clientMsgId = crypto.randomUUID();
              sentAt.set(clientMsgId, performance.now());
              ws.send(
                JSON.stringify({
                  type: 'message.send',
                  conversationId: s.conversationId,
                  content: `load-msg-${m}`,
                  clientMsgId,
                })
              );
            }
          });

          ws.addEventListener('message', (evt) => {
            const frame = JSON.parse(String(evt.data));
            if (frame.type === 'message.ack' && sentAt.has(frame.clientMsgId)) {
              ackLatencies.push(performance.now() - sentAt.get(frame.clientMsgId));
              sentAt.delete(frame.clientMsgId);
              acked += 1;
            } else if (frame.type === 'error' && frame.code === 'RATE_LIMITED') {
              rateLimited += 1;
              acked += 1;
            }
            if (acked >= opts.messages) {
              clearTimeout(finishTimer);
              ws.close();
              resolve();
            }
          });

          ws.addEventListener('error', () => {
            failed += 1;
            clearTimeout(finishTimer);
            resolve();
          });
        })
    )
  );
  const totalSec = (performance.now() - startWall) / 1000;

  ackLatencies.sort((a, b) => a - b);
  historyLatencies.sort((a, b) => a - b);

  console.log('\n--- Load Test Results ---');
  console.log(`Connections:        ${opts.connections}`);
  console.log(`Acked messages:     ${ackLatencies.length}`);
  console.log(`Rate limited:       ${rateLimited}`);
  console.log(`Failed requests:    ${failed}`);
  console.log(`Throughput:         ${(ackLatencies.length / totalSec).toFixed(1)} msg/s`);
  console.log(`WS Ack p50:         ${percentile(ackLatencies, 50).toFixed(2)} ms`);
  console.log(`WS Ack p95:         ${percentile(ackLatencies, 95).toFixed(2)} ms`);
  console.log(`WS Ack p99:         ${percentile(ackLatencies, 99).toFixed(2)} ms`);
  console.log(`History Fetch p95:  ${percentile(historyLatencies, 95).toFixed(2)} ms`);
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
