import ws from 'k6/ws';
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend, Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080/api';
const WS_URL = __ENV.WS_URL || 'ws://localhost:8080/ws';

const messageLatency = new Trend('chat_message_ack_ms');
const historyLatency = new Trend('chat_history_ms');
const messagesSent = new Counter('chat_messages_sent');

export const options = {
  scenarios: {
    chat_load: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '15s', target: Number(__ENV.TARGET_VUS || 100) },
        { duration: '30s', target: Number(__ENV.TARGET_VUS || 100) },
        { duration: '10s', target: 0 },
      ],
    },
  },
  thresholds: {
    chat_message_ack_ms: ['p(95)<250'],
    chat_history_ms: ['p(95)<150'],
  },
};

function uuidv4() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    const v = c === 'x' ? r : (r & 0x3) | 0x8;
    return v.toString(16);
  });
}

export function setup() {
  const users = [];
  for (let i = 0; i < 2; i += 1) {
    const username = `loaduser_${Date.now()}_${i}`;
    const reg = http.post(
      `${BASE_URL}/register`,
      JSON.stringify({ username, password: 'password123' }),
      { headers: { 'Content-Type': 'application/json' } }
    );
    users.push(reg.json());
  }

  const convRes = http.post(
    `${BASE_URL}/conversations`,
    JSON.stringify({ recipientId: users[1].user.id }),
    {
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${users[0].token}`,
      },
    }
  );
  const conversationId = convRes.json().conversation.id;
  return { token: users[0].token, conversationId };
}

export default function (data) {
  const histRes = http.get(
    `${BASE_URL}/conversations/${data.conversationId}/messages?limit=30`,
    { headers: { Authorization: `Bearer ${data.token}` } }
  );
  historyLatency.add(histRes.timings.duration);
  check(histRes, { 'history 200': (r) => r.status === 200 });

  const url = `${WS_URL}?token=${encodeURIComponent(data.token)}`;
  const pending = {};

  ws.connect(url, {}, (socket) => {
    socket.on('open', () => {
      socket.setInterval(() => {
        const clientMsgId = uuidv4();
        pending[clientMsgId] = Date.now();
        socket.send(
          JSON.stringify({
            type: 'message.send',
            conversationId: data.conversationId,
            content: `load-msg-${clientMsgId}`,
            clientMsgId,
          })
        );
        messagesSent.add(1);
      }, 1000);
    });

    socket.on('message', (raw) => {
      const frame = JSON.parse(raw);
      if (frame.type === 'message.ack' && pending[frame.clientMsgId]) {
        messageLatency.add(Date.now() - pending[frame.clientMsgId]);
        delete pending[frame.clientMsgId];
      }
    });

    socket.setTimeout(() => {
      socket.close();
    }, 10000);
  });

  sleep(1);
}
