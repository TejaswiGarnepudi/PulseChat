import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  createConversation,
  fetchConversations,
  fetchMe,
  fetchMessages,
  fetchUsers,
  getWsUrl,
} from './api.js';
import { AuthForm } from './components/AuthForm.jsx';

const TOKEN_KEY = 'pulsechat_token';
const HEARTBEAT_INTERVAL_MS = 15000;
const BASE_RECONNECT_MS = 1000;
const MAX_RECONNECT_MS = 30000;

function formatTime(isoString) {
  if (!isoString) return '';
  const d = new Date(isoString);
  if (Number.isNaN(d.getTime())) return '';
  return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}

function formatLastSeen(lastSeenIso) {
  if (!lastSeenIso) return 'Offline';
  const date = new Date(lastSeenIso);
  if (Number.isNaN(date.getTime())) return 'Offline';
  const diffSec = Math.round((Date.now() - date.getTime()) / 1000);
  if (diffSec < 60) return 'Last seen just now';
  const rtf = new Intl.RelativeTimeFormat(undefined, { numeric: 'auto' });
  if (diffSec < 3600) {
    return `Last seen ${rtf.format(-Math.floor(diffSec / 60), 'minute')}`;
  }
  if (diffSec < 86400) {
    return `Last seen ${rtf.format(-Math.floor(diffSec / 3600), 'hour')}`;
  }
  return `Last seen ${date.toLocaleDateString()} ${formatTime(lastSeenIso)}`;
}

function makeUuid() {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID();
  }
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    const v = c === 'x' ? r : (r & 0x3) | 0x8;
    return v.toString(16);
  });
}

function mergeMessages(existing, incoming) {
  const byKey = new Map();
  for (const m of existing) {
    const key = m.clientMsgId || `id:${m.id}`;
    byKey.set(key, m);
  }
  for (const m of incoming) {
    const key = m.clientMsgId || `id:${m.id}`;
    const prev = byKey.get(key);
    byKey.set(key, prev ? { ...prev, ...m, status: 'sent' } : { ...m, status: 'sent' });
  }
  const merged = Array.from(byKey.values());
  merged.sort((a, b) => {
    if (a.id && b.id) return a.id - b.id;
    if (a.id && !b.id) return -1;
    if (!a.id && b.id) return 1;
    return new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime();
  });
  return merged;
}

function MessageTicks({ status }) {
  if (status === 'failed') {
    return (
      <span className="tick-icon" role="img" aria-label="Failed" title="Failed to send">
        !
      </span>
    );
  }

  if (status === 'queued' || status === 'sending') {
    return (
      <span className="tick-icon" role="img" aria-label="Sending" title="Queued">
        ...
      </span>
    );
  }

  if (status === 'sent') {
    return (
      <span className="tick-icon" role="img" aria-label="Sent" title="Sent">
        <svg width="14" height="14" viewBox="0 0 16 16" fill="none" aria-hidden="true">
          <path
            d="M3.5 8.5L6.5 11.5L12.5 4.5"
            stroke="currentColor"
            strokeWidth="1.7"
            strokeLinecap="round"
            strokeLinejoin="round"
          />
        </svg>
      </span>
    );
  }

  const isRead = status === 'read';
  const label = isRead ? 'Read' : 'Delivered';
  return (
    <span
      className={`tick-icon ${isRead ? 'read' : ''}`}
      role="img"
      aria-label={label}
      title={label}
    >
      <svg width="17" height="14" viewBox="0 0 20 16" fill="none" aria-hidden="true">
        <path
          d="M2 8.5L5 11.5L11 4.5"
          stroke="currentColor"
          strokeWidth="1.7"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
        <path
          d="M7.5 8.5L10.5 11.5L16.5 4.5"
          stroke="currentColor"
          strokeWidth="1.7"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
      </svg>
    </span>
  );
}

export default function App() {
  const [token, setToken] = useState(() => localStorage.getItem(TOKEN_KEY) || '');
  const [user, setUser] = useState(null);
  const [authChecking, setAuthChecking] = useState(Boolean(localStorage.getItem(TOKEN_KEY)));

  const [wsState, setWsState] = useState('disconnected');
  const [instanceId, setInstanceId] = useState('');
  const [conversations, setConversations] = useState([]);
  const [directoryUsers, setDirectoryUsers] = useState([]);
  const [activeConvId, setActiveConvId] = useState(null);
  const [messagesByConv, setMessagesByConv] = useState({});
  const [hasMoreByConv, setHasMoreByConv] = useState({});
  const [loadingOlderByConv, setLoadingOlderByConv] = useState({});
  const [newChatUsername, setNewChatUsername] = useState('');
  const [chatError, setChatError] = useState('');
  const [draft, setDraft] = useState('');
  const [mobileView, setMobileView] = useState('list');

  const wsRef = useRef(null);
  const activeConvIdRef = useRef(activeConvId);
  const messagesByConvRef = useRef(messagesByConv);
  const pendingQueueRef = useRef([]);
  const lastSentReadRef = useRef(new Map());
  const scrollerRef = useRef(null);
  const bottomRef = useRef(null);
  const composerFormRef = useRef(null);
  const loadingOlderRef = useRef(false);

  useEffect(() => {
    activeConvIdRef.current = activeConvId;
  }, [activeConvId]);

  useEffect(() => {
    messagesByConvRef.current = messagesByConv;
  }, [messagesByConv]);

  const activeConversation = useMemo(
    () => conversations.find((c) => c.id === activeConvId) ?? null,
    [conversations, activeConvId]
  );

  const activeMessages = useMemo(
    () => (activeConvId ? messagesByConv[activeConvId] ?? [] : []),
    [messagesByConv, activeConvId]
  );

  const activeHasMore = activeConvId ? Boolean(hasMoreByConv[activeConvId]) : false;
  const activeLoadingOlder = activeConvId ? Boolean(loadingOlderByConv[activeConvId]) : false;

  const availableDirectoryUsers = useMemo(() => {
    const existingPeerIds = new Set(
      conversations.map((c) => c.peer?.id).filter(Boolean)
    );
    return directoryUsers.filter((u) => !existingPeerIds.has(u.id));
  }, [directoryUsers, conversations]);

  const scrollToBottom = useCallback((behavior = 'smooth') => {
    bottomRef.current?.scrollIntoView({ behavior, block: 'end' });
  }, []);

  const loadSidebarData = useCallback(async (authToken) => {
    const [convData, usersData] = await Promise.all([
      fetchConversations(authToken),
      fetchUsers(authToken),
    ]);
    setConversations(convData.conversations);
    setDirectoryUsers(usersData.users);
    if (!activeConvIdRef.current && convData.conversations.length > 0) {
      setActiveConvId(convData.conversations[0].id);
    }
  }, []);

  const sendReadReceipt = useCallback((conversationId, messages) => {
    if (!conversationId || document.visibilityState !== 'visible') return;
    const ws = wsRef.current;
    if (!ws || ws.readyState !== WebSocket.OPEN) return;

    const latestId = messages.reduce((max, m) => (m.id && m.id > max ? m.id : max), 0);
    if (!latestId) return;

    const prevSent = lastSentReadRef.current.get(conversationId) ?? 0;
    if (latestId <= prevSent) return;

    lastSentReadRef.current.set(conversationId, latestId);
    ws.send(
      JSON.stringify({
        type: 'message.read',
        conversationId,
        messageId: latestId,
      })
    );
  }, []);

  const loadOlderMessages = useCallback(async () => {
    if (!token || !activeConvId || loadingOlderRef.current) return;
    if (!hasMoreByConv[activeConvId]) return;

    const current = messagesByConvRef.current[activeConvId] ?? [];
    const oldestId = current.find((m) => m.id)?.id;
    if (!oldestId) return;

    loadingOlderRef.current = true;
    setLoadingOlderByConv((prev) => ({ ...prev, [activeConvId]: true }));

    const scroller = scrollerRef.current;
    const prevHeight = scroller ? scroller.scrollHeight : 0;
    const prevTop = scroller ? scroller.scrollTop : 0;

    try {
      const data = await fetchMessages(token, activeConvId, {
        before: oldestId,
        limit: 30,
      });

      setMessagesByConv((prev) => ({
        ...prev,
        [activeConvId]: mergeMessages(data.messages, prev[activeConvId] ?? []),
      }));
      setHasMoreByConv((prev) => ({
        ...prev,
        [activeConvId]: Boolean(data.hasMore),
      }));

      requestAnimationFrame(() => {
        if (scrollerRef.current) {
          const newHeight = scrollerRef.current.scrollHeight;
          scrollerRef.current.scrollTop = prevTop + (newHeight - prevHeight);
        }
      });
    } catch (err) {
      setChatError(err.message);
    } finally {
      loadingOlderRef.current = false;
      setLoadingOlderByConv((prev) => ({ ...prev, [activeConvId]: false }));
    }
  }, [token, activeConvId, hasMoreByConv]);

  // Validate stored token on load
  useEffect(() => {
    if (!token) {
      setAuthChecking(false);
      return;
    }

    let cancelled = false;
    (async () => {
      try {
        const { user: me } = await fetchMe(token);
        if (cancelled) return;
        setUser(me);
        await loadSidebarData(token);
      } catch {
        if (cancelled) return;
        localStorage.removeItem(TOKEN_KEY);
        setToken('');
        setUser(null);
      } finally {
        if (!cancelled) setAuthChecking(false);
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [token, loadSidebarData]);

  // Load initial messages when active conversation changes
  useEffect(() => {
    if (!token || !activeConvId) return;
    let cancelled = false;

    (async () => {
      try {
        const data = await fetchMessages(token, activeConvId, { limit: 30 });
        if (cancelled) return;
        setMessagesByConv((prev) => ({
          ...prev,
          [activeConvId]: mergeMessages(prev[activeConvId] ?? [], data.messages),
        }));
        setHasMoreByConv((prev) => ({
          ...prev,
          [activeConvId]: Boolean(data.hasMore),
        }));
        requestAnimationFrame(() => scrollToBottom('instant'));
      } catch (err) {
        if (!cancelled) setChatError(err.message);
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [token, activeConvId, scrollToBottom]);

  // Send read receipt when viewing active conversation or when tab becomes visible
  useEffect(() => {
    if (!activeConvId || wsState !== 'connected') return;
    sendReadReceipt(activeConvId, activeMessages);

    const onVisibility = () => {
      if (document.visibilityState === 'visible') {
        sendReadReceipt(activeConvId, messagesByConvRef.current[activeConvId] ?? []);
      }
    };
    document.addEventListener('visibilitychange', onVisibility);
    return () => document.removeEventListener('visibilitychange', onVisibility);
  }, [activeConvId, activeMessages, wsState, sendReadReceipt]);

  // WebSocket lifecycle with heartbeat + exponential backoff + sync on reconnect
  useEffect(() => {
    if (!token || !user) return;

    let disposed = false;
    let reconnectAttempt = 0;
    let reconnectTimer = null;
    let heartbeatTimer = null;
    let hasConnectedOnce = false;

    async function syncAfterReconnect() {
      try {
        await loadSidebarData(token);
        const loadedConvIds = Object.keys(messagesByConvRef.current).map(Number);
        for (const convId of loadedConvIds) {
          const existing = messagesByConvRef.current[convId] ?? [];
          const maxId = existing.reduce((max, m) => (m.id && m.id > max ? m.id : max), 0);
          const data = await fetchMessages(
            token,
            convId,
            maxId > 0 ? { after: maxId } : { limit: 30 }
          );
          if (disposed) return;
          if (data.messages.length > 0) {
            setMessagesByConv((prev) => ({
              ...prev,
              [convId]: mergeMessages(prev[convId] ?? [], data.messages),
            }));
          }
        }
      } catch {
        // Retry on next reconnect or view change
      }
    }

    function flushPendingQueue(ws) {
      if (pendingQueueRef.current.length === 0 || ws.readyState !== WebSocket.OPEN) return;
      for (const item of pendingQueueRef.current) {
        ws.send(
          JSON.stringify({
            type: 'message.send',
            conversationId: item.conversationId,
            content: item.content,
            clientMsgId: item.clientMsgId,
          })
        );
      }
    }

    function connect() {
      if (disposed) return;
      setWsState(hasConnectedOnce ? 'reconnecting' : 'connecting');

      const ws = new WebSocket(getWsUrl(token));
      wsRef.current = ws;

      ws.onopen = () => {
        if (disposed) {
          ws.close();
          return;
        }
        const wasReconnect = hasConnectedOnce;
        hasConnectedOnce = true;
        reconnectAttempt = 0;
        setWsState('connected');

        flushPendingQueue(ws);
        if (wasReconnect) {
          syncAfterReconnect();
        }

        clearInterval(heartbeatTimer);
        heartbeatTimer = setInterval(() => {
          if (ws.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify({ type: 'heartbeat' }));
          }
        }, HEARTBEAT_INTERVAL_MS);
      };

      ws.onclose = () => {
        clearInterval(heartbeatTimer);
        if (wsRef.current === ws) {
          wsRef.current = null;
        }
        if (disposed) {
          setWsState('disconnected');
          return;
        }
        setWsState('reconnecting');
        const backoff = Math.min(
          BASE_RECONNECT_MS * 2 ** reconnectAttempt,
          MAX_RECONNECT_MS
        );
        const jitter = Math.floor(Math.random() * 500);
        reconnectAttempt += 1;
        reconnectTimer = setTimeout(connect, backoff + jitter);
      };

      ws.onmessage = (event) => {
        let frame;
        try {
          frame = JSON.parse(event.data);
        } catch {
          return;
        }

        if (frame.type === 'connection.ready') {
          setInstanceId(frame.instanceId || '');
        } else if (frame.type === 'message.queued') {
          pendingQueueRef.current = pendingQueueRef.current.filter(
            (item) => item.clientMsgId !== frame.clientMsgId
          );
        } else if (frame.type === 'message.ack' || frame.type === 'message.new') {
          const msg = frame.message;
          if (!msg) return;

          if (frame.type === 'message.ack') {
            pendingQueueRef.current = pendingQueueRef.current.filter(
              (item) => item.clientMsgId !== msg.clientMsgId
            );
          }

          setMessagesByConv((prev) => ({
            ...prev,
            [msg.conversationId]: mergeMessages(prev[msg.conversationId] ?? [], [msg]),
          }));

          setConversations((prev) => {
            const exists = prev.some((c) => c.id === msg.conversationId);
            if (!exists) {
              loadSidebarData(token).catch(() => {});
              return prev;
            }
            const isViewing =
              msg.conversationId === activeConvIdRef.current &&
              document.visibilityState === 'visible';
            const updated = prev.map((c) => {
              if (c.id !== msg.conversationId) return c;
              const incrementUnread =
                frame.type === 'message.new' &&
                msg.senderId !== user.id &&
                !isViewing &&
                msg.id > (c.lastReadMessageId ?? 0);
              return {
                ...c,
                lastMessage: msg,
                unreadCount: incrementUnread ? (c.unreadCount ?? 0) + 1 : c.unreadCount,
              };
            });
            updated.sort((a, b) => {
              const aT = new Date(a.lastMessage?.createdAt ?? a.createdAt).getTime();
              const bT = new Date(b.lastMessage?.createdAt ?? b.createdAt).getTime();
              return bT - aT;
            });
            return updated;
          });

          if (msg.conversationId === activeConvIdRef.current) {
            requestAnimationFrame(() => scrollToBottom('smooth'));
          }
        } else if (frame.type === 'presence.update') {
          setConversations((prev) =>
            prev.map((conv) =>
              conv.peer && conv.peer.id === frame.userId
                ? {
                    ...conv,
                    peer: {
                      ...conv.peer,
                      online: frame.online,
                      lastSeen: frame.lastSeen ?? conv.peer.lastSeen,
                    },
                  }
                : conv
            )
          );
          setDirectoryUsers((prev) =>
            prev.map((u) =>
              u.id === frame.userId
                ? { ...u, online: frame.online, lastSeen: frame.lastSeen ?? u.lastSeen }
                : u
            )
          );
        } else if (frame.type === 'delivery.update') {
          setConversations((prev) =>
            prev.map((conv) => {
              if (conv.id !== frame.conversationId || !conv.peer || conv.peer.id !== frame.userId) {
                return conv;
              }
              return {
                ...conv,
                peer: {
                  ...conv.peer,
                  lastDeliveredMessageId: Math.max(
                    conv.peer.lastDeliveredMessageId ?? 0,
                    frame.lastDeliveredMessageId ?? 0
                  ),
                },
              };
            })
          );
        } else if (frame.type === 'read.update') {
          setConversations((prev) =>
            prev.map((conv) => {
              if (conv.id !== frame.conversationId) return conv;
              if (frame.userId === user.id) {
                return {
                  ...conv,
                  lastReadMessageId: Math.max(
                    conv.lastReadMessageId ?? 0,
                    frame.lastReadMessageId ?? 0
                  ),
                  unreadCount: 0,
                };
              }
              if (conv.peer && conv.peer.id === frame.userId) {
                const nextRead = Math.max(
                  conv.peer.lastReadMessageId ?? 0,
                  frame.lastReadMessageId ?? 0
                );
                return {
                  ...conv,
                  peer: {
                    ...conv.peer,
                    lastReadMessageId: nextRead,
                    lastDeliveredMessageId: Math.max(
                      conv.peer.lastDeliveredMessageId ?? 0,
                      nextRead
                    ),
                  },
                };
              }
              return conv;
            })
          );
        } else if (frame.type === 'error') {
          if (frame.clientMsgId) {
            pendingQueueRef.current = pendingQueueRef.current.filter(
              (item) => item.clientMsgId !== frame.clientMsgId
            );
            setMessagesByConv((prev) => {
              const next = { ...prev };
              for (const [cid, list] of Object.entries(next)) {
                if (list.some((m) => m.clientMsgId === frame.clientMsgId)) {
                  next[cid] = list.map((m) =>
                    m.clientMsgId === frame.clientMsgId ? { ...m, status: 'failed' } : m
                  );
                }
              }
              return next;
            });
          }
          setChatError(frame.message || 'WebSocket error');
        }
      };
    }

    connect();

    return () => {
      disposed = true;
      clearTimeout(reconnectTimer);
      clearInterval(heartbeatTimer);
      wsRef.current?.close();
    };
  }, [token, user, loadSidebarData, scrollToBottom]);

  function handleAuthenticated({ token: newToken, user: newUser }) {
    localStorage.setItem(TOKEN_KEY, newToken);
    setToken(newToken);
    setUser(newUser);
    setAuthChecking(false);
    loadSidebarData(newToken).catch(() => {});
  }

  function handleLogout() {
    pendingQueueRef.current = [];
    lastSentReadRef.current.clear();
    wsRef.current?.close();
    localStorage.removeItem(TOKEN_KEY);
    setToken('');
    setUser(null);
    setConversations([]);
    setDirectoryUsers([]);
    setMessagesByConv({});
    setHasMoreByConv({});
    setActiveConvId(null);
    setInstanceId('');
    setChatError('');
  }

  async function openConversationWith(payload) {
    setChatError('');
    try {
      const { conversation } = await createConversation(token, payload);
      setConversations((prev) => {
        if (prev.some((c) => c.id === conversation.id)) return prev;
        return [conversation, ...prev];
      });
      setActiveConvId(conversation.id);
      setMobileView('chat');
      setNewChatUsername('');
    } catch (err) {
      setChatError(err.message);
    }
  }

  async function handleStartChatSubmit(event) {
    event.preventDefault();
    const target = newChatUsername.trim();
    if (!target) return;
    await openConversationWith({ username: target });
  }

  function handleComposerKeyDown(event) {
    if (event.key === 'Enter' && !event.shiftKey) {
      event.preventDefault();
      if (event.nativeEvent.isComposing || event.keyCode === 229) {
        return;
      }
      composerFormRef.current?.requestSubmit();
    }
  }

  function sendOrRetryMessage({ conversationId, content, clientMsgId }) {
    setChatError('');
    if (!pendingQueueRef.current.some((item) => item.clientMsgId === clientMsgId)) {
      pendingQueueRef.current.push({ conversationId, content, clientMsgId });
    }

    if (wsRef.current && wsRef.current.readyState === WebSocket.OPEN) {
      wsRef.current.send(
        JSON.stringify({
          type: 'message.send',
          conversationId,
          content,
          clientMsgId,
        })
      );
    }
  }

  function handleSendMessage(event) {
    event.preventDefault();
    const content = draft.trim();
    if (!content || !activeConvId) return;

    const clientMsgId = makeUuid();
    const optimisticMsg = {
      id: null,
      conversationId: activeConvId,
      senderId: user.id,
      senderUsername: user.username,
      content,
      clientMsgId,
      createdAt: new Date().toISOString(),
      status: 'queued',
    };

    setMessagesByConv((prev) => ({
      ...prev,
      [activeConvId]: [...(prev[activeConvId] ?? []), optimisticMsg],
    }));

    sendOrRetryMessage({ conversationId: activeConvId, content, clientMsgId });
    setDraft('');
    requestAnimationFrame(() => scrollToBottom('smooth'));
  }

  function handleRetryFailedMessage(msg) {
    setMessagesByConv((prev) => ({
      ...prev,
      [msg.conversationId]: (prev[msg.conversationId] ?? []).map((m) =>
        m.clientMsgId === msg.clientMsgId ? { ...m, status: 'queued' } : m
      ),
    }));
    sendOrRetryMessage({
      conversationId: msg.conversationId,
      content: msg.content,
      clientMsgId: msg.clientMsgId,
    });
  }

  function handleMessagesScroll(event) {
    if (event.currentTarget.scrollTop <= 64 && activeHasMore && !activeLoadingOlder) {
      loadOlderMessages();
    }
  }

  function getMessageStatus(msg) {
    if (msg.status === 'failed') return 'failed';
    if (!msg.id) return 'queued';
    const peerReadId = activeConversation?.peer?.lastReadMessageId ?? 0;
    const peerDeliveredId = activeConversation?.peer?.lastDeliveredMessageId ?? 0;
    if (msg.id <= peerReadId) return 'read';
    if (msg.id <= peerDeliveredId) return 'delivered';
    return 'sent';
  }

  if (authChecking) {
    return (
      <main className="auth-shell">
        <p>Loading session...</p>
      </main>
    );
  }

  if (!token || !user) {
    return <AuthForm onAuthenticated={handleAuthenticated} />;
  }

  const wsLabel =
    wsState === 'connected'
      ? 'Connected'
      : wsState === 'reconnecting'
        ? 'Reconnecting...'
        : wsState === 'connecting'
          ? 'Connecting...'
          : 'Disconnected';

  return (
    <div className="chat-shell" data-mobile-view={mobileView}>
      <aside className="sidebar" aria-label="Conversations">
        <header className="sidebar-header">
          <div className="user-identity">
            <div className="avatar" aria-hidden="true">
              {user.username.slice(0, 2)}
            </div>
            <div className="user-meta">
              <div className="user-name">{user.username}</div>
              <div className="ws-status" title={instanceId ? `Server: ${instanceId}` : undefined}>
                <span className={`status-dot ${wsState}`} />
                {wsLabel}
              </div>
            </div>
          </div>
          <button type="button" className="btn-ghost" onClick={handleLogout}>
            Sign Out
          </button>
        </header>

        <section className="new-chat-panel" aria-label="Start a conversation">
          <form className="new-chat-form" onSubmit={handleStartChatSubmit}>
            <label htmlFor="new-chat-username" className="visually-hidden">
              Start chat by username
            </label>
            <input
              id="new-chat-username"
              type="text"
              value={newChatUsername}
              onChange={(e) => setNewChatUsername(e.target.value)}
              placeholder="Username to chat with..."
              spellCheck={false}
              autoCapitalize="none"
            />
            <button type="submit" className="btn-primary">
              Chat
            </button>
          </form>
        </section>

        <div className="conversation-list">
          <div className="section-label">Conversations</div>
          {conversations.length === 0 ? (
            <p className="empty-conversations">
              No conversations yet. Pick a user below or enter a username above.
            </p>
          ) : (
            conversations.map((conv) => {
              const peerName = conv.peer?.username ?? `Chat #${conv.id}`;
              const isActive = conv.id === activeConvId;
              return (
                <button
                  key={conv.id}
                  type="button"
                  className={`conversation-item ${isActive ? 'active' : ''}`}
                  onClick={() => {
                    setActiveConvId(conv.id);
                    setMobileView('chat');
                  }}
                >
                  <div className="avatar-wrap">
                    <div className="avatar" aria-hidden="true">
                      {peerName.slice(0, 2)}
                    </div>
                    <span
                      className={`presence-dot ${conv.peer?.online ? 'online' : ''}`}
                      title={conv.peer?.online ? 'Online' : formatLastSeen(conv.peer?.lastSeen)}
                    />
                  </div>
                  <div className="conversation-body">
                    <div className="conversation-top">
                      <span className="conversation-name">{peerName}</span>
                      <span className="conversation-time">
                        {formatTime(conv.lastMessage?.createdAt)}
                      </span>
                    </div>
                    <div className="conversation-preview">
                      <span className="preview-text">
                        {conv.lastMessage?.content || 'No messages yet'}
                      </span>
                      {conv.unreadCount > 0 && (
                        <span className="unread-badge">{conv.unreadCount}</span>
                      )}
                    </div>
                  </div>
                </button>
              );
            })
          )}

          {availableDirectoryUsers.length > 0 && (
            <>
              <div className="section-label">People</div>
              <div className="directory-list">
                {availableDirectoryUsers.map((u) => (
                  <button
                    key={u.id}
                    type="button"
                    className="user-chip"
                    onClick={() => openConversationWith({ recipientId: u.id })}
                  >
                    + {u.username} {u.online ? '●' : ''}
                  </button>
                ))}
              </div>
            </>
          )}
        </div>
      </aside>

      <main className="chat-main" aria-label="Active chat">
        {wsState === 'reconnecting' && (
          <div className="reconnect-banner" role="status">
            Connection lost — reconnecting with exponential backoff...
          </div>
        )}

        {chatError && (
          <div className="error-toast" role="alert">
            <span>{chatError}</span>
            <button type="button" className="btn-ghost" onClick={() => setChatError('')}>
              Dismiss
            </button>
          </div>
        )}

        {!activeConversation ? (
          <div className="empty-state">
            <div>
              <h2>Select or start a conversation</h2>
              <p>Register a second account in another browser or window to chat in real time.</p>
            </div>
          </div>
        ) : (
          <>
            <header className="chat-header">
              <button
                type="button"
                className="btn-ghost mobile-back-btn"
                onClick={() => setMobileView('list')}
              >
                Back
              </button>
              <div className="avatar-wrap">
                <div className="avatar" aria-hidden="true">
                  {(activeConversation.peer?.username || 'CH').slice(0, 2)}
                </div>
                <span
                  className={`presence-dot ${activeConversation.peer?.online ? 'online' : ''}`}
                />
              </div>
              <div>
                <div className="chat-peer-title">
                  {activeConversation.peer?.username || `Conversation #${activeConversation.id}`}
                </div>
                <div className="chat-peer-sub">
                  {activeConversation.peer?.online
                    ? 'Online'
                    : formatLastSeen(activeConversation.peer?.lastSeen)}
                </div>
              </div>
            </header>

            <section
              ref={scrollerRef}
              className="messages-scroller"
              aria-label="Message history"
              aria-live="polite"
              onScroll={handleMessagesScroll}
            >
              {activeHasMore && (
                <div className="load-older-wrap">
                  <button
                    type="button"
                    className="btn-ghost"
                    disabled={activeLoadingOlder}
                    onClick={loadOlderMessages}
                  >
                    {activeLoadingOlder ? 'Loading older messages...' : 'Load older messages'}
                  </button>
                </div>
              )}

              {activeMessages.length === 0 ? (
                <div className="empty-state">
                  <p>No messages yet. Say hello!</p>
                </div>
              ) : (
                activeMessages.map((msg) => {
                  const mine = msg.senderId === user.id;
                  const status = mine ? getMessageStatus(msg) : null;
                  return (
                    <article
                      key={msg.id ?? msg.clientMsgId}
                      className={`message-row ${mine ? 'mine' : 'theirs'}`}
                    >
                      <div className="message-bubble">{msg.content}</div>
                      <div className="message-meta">
                        <span>{formatTime(msg.createdAt)}</span>
                        {mine && <MessageTicks status={status} />}
                        {mine && status === 'failed' && (
                          <button
                            type="button"
                            className="retry-msg-btn"
                            onClick={() => handleRetryFailedMessage(msg)}
                          >
                            Retry
                          </button>
                        )}
                      </div>
                    </article>
                  );
                })
              )}

              <div ref={bottomRef} className="scroll-bottom-target" aria-hidden="true" />

              <button
                type="button"
                className="jump-bottom-btn"
                onClick={() => scrollToBottom('smooth')}
              >
                Jump to latest
              </button>
            </section>

            <form ref={composerFormRef} className="composer-form" onSubmit={handleSendMessage}>
              <label htmlFor="message-composer" className="visually-hidden">
                Message
              </label>
              <textarea
                id="message-composer"
                className="composer-input"
                rows={1}
                value={draft}
                onChange={(e) => setDraft(e.target.value)}
                onKeyDown={handleComposerKeyDown}
                placeholder={`Message ${activeConversation.peer?.username || ''}...`}
              />
              <button
                type="submit"
                className="btn-primary"
                disabled={!draft.trim()}
              >
                Send
              </button>
            </form>
          </>
        )}
      </main>
    </div>
  );
}
