const API_BASE = import.meta.env.VITE_API_URL ?? '/api';

export function getWsUrl(token) {
  if (import.meta.env.VITE_WS_URL) {
    return `${import.meta.env.VITE_WS_URL}?token=${encodeURIComponent(token)}`;
  }
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${protocol}//${window.location.host}/ws?token=${encodeURIComponent(token)}`;
}

async function request(path, { method = 'GET', token, body } = {}) {
  const headers = {};
  if (body !== undefined) {
    headers['Content-Type'] = 'application/json';
  }
  if (token) {
    headers.Authorization = `Bearer ${token}`;
  }

  const res = await fetch(`${API_BASE}${path}`, {
    method,
    headers,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });

  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    const err = new Error(data.error || `Request failed (${res.status})`);
    err.status = res.status;
    throw err;
  }
  return data;
}

export function registerUser(username, password) {
  return request('/register', { method: 'POST', body: { username, password } });
}

export function loginUser(username, password) {
  return request('/login', { method: 'POST', body: { username, password } });
}

export function fetchMe(token) {
  return request('/me', { token });
}

export function fetchUsers(token, q = '') {
  const qs = q ? `?q=${encodeURIComponent(q)}` : '';
  return request(`/users${qs}`, { token });
}

export function fetchConversations(token) {
  return request('/conversations', { token });
}

export function createConversation(token, payload) {
  return request('/conversations', { method: 'POST', token, body: payload });
}

export function fetchMessages(token, conversationId, { limit = 30, before, after } = {}) {
  const params = new URLSearchParams();
  if (after !== undefined && after !== null) {
    params.set('after', String(after));
  } else {
    if (before !== undefined && before !== null) {
      params.set('before', String(before));
    }
    params.set('limit', String(limit));
  }
  return request(`/conversations/${conversationId}/messages?${params.toString()}`, {
    token,
  });
}
