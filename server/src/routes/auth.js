import express from 'express';
import { hashPassword, signToken, verifyPassword } from '../auth.js';

const USERNAME_RE = /^[a-zA-Z0-9_-]{3,32}$/;

export function createAuthRouter({ pool, config, requireAuth }) {
  const router = express.Router();

  router.post('/register', async (req, res, next) => {
    try {
      const rawUsername = typeof req.body?.username === 'string' ? req.body.username.trim() : '';
      const password = typeof req.body?.password === 'string' ? req.body.password : '';

      if (!USERNAME_RE.test(rawUsername)) {
        return res.status(400).json({
          error: 'Username must be 3-32 characters (letters, numbers, _ or -)',
        });
      }
      if (password.length < 6 || password.length > 128) {
        return res.status(400).json({
          error: 'Password must be between 6 and 128 characters',
        });
      }

      const existing = await pool.query(
        'SELECT id FROM users WHERE LOWER(username) = LOWER($1)',
        [rawUsername]
      );
      if (existing.rows.length > 0) {
        return res.status(409).json({ error: 'Username is already taken' });
      }

      const passwordHash = await hashPassword(password);
      const inserted = await pool.query(
        'INSERT INTO users (username, password_hash) VALUES ($1, $2) RETURNING id, username, last_seen',
        [rawUsername, passwordHash]
      );

      const user = inserted.rows[0];
      const token = signToken(user, config);
      return res.status(201).json({
        token,
        user: {
          id: Number(user.id),
          username: user.username,
          lastSeen: user.last_seen,
        },
      });
    } catch (err) {
      if (err?.code === '23505') {
        return res.status(409).json({ error: 'Username is already taken' });
      }
      return next(err);
    }
  });

  router.post('/login', async (req, res, next) => {
    try {
      const rawUsername = typeof req.body?.username === 'string' ? req.body.username.trim() : '';
      const password = typeof req.body?.password === 'string' ? req.body.password : '';

      if (!rawUsername || !password) {
        return res.status(400).json({ error: 'Username and password are required' });
      }

      const result = await pool.query(
        'SELECT id, username, password_hash, last_seen FROM users WHERE LOWER(username) = LOWER($1)',
        [rawUsername]
      );
      if (result.rows.length === 0) {
        return res.status(401).json({ error: 'Invalid username or password' });
      }

      const user = result.rows[0];
      const valid = await verifyPassword(password, user.password_hash);
      if (!valid) {
        return res.status(401).json({ error: 'Invalid username or password' });
      }

      const token = signToken(user, config);
      return res.json({
        token,
        user: {
          id: Number(user.id),
          username: user.username,
          lastSeen: user.last_seen,
        },
      });
    } catch (err) {
      return next(err);
    }
  });

  router.get('/me', requireAuth, async (req, res, next) => {
    try {
      const result = await pool.query(
        'SELECT id, username, last_seen FROM users WHERE id = $1',
        [req.user.userId]
      );
      if (result.rows.length === 0) {
        return res.status(404).json({ error: 'User not found' });
      }
      const user = result.rows[0];
      return res.json({
        user: {
          id: Number(user.id),
          username: user.username,
          lastSeen: user.last_seen,
        },
      });
    } catch (err) {
      return next(err);
    }
  });

  return router;
}
