import { useRef, useState } from 'react';
import { loginUser, registerUser } from '../api.js';

export function AuthForm({ onAuthenticated }) {
  const [mode, setMode] = useState('login');
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [showPassword, setShowPassword] = useState(false);
  const [touched, setTouched] = useState({ username: false, password: false });
  const [errorBanner, setErrorBanner] = useState('');
  const [announcement, setAnnouncement] = useState('');
  const [submitting, setSubmitting] = useState(false);

  const usernameRef = useRef(null);
  const passwordRef = useRef(null);

  const usernameValid = /^[a-zA-Z0-9_-]{3,32}$/.test(username.trim());
  const passwordValid = password.length >= 6 && password.length <= 128;

  const showUsernameError = touched.username && !usernameValid;
  const showPasswordError = touched.password && !passwordValid;

  function switchMode(nextMode) {
    setMode(nextMode);
    setErrorBanner('');
    setAnnouncement('');
    setTouched({ username: false, password: false });
  }

  async function handleSubmit(event) {
    event.preventDefault();
    setTouched({ username: true, password: true });
    setErrorBanner('');

    if (!usernameValid) {
      setAnnouncement('Username must be 3 to 32 letters, numbers, underscores, or hyphens.');
      usernameRef.current?.focus();
      return;
    }
    if (!passwordValid) {
      setAnnouncement('Password must be at least 6 characters.');
      passwordRef.current?.focus();
      return;
    }

    setSubmitting(true);
    try {
      const fn = mode === 'login' ? loginUser : registerUser;
      const data = await fn(username.trim(), password);
      onAuthenticated(data);
    } catch (err) {
      setErrorBanner(err.message);
      setAnnouncement(err.message);
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <main className="auth-shell">
      <section className="auth-card" aria-labelledby="auth-heading">
        <div className="auth-header">
          <h1 id="auth-heading">PulseChat</h1>
          <p>Real-time messaging with WebSockets and PostgreSQL</p>
        </div>

        <div className="auth-tabs" role="tablist" aria-label="Authentication mode">
          <button
            type="button"
            role="tab"
            className="auth-tab"
            aria-selected={mode === 'login'}
            onClick={() => switchMode('login')}
          >
            Sign In
          </button>
          <button
            type="button"
            role="tab"
            className="auth-tab"
            aria-selected={mode === 'register'}
            onClick={() => switchMode('register')}
          >
            Create Account
          </button>
        </div>

        <form className="auth-form" onSubmit={handleSubmit} noValidate>
          <div className="field">
            <label htmlFor="auth-username">Username</label>
            <input
              ref={usernameRef}
              id="auth-username"
              name="username"
              type="text"
              autoComplete="username"
              spellCheck={false}
              autoCorrect="off"
              autoCapitalize="none"
              enterKeyHint="next"
              required
              minLength={3}
              maxLength={32}
              value={username}
              aria-invalid={showUsernameError ? 'true' : 'false'}
              aria-describedby={showUsernameError ? 'auth-username-error' : undefined}
              onChange={(e) => setUsername(e.target.value)}
              onBlur={() => setTouched((prev) => ({ ...prev, username: true }))}
              placeholder="e.g. alice_dev"
            />
            {showUsernameError && (
              <span id="auth-username-error" className="field-error">
                Use 3–32 characters (letters, numbers, _ or -).
              </span>
            )}
          </div>

          <div className="field">
            <label htmlFor="auth-password">Password</label>
            <div className="field-input-row">
              <input
                ref={passwordRef}
                id="auth-password"
                name="password"
                className="has-toggle"
                type={showPassword ? 'text' : 'password'}
                autoComplete={mode === 'login' ? 'current-password' : 'new-password'}
                enterKeyHint="done"
                required
                minLength={6}
                maxLength={128}
                value={password}
                aria-invalid={showPasswordError ? 'true' : 'false'}
                aria-describedby={showPasswordError ? 'auth-password-error' : undefined}
                onChange={(e) => setPassword(e.target.value)}
                onBlur={() => setTouched((prev) => ({ ...prev, password: true }))}
                placeholder="At least 6 characters"
              />
              <button
                type="button"
                className="password-toggle"
                aria-pressed={showPassword}
                onClick={() => setShowPassword((prev) => !prev)}
              >
                {showPassword ? 'Hide' : 'Show'}
              </button>
            </div>
            {showPasswordError && (
              <span id="auth-password-error" className="field-error">
                Password must be at least 6 characters.
              </span>
            )}
          </div>

          {errorBanner && (
            <div className="form-banner-error" role="alert">
              {errorBanner}
            </div>
          )}

          <button type="submit" className="btn-primary" disabled={submitting}>
            {submitting
              ? mode === 'login'
                ? 'Signing In...'
                : 'Creating Account...'
              : mode === 'login'
                ? 'Sign In'
                : 'Create Account'}
          </button>
        </form>

        <div className="visually-hidden" aria-live="polite">
          {announcement}
        </div>
      </section>
    </main>
  );
}
