import Database from 'better-sqlite3';
import fs from 'fs';
import path from 'path';

const dbPath = process.env.DATABASE_URL || './data/signals.db';
fs.mkdirSync(path.dirname(dbPath), { recursive: true });
const db = new Database(dbPath);

// schema
db.exec(`
CREATE TABLE IF NOT EXISTS signals (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id TEXT NOT NULL,
  type TEXT NOT NULL,
  payload TEXT NOT NULL,
  idempotency_key TEXT UNIQUE,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_user_created ON signals(user_id, created_at);

CREATE TABLE IF NOT EXISTS rate_limits (
  user_id TEXT NOT NULL,
  window_start INTEGER NOT NULL,
  count INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (user_id, window_start)
);
`);

db.pragma('journal_mode = WAL');
db.pragma('busy_timeout = 3000');

// failure simulation
function maybeFail() {
  const rate = Number(process.env.DB_FAIL_RATE || 0);
  if (rate > 0 && Math.random() < rate) {
    const err = new Error('simulated_db_failure');
    err.code = 'SQLITE_BUSY';
    throw err;
  }
}

export function insertSignal(userId, type, payload, idemKey, nowMs) {
  maybeFail();
  const stmt = db.prepare(
    'INSERT INTO signals (user_id, type, payload, idempotency_key, created_at) VALUES (?,?,?,?,?)'
  );
  return stmt.run(userId, type, String(payload), idemKey || null, nowMs);
}

export function getByIdemKey(idemKey) {
  maybeFail();
  const stmt = db.prepare(
    'SELECT id, user_id as userId, type, payload, idempotency_key as idempotencyKey, created_at as createdAt FROM signals WHERE idempotency_key = ?'
  );
  return stmt.get(idemKey);
}

const RETRYABLE_CODES = new Set(['SQLITE_BUSY', 'SQLITE_LOCKED']);

function isRetryable(err) {
  if (RETRYABLE_CODES.has(err?.code)) return true;
  if (err?.message === 'simulated_db_failure') return true;
  return false;
}

export async function withRetry(fn, { retries = 4, baseMs = 20, maxMs = 500 } = {}) {
  let attempt = 0;
  while (true) {
    try {
      return fn();
    } catch (err) {
      if (!isRetryable(err) || attempt >= retries) throw err;
      const backoff = Math.min(maxMs, baseMs * 2 ** attempt);
      const jitter = Math.random() * backoff * 0.5;
      await new Promise((r) => setTimeout(r, backoff / 2 + jitter));
      attempt += 1;
    }
  }
}

const rateLimitStmt = db.prepare(`
  INSERT INTO rate_limits (user_id, window_start, count)
  VALUES (?, ?, 1)
  ON CONFLICT(user_id, window_start) DO UPDATE SET count = count + 1
  RETURNING count
`);

export function incrementRateLimit(userId, windowStart) {
  maybeFail();
  return rateLimitStmt.get(userId, windowStart).count;
}

export function listSignals(userId, limit) {
  maybeFail();
  const stmt = db.prepare(
    'SELECT id, user_id as userId, type, payload, idempotency_key as idempotencyKey, created_at as createdAt FROM signals WHERE user_id = ? ORDER BY created_at DESC LIMIT ?'
  );
  return stmt.all(userId, limit);
}