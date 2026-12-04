import { createClient, Client } from "@libsql/client";
import { Pool, type PoolClient } from "pg";
import path from "path";
import fs from "fs";

// ─────────────────────────────────────────────────────────────────────────────
// Database layer
//
// Two client flavors live behind the same libSQL-shaped surface (getDb()):
//   1. PostgreSQL (Supabase)   — active when DATABASE_URL starts with postgres.
//      The adapter translates SQLite-dialect SQL (written across the codebase)
//      to Postgres: PRAGMA no-ops, INSERT OR REPLACE/IGNORE -> ON CONFLICT
//      upserts, LIKE -> ILIKE, and `?` placeholders -> $n.
//   2. Local SQLite (libSQL)   — original fallback when no DATABASE_URL is set,
//      using the bundled parlamentum_market.db file. Unchanged behavior.
// ─────────────────────────────────────────────────────────────────────────────

// Remote database (Turso / libSQL). The Vercel Marketplace Turso integration names these TURSO_*.
const remoteDbUrl = () => process.env.DATABASE_URL || process.env.TURSO_DATABASE_URL;
const remoteDbToken = () => process.env.DATABASE_AUTH_TOKEN || process.env.TURSO_AUTH_TOKEN;

const isPostgresUrl = (url: string | undefined): boolean =>
  !!url && /^postgres(ql)?:\/\//i.test(url.trim());

// ── Postgres compat layer ────────────────────────────────────────────────────

let _pgPool: Pool | null = null;
let _pgPoolUrl: string | null = null;

function getPgPool(): Pool {
  const url = process.env.DATABASE_URL!;
  if (!_pgPool || _pgPoolUrl !== url) {
    _pgPoolUrl = url;
    _pgPool = new Pool({
      connectionString: url,
      max: 10,
      idleTimeoutMillis: 30_000,
      connectionTimeoutMillis: 15_000,
      application_name: "gug",
    });
    // Never let a stale idle connection crash the process.
    _pgPool.on("error", (err) => console.warn("pg pool idle client error:", err.message));
  }
  return _pgPool;
}

// Where "INSERT OR REPLACE" may reasonably collide. SQLite picks whichever
// unique constraint fires at runtime; Postgres needs one target per table.
// Chosen from the actual schema + call-site intent:
const CONFLICT_TARGETS: Record<string, string> = {
  settings: "key",
  company_motion_votes: "motion_id, user_id",
  companies: "id",
  portfolios: "user_id, company_id",
  orders: "id",
  candles: "company_id, time_bucket",
  announcements: "id",
};

export interface CompatResult {
  columns: string[];
  rows: Record<string, unknown>[];
  rowsAffected: number;
}

const EMPTY_RESULT: CompatResult = { columns: [], rows: [], rowsAffected: 0 };

// SQLite's implicit rowid column -> Postgres ctid (physical tuple id). Both
// are only used as ORDER BY tie-breakers on identical created_at values here.
function swapRowid(sqlText: string): string {
  // Protect quoted regions so literal strings containing "rowid" stay intact.
  const parts = sqlText.split(/('(?:[^']|'')*'|"(?:[^"]|"")*")/g);
  return parts
    .map((p, i) => (i % 2 === 1 ? p : p.replace(/\browid\b/g, "ctid")))
    .join("");
}

// Replace `?` placeholders with $1..$n, skipping quoted regions.
function bindPlaceholders(sqlText: string): string {
  let out = "";
  let n = 0;
  let inSingle = false;
  let inDouble = false;
  for (let i = 0; i < sqlText.length; i++) {
    const ch = sqlText[i];
    if (inSingle) {
      out += ch;
      if (ch === "'") {
        if (sqlText[i + 1] === "'") { out += "'"; i++; } // '' escape
        else inSingle = false;
      }
      continue;
    }
    if (inDouble) {
      out += ch;
      if (ch === '"') inDouble = false;
      continue;
    }
    if (ch === "'") { inSingle = true; out += ch; continue; }
    if (ch === '"') { inDouble = true; out += ch; continue; }
    if (ch === "?") { n += 1; out += `$${n}`; continue; }
    out += ch;
  }
  return out;
}

// ── SQLite scalar helpers Postgres lacks ─────────────────────────────────────
// Quote- and paren-aware rewrites (run before placeholder binding):
//   ROUND(expr, n)     -> ROUND((expr)::numeric, n)::double precision
//     Postgres has no round(double precision, integer) — only round(numeric,
//     integer). The numeric cast provides the overload and the outer cast
//     keeps CASE branches like `THEN ROUND(...) ELSE excluded.avg_buy_price`
//     both float8. Single-arg ROUND is untouched (round(float8) exists).
//     Without this EVERY matched trade 500s mid-fill: the trade row and the
//     seller's payout land, then the buyer's portfolio credit throws.
//   MAX(a, b[, …]) / MIN(a, b[, …]) -> GREATEST / LEAST
//     Postgres MAX/MIN are aggregates only; SQLite's 2+-arg scalar forms must
//     become GREATEST/LEAST. Single-arg aggregate calls stay untouched.
//   CAST(x AS INTEGER) -> CAST(x AS BIGINT)
//     SQLite integers are 64-bit. Without this a param compared against an
//     INTEGER cast is inferred as int4 and 13-digit epoch-millis values (the
//     watcher's once-a-minute slot claim) fail with
//     `value "..." is out of range for type integer` — silently killing the
//     watcher before its try/block sets watcher_error.
function splitTopLevelArgs(inner: string): string[] {
  const args: string[] = [];
  let cur = "";
  let depth = 0;
  let inSingle = false;
  let inDouble = false;
  for (let i = 0; i < inner.length; i++) {
    const ch = inner[i]!;
    if (inSingle) { cur += ch; if (ch === "'") { if (inner[i + 1] === "'") { cur += "'"; i++; } else inSingle = false; } continue; }
    if (inDouble) { cur += ch; if (ch === '"') inDouble = false; continue; }
    if (ch === "'") { inSingle = true; cur += ch; continue; }
    if (ch === '"') { inDouble = true; cur += ch; continue; }
    if (ch === "(") { depth++; cur += ch; continue; }
    if (ch === ")") { depth--; cur += ch; continue; }
    if (ch === "," && depth === 0) { args.push(cur); cur = ""; continue; }
    cur += ch;
  }
  args.push(cur);
  return args.map((a) => a.trim());
}

// Reads the balanced paren group whose "(" sits at openIdx. Returns the inner
// text (without the outer parens) and the index just after the matching ")".
function readBalancedParens(sqlText: string, openIdx: number): { inner: string; next: number } {
  let inner = "";
  let depth = 0;
  let inSingle = false;
  let inDouble = false;
  let i = openIdx;
  for (; i < sqlText.length; i++) {
    const ch = sqlText[i]!;
    if (inSingle) { inner += ch; if (ch === "'") { if (sqlText[i + 1] === "'") { inner += "'"; i++; } else inSingle = false; } continue; }
    if (inDouble) { inner += ch; if (ch === '"') inDouble = false; continue; }
    if (ch === "'") { inSingle = true; inner += ch; continue; }
    if (ch === '"') { inDouble = true; inner += ch; continue; }
    if (ch === "(") { depth++; if (depth === 1) continue; inner += ch; continue; }
    if (ch === ")") { depth--; if (depth === 0) return { inner, next: i + 1 }; inner += ch; continue; }
    inner += ch;
  }
  return { inner, next: i };
}

function rewriteScalarHelpers(name: string, inner: string): string {
  const args = splitTopLevelArgs(inner);
  if (name === "ROUND") {
    // Two-arg ROUND needs the numeric overload; 1-arg round(float8) exists.
    // Guard against a trailing comma producing an empty arg.
    if (args.length === 2 && args[0] && args[1]) {
      return `ROUND((${args[0]})::numeric, ${args[1]})::double precision`;
    }
    return `ROUND(${inner})`;
  }
  if (name === "MAX" || name === "MIN") {
    // Only the 2+-arg scalar form is foreign to Postgres; MAX(col)/MIN(col)
    // aggregates (1 top-level arg, incl. DISTINCT-qualified) must survive.
    if (args.length >= 2 && args.every((a) => a.length > 0)) {
      return `${name === "MAX" ? "GREATEST" : "LEAST"}(${args.join(", ")})`;
    }
    return `${name}(${inner})`;
  }
  // CAST(x AS INTEGER) -> CAST(x AS BIGINT)
  const castMatch = /^([\s\S]*?)\s+AS\s+INTEGER\b\s*$/i.exec(inner);
  if (castMatch) return `CAST(${castMatch[1]} AS BIGINT)`;
  return `CAST(${inner})`;
}

function upgradeScalarHelpers(sqlText: string): string {
  let out = "";
  let i = 0;
  let inSingle = false;
  let inDouble = false;
  while (i < sqlText.length) {
    const ch = sqlText[i]!;
    if (inSingle) {
      out += ch;
      if (ch === "'") { if (sqlText[i + 1] === "'") { out += "'"; i += 2; continue; } inSingle = false; }
      i += 1;
      continue;
    }
    if (inDouble) {
      out += ch;
      if (ch === '"') inDouble = false;
      i += 1;
      continue;
    }
    if (ch === "'") { inSingle = true; out += ch; i += 1; continue; }
    if (ch === '"') { inDouble = true; out += ch; i += 1; continue; }
    const m = /^(ROUND|MAX|MIN|CAST)\s*\(/i.exec(sqlText.slice(i));
    if (m) {
      const name = m[1]!.toUpperCase();
      const openIdx = i + m[0].length - 1;
      const { inner, next } = readBalancedParens(sqlText, openIdx);
      // Nested helpers inside the args are rewritten by the recursive call.
      out += rewriteScalarHelpers(name, upgradeScalarHelpers(inner));
      i = next;
      continue;
    }
    out += ch;
    i += 1;
  }
  return out;
}

// SQLite -> PostgreSQL statement translation (single statement in, single out).
export function translateSqliteToPostgres(sqlText: string): string | null {
  let s = sqlText.trim();

  // initDb() fires a few PRAGMAs; they don't exist in Postgres -> no-op.
  if (/^PRAGMA\b/i.test(s)) return null;

  // LIKE is case-sensitive in Postgres; SQLite's is case-insensitive. ILIKE restores intent.
  s = s.replace(/\bLIKE\b/g, "ILIKE");

  // SQLite implicit rowid -> Postgres ctid (tie-breaker only, see swapRowid).
  s = swapRowid(s);

  // Scalar-helper dialect fixes (ROUND/MAX/MIN/CAST) — see block above.
  s = upgradeScalarHelpers(s);

  const stripTrailingSemi = () => {
    if (/;\s*$/.test(s)) s = s.replace(/;\s*$/, "");
  };

  const isReplace = /^INSERT\s+OR\s+REPLACE\s+INTO/i.test(s);
  const isIgnore = /^INSERT\s+OR\s+IGNORE\s+INTO/i.test(s);

  if (isReplace || isIgnore) {
    s = s.replace(/^INSERT\s+OR\s+(?:REPLACE|IGNORE)\s+INTO/i, "INSERT INTO");
    stripTrailingSemi();
    if (isReplace) {
      const m = /^INSERT\s+INTO\s+"?([A-Za-z_0-9]+)"?\s*\(([^)]+)\)/i.exec(s);
      const table = m?.[1]?.toLowerCase();
      if (m) {
        const cols = m[2]
          .split(",")
          .map((c) => c.trim().replace(/^"|"$/g, ""))
          .filter(Boolean);
        const target = CONFLICT_TARGETS[table ?? ""] ?? "id";
        const sets = cols.map((c) => `${c} = EXCLUDED.${c}`).join(", ");
        s += ` ON CONFLICT (${target}) DO UPDATE SET ${sets}`;
      }
      s += ";";
    } else {
      s += " ON CONFLICT DO NOTHING;";
    }
  }

  return bindPlaceholders(s);
}

class PgCompatClient {
  async execute(stmt: string | { sql: string; args?: unknown[] }): Promise<CompatResult> {
    const sqlRaw = typeof stmt === "string" ? stmt : (stmt?.sql ?? "");
    const args = (typeof stmt === "object" && stmt !== null ? stmt.args : undefined) ?? [];
    const translated = translateSqliteToPostgres(sqlRaw);
    if (translated === null) return EMPTY_RESULT; // PRAGMA etc.

    // libSQL accepts booleans for INTEGER columns; Postgres needs 1/0.
    const safeArgs = args.map((a) => (typeof a === "boolean" ? (a ? 1 : 0) : a === undefined ? null : a));

    const res = await getPgPool().query(translated, safeArgs as unknown[]);
    const isSelect = /^SELECT\b/i.test(translated) || /^WITH\b/i.test(translated) ||
      /^\(?SELECT\b/i.test(translated) || /\bRETURNING\b/i.test(translated);
    return {
      columns: res.fields.map((f) => f.name),
      rows: res.rows as Record<string, unknown>[],
      rowsAffected: isSelect ? 0 : res.rowCount ?? 0,
    };
  }

  // libSQL batch: all statements, in order, on one connection. Transactional
  // by choice — watcher deposits rely on cross-statement EXISTS guards.
  async batch(statements: Array<string | { sql: string; args?: unknown[] }>): Promise<CompatResult[]> {
    if (statements.length === 0) return [];
    const client: PoolClient = await getPgPool().connect();
    try {
      await client.query("BEGIN");
      const results: CompatResult[] = [];
      for (const stmt of statements) {
        const sqlRaw = typeof stmt === "string" ? stmt : (stmt?.sql ?? "");
        const args = (typeof stmt === "object" && stmt !== null ? stmt.args : undefined) ?? [];
        const translated = translateSqliteToPostgres(sqlRaw);
        if (translated === null) { results.push(EMPTY_RESULT); continue; }
        const safeArgs = args.map((a) => (typeof a === "boolean" ? (a ? 1 : 0) : a === undefined ? null : a));
        const res = await client.query(translated, safeArgs as unknown[]);
        const isSelect = /^SELECT\b/i.test(translated) || /^WITH\b/i.test(translated) ||
          /^\(?SELECT\b/i.test(translated) || /\bRETURNING\b/i.test(translated);
        results.push({
          columns: res.fields.map((f) => f.name),
          rows: res.rows as Record<string, unknown>[],
          rowsAffected: isSelect ? 0 : res.rowCount ?? 0,
        });
      }
      await client.query("COMMIT");
      return results;
    } catch (e) {
      try { await client.query("ROLLBACK"); } catch {}
      throw e;
    } finally {
      client.release();
    }
  }
}

// ── Remote libSQL (legacy Turso path, kept for local SQLite fallback) ────────

let clientInstance: Client | null = null;
let lastBlobSyncedAt = 0;
let lastBlobCheckAt = 0;
let isSyncing = false;
let persistTimer: NodeJS.Timeout | null = null;

export function getDbPath(): string {
  if (process.env.VERCEL) {
    return "/tmp/parlamentum_market.db";
  }
  return path.resolve(process.cwd(), "parlamentum_market.db");
}

export async function syncDbFromBlob(_force = false): Promise<void> {
  // No-op: Database is managed remotely via Turso or locally via SQLite. Vercel Blob sync is disabled.
}

export async function persistDbToBlob(): Promise<{ success: boolean; error?: string }> {
  // No-op
  return { success: true };
}

export function scheduleBlobPersist(): void {
  // No-op
}

export function getDb(): Client {
  // Returns a libSQL-typed client. When DATABASE_URL is a postgres:// URL the
  // instance is actually PgCompatClient, cast to Client as an intentional
  // compat-shim: the shapes the app uses (execute/batch with {sql, args},
  // result.rows, result.rowsAffected, result.columns) are structurally
  // identical, while the engine underneath is Postgres.
  if (!clientInstance) {
    if (isPostgresUrl(process.env.DATABASE_URL)) {
      clientInstance = new PgCompatClient() as unknown as Client;
      return clientInstance;
    }

    const databaseUrl = remoteDbUrl();
    const authToken = remoteDbToken();

    if (databaseUrl && !isPostgresUrl(databaseUrl)) {
      clientInstance = createClient({
        url: databaseUrl.startsWith("libsql://") ? databaseUrl.replace("libsql://", "https://") : databaseUrl,
        authToken: authToken,
      });
    } else {
      const dbPath = getDbPath();
      const repoDbPath = path.resolve(process.cwd(), "parlamentum_market.db");
      if (process.env.VERCEL && fs.existsSync(repoDbPath)) {
        try {
          let shouldCopy = !fs.existsSync(dbPath);
          if (!shouldCopy) {
            const repoStat = fs.statSync(repoDbPath);
            const dbStat = fs.statSync(dbPath);
            if (repoStat.mtimeMs > dbStat.mtimeMs) {
              shouldCopy = true;
            }
          }
          if (shouldCopy) {
            fs.copyFileSync(repoDbPath, dbPath);
          }
        } catch (e) {
          console.warn("Failed to copy bundled database to /tmp:", e);
        }
      }
      const rawClient = createClient({
        url: `file:${dbPath}`,
      });

      rawClient.execute("PRAGMA journal_mode = DELETE;").catch(() => {});

      const originalExecute = rawClient.execute.bind(rawClient);
      rawClient.execute = async function (stmt: any) {
        const res = await originalExecute(stmt);
        const sql = typeof stmt === "string" ? stmt : stmt?.sql;
        if (sql && /^\s*(INSERT|UPDATE|DELETE|REPLACE|ALTER)/i.test(sql)) {
          scheduleBlobPersist();
        }
        return res;
      };

      clientInstance = rawClient;
    }
  }
  return clientInstance;
}

let isInitialized = false;

export async function initDb(): Promise<void> {
  if (isInitialized) return;

  await syncDbFromBlob();

  const db = getDb();
  try {
    await db.execute("PRAGMA journal_mode = DELETE;");
  } catch {}

  await db.execute(`
    CREATE TABLE IF NOT EXISTS users (
      id TEXT PRIMARY KEY,
      username TEXT UNIQUE NOT NULL,
      password_hash TEXT NOT NULL,
      display_name TEXT NOT NULL,
      parlamentum_name TEXT,
      cash_balance REAL NOT NULL DEFAULT 0.0,
      locked_cash REAL NOT NULL DEFAULT 0.0,
      avatar TEXT,
      is_admin INTEGER NOT NULL DEFAULT 0,
      terms_accepted_at TEXT,
      created_at TEXT NOT NULL
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS wallet_transactions (
      id TEXT PRIMARY KEY,
      user_id TEXT NOT NULL,
      type TEXT NOT NULL CHECK(type IN ('DEPOSIT', 'WITHDRAWAL')),
      method TEXT NOT NULL,
      amount REAL NOT NULL,
      iron_units INTEGER NOT NULL DEFAULT 0,
      parlamentum_name TEXT NOT NULL,
      status TEXT NOT NULL CHECK(status IN ('PENDING', 'CREDITED', 'COMPLETED', 'REJECTED')),
      recipe_note TEXT,
      tax_rate REAL DEFAULT 10.0,
      created_at TEXT NOT NULL,
      FOREIGN KEY (user_id) REFERENCES users(id)
    );
  `);

  // Must exist before the companies ALTER migrations below, or a fresh DB gets a companies table without them
  await db.execute(`
    CREATE TABLE IF NOT EXISTS companies (
      id TEXT PRIMARY KEY,
      ticker TEXT UNIQUE NOT NULL,
      name TEXT NOT NULL,
      description TEXT NOT NULL,
      sector TEXT NOT NULL,
      creator_id TEXT NOT NULL,
      total_shares INTEGER NOT NULL,
      float_shares INTEGER NOT NULL,
      ipo_price REAL NOT NULL,
      current_price REAL NOT NULL,
      change_24h REAL NOT NULL DEFAULT 0.0,
      volume_24h REAL NOT NULL DEFAULT 0.0,
      high_24h REAL NOT NULL,
      low_24h REAL NOT NULL,
      logo_url TEXT,
      created_at TEXT NOT NULL,
      FOREIGN KEY (creator_id) REFERENCES users(id)
    );
  `);

  try {
    await db.execute(`ALTER TABLE wallet_transactions ADD COLUMN iron_units INTEGER NOT NULL DEFAULT 0;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE wallet_transactions ADD COLUMN tax_rate REAL DEFAULT 10.0;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE users ADD COLUMN is_frozen INTEGER NOT NULL DEFAULT 0;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE companies ADD COLUMN status TEXT NOT NULL DEFAULT 'ACTIVE';`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE companies ADD COLUMN shares_bought_back INTEGER NOT NULL DEFAULT 0;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE companies ADD COLUMN buyback_gold_spent REAL NOT NULL DEFAULT 0.0;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE users ADD COLUMN account_type TEXT NOT NULL DEFAULT 'CITIZEN';`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE users ADD COLUMN referred_by TEXT;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE users ADD COLUMN referral_code_used TEXT;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE users ADD COLUMN terms_accepted_at TEXT;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE users ADD COLUMN deposit_adjustment_notice_seen_at TEXT;`);
  } catch {}

  // Raised by a password change: session cookies carry it, so older sessions stop working
  try {
    await db.execute(`ALTER TABLE users ADD COLUMN session_epoch INTEGER NOT NULL DEFAULT 0;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE users ADD COLUMN state_realm_name TEXT;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE users ADD COLUMN state_motto TEXT;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE users ADD COLUMN state_delegate_name TEXT;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE users ADD COLUMN state_crest TEXT DEFAULT '🏛️';`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE companies ADD COLUMN dividend_rate REAL NOT NULL DEFAULT 50.0;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE companies ADD COLUMN total_dividends_paid REAL NOT NULL DEFAULT 0.0;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE companies ADD COLUMN last_dividend_date TEXT;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE companies ADD COLUMN weekly_revenue REAL DEFAULT 0.0;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE companies ADD COLUMN ipo_fee_collected REAL NOT NULL DEFAULT 0.0;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE companies ADD COLUMN treasury_balance REAL NOT NULL DEFAULT 0.0;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE companies ADD COLUMN total_profit_deposited REAL NOT NULL DEFAULT 0.0;`);
  } catch {}

  // Founder's Discord contact for the operator, editable after listing (not shown publicly)
  try {
    await db.execute(`ALTER TABLE companies ADD COLUMN discord_handle TEXT;`);
  } catch {}

  try {
    await db.execute(`ALTER TABLE companies ADD COLUMN co_founder_id TEXT;`);
  } catch {}
  try { await db.execute(`ALTER TABLE companies ADD COLUMN listing_tier TEXT NOT NULL DEFAULT 'SELF_MANAGED';`); } catch {}
  try { await db.execute(`ALTER TABLE companies ADD COLUMN ipo_fee_pct REAL NOT NULL DEFAULT 0.0;`); } catch {}
  try { await db.execute(`ALTER TABLE companies ADD COLUMN offering_round INTEGER NOT NULL DEFAULT 1;`); } catch {}

  // Migrations for enhanced IPO applications
  try { await db.execute(`ALTER TABLE ipo_applications ADD COLUMN discord_id TEXT;`); } catch {}
  try { await db.execute(`ALTER TABLE ipo_applications ADD COLUMN business_type TEXT DEFAULT 'FACTORY';`); } catch {}
  try { await db.execute(`ALTER TABLE ipo_applications ADD COLUMN weekly_revenue REAL DEFAULT 0.0;`); } catch {}
  try { await db.execute(`ALTER TABLE ipo_applications ADD COLUMN factory_level INTEGER;`); } catch {}
  try { await db.execute(`ALTER TABLE ipo_applications ADD COLUMN workers_count INTEGER;`); } catch {}
  try { await db.execute(`ALTER TABLE ipo_applications ADD COLUMN production_output TEXT;`); } catch {}
  try { await db.execute(`ALTER TABLE ipo_applications ADD COLUMN press_viewers TEXT;`); } catch {}
  try { await db.execute(`ALTER TABLE ipo_applications ADD COLUMN press_frequency TEXT;`); } catch {}
  try { await db.execute(`ALTER TABLE ipo_applications ADD COLUMN special_notes TEXT;`); } catch {}
  try { await db.execute(`ALTER TABLE ipo_applications ADD COLUMN listing_tier TEXT NOT NULL DEFAULT 'SELF_MANAGED';`); } catch {}
  try { await db.execute(`ALTER TABLE ipo_applications ADD COLUMN offering_round INTEGER NOT NULL DEFAULT 1;`); } catch {}


  await db.execute(`
    CREATE TABLE IF NOT EXISTS earnings_reports (
      id TEXT PRIMARY KEY,
      company_id TEXT NOT NULL,
      reporter_id TEXT NOT NULL,
      period_title TEXT NOT NULL,
      gross_revenue REAL NOT NULL DEFAULT 0.0,
      operating_expenses REAL NOT NULL DEFAULT 0.0,
      net_profit REAL NOT NULL,
      dividend_percent REAL NOT NULL DEFAULT 50.0,
      dividend_pool REAL NOT NULL,
      eligible_shares INTEGER NOT NULL,
      dividend_per_share REAL NOT NULL,
      scheduled_for TEXT NOT NULL,
      status TEXT NOT NULL CHECK(status IN ('SCHEDULED', 'DISTRIBUTED', 'CANCELLED')),
      notes TEXT,
      distributed_at TEXT,
      total_distributed REAL NOT NULL DEFAULT 0.0,
      shareholders_count INTEGER NOT NULL DEFAULT 0,
      created_at TEXT NOT NULL,
      FOREIGN KEY (company_id) REFERENCES companies(id),
      FOREIGN KEY (reporter_id) REFERENCES users(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS dividend_payouts (
      id TEXT PRIMARY KEY,
      report_id TEXT NOT NULL,
      company_id TEXT NOT NULL,
      user_id TEXT NOT NULL,
      shares_count INTEGER NOT NULL,
      dividend_per_share REAL NOT NULL,
      payout_amount REAL NOT NULL,
      created_at TEXT NOT NULL,
      FOREIGN KEY (report_id) REFERENCES earnings_reports(id),
      FOREIGN KEY (company_id) REFERENCES companies(id),
      FOREIGN KEY (user_id) REFERENCES users(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS buybacks (
      id TEXT PRIMARY KEY,
      company_id TEXT NOT NULL,
      founder_id TEXT NOT NULL,
      shares_count INTEGER NOT NULL,
      gold_spent REAL NOT NULL,
      avg_price REAL NOT NULL,
      created_at TEXT NOT NULL,
      FOREIGN KEY (company_id) REFERENCES companies(id),
      FOREIGN KEY (founder_id) REFERENCES users(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS settings (
      key TEXT PRIMARY KEY,
      value TEXT NOT NULL
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS portfolios (
      id TEXT PRIMARY KEY,
      user_id TEXT NOT NULL,
      company_id TEXT NOT NULL,
      shares INTEGER NOT NULL DEFAULT 0,
      locked_shares INTEGER NOT NULL DEFAULT 0,
      avg_buy_price REAL NOT NULL DEFAULT 0.0,
      FOREIGN KEY (user_id) REFERENCES users(id),
      FOREIGN KEY (company_id) REFERENCES companies(id),
      UNIQUE(user_id, company_id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS orders (
      id TEXT PRIMARY KEY,
      user_id TEXT NOT NULL,
      company_id TEXT NOT NULL,
      type TEXT NOT NULL CHECK(type IN ('BUY', 'SELL')),
      order_type TEXT NOT NULL CHECK(order_type IN ('LIMIT', 'MARKET')),
      price REAL NOT NULL,
      initial_quantity INTEGER NOT NULL,
      remaining_quantity INTEGER NOT NULL,
      status TEXT NOT NULL CHECK(status IN ('OPEN', 'PARTIAL', 'FILLED', 'CANCELLED')),
      created_at TEXT NOT NULL,
      FOREIGN KEY (user_id) REFERENCES users(id),
      FOREIGN KEY (company_id) REFERENCES companies(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS trades (
      id TEXT PRIMARY KEY,
      company_id TEXT NOT NULL,
      buyer_id TEXT NOT NULL,
      seller_id TEXT NOT NULL,
      buy_order_id TEXT,
      sell_order_id TEXT,
      price REAL NOT NULL,
      quantity INTEGER NOT NULL,
      total REAL NOT NULL,
      created_at TEXT NOT NULL,
      FOREIGN KEY (company_id) REFERENCES companies(id),
      FOREIGN KEY (buyer_id) REFERENCES users(id),
      FOREIGN KEY (seller_id) REFERENCES users(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS candles (
      id TEXT PRIMARY KEY,
      company_id TEXT NOT NULL,
      time_bucket TEXT NOT NULL,
      open REAL NOT NULL,
      high REAL NOT NULL,
      low REAL NOT NULL,
      close REAL NOT NULL,
      volume INTEGER NOT NULL,
      FOREIGN KEY (company_id) REFERENCES companies(id),
      UNIQUE(company_id, time_bucket)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS announcements (
      id TEXT PRIMARY KEY,
      company_id TEXT NOT NULL,
      title TEXT NOT NULL,
      content TEXT NOT NULL,
      author_id TEXT NOT NULL,
      created_at TEXT NOT NULL,
      FOREIGN KEY (company_id) REFERENCES companies(id),
      FOREIGN KEY (author_id) REFERENCES users(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS ipo_applications (
      id TEXT PRIMARY KEY,
      user_id TEXT NOT NULL,
      parlamentum_name TEXT NOT NULL,
      ticker TEXT NOT NULL,
      name TEXT NOT NULL,
      description TEXT NOT NULL,
      sector TEXT NOT NULL,
      proposed_total_shares INTEGER NOT NULL,
      proposed_ipo_price REAL NOT NULL,
      proposed_founder_retain_percent REAL NOT NULL,
      logo_url TEXT,
      status TEXT NOT NULL CHECK(status IN ('PENDING', 'APPROVED', 'REJECTED')),
      operator_notes TEXT,
      final_price REAL,
      created_at TEXT NOT NULL,
      discord_id TEXT,
      business_type TEXT DEFAULT 'FACTORY',
      weekly_revenue REAL DEFAULT 0.0,
      factory_level INTEGER,
      workers_count INTEGER,
      production_output TEXT,
      press_viewers TEXT,
      press_frequency TEXT,
      special_notes TEXT,
      FOREIGN KEY (user_id) REFERENCES users(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS stock_gifts (
      id TEXT PRIMARY KEY,
      code TEXT UNIQUE NOT NULL,
      sender_id TEXT NOT NULL,
      sender_name TEXT NOT NULL,
      company_id TEXT NOT NULL,
      ticker TEXT NOT NULL,
      company_name TEXT NOT NULL,
      shares INTEGER NOT NULL,
      note TEXT,
      status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK(status IN ('ACTIVE', 'REDEEMED', 'CANCELLED')),
      recipient_id TEXT,
      recipient_name TEXT,
      redeemed_at TEXT,
      created_at TEXT NOT NULL,
      FOREIGN KEY (sender_id) REFERENCES users(id),
      FOREIGN KEY (company_id) REFERENCES companies(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS company_ledger (
      id TEXT PRIMARY KEY,
      company_id TEXT NOT NULL,
      user_id TEXT NOT NULL,
      entry_type TEXT NOT NULL CHECK(entry_type IN ('INCOME', 'EXPENSE')),
      category TEXT NOT NULL,
      amount REAL NOT NULL,
      description TEXT NOT NULL,
      entry_date TEXT NOT NULL,
      created_at TEXT NOT NULL,
      FOREIGN KEY (company_id) REFERENCES companies(id),
      FOREIGN KEY (user_id) REFERENCES users(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS company_motions (
      id TEXT PRIMARY KEY,
      company_id TEXT NOT NULL,
      ticker TEXT NOT NULL,
      title TEXT NOT NULL,
      description TEXT NOT NULL,
      created_by TEXT NOT NULL,
      creator_name TEXT NOT NULL,
      status TEXT NOT NULL CHECK(status IN ('ACTIVE', 'PASSED', 'REJECTED', 'EXPIRED')),
      quorum_pct REAL NOT NULL DEFAULT 10.0,
      starts_at TEXT NOT NULL,
      ends_at TEXT NOT NULL,
      created_at TEXT NOT NULL,
      FOREIGN KEY (company_id) REFERENCES companies(id),
      FOREIGN KEY (created_by) REFERENCES users(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS company_motion_votes (
      id TEXT PRIMARY KEY,
      motion_id TEXT NOT NULL,
      user_id TEXT NOT NULL,
      voter_name TEXT NOT NULL,
      choice TEXT NOT NULL CHECK(choice IN ('YES', 'NO', 'ABSTAIN')),
      shares_voted INTEGER NOT NULL,
      voted_at TEXT NOT NULL,
      UNIQUE(motion_id, user_id),
      FOREIGN KEY (motion_id) REFERENCES company_motions(id),
      FOREIGN KEY (user_id) REFERENCES users(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS referral_codes (
      code TEXT PRIMARY KEY,
      owner_id TEXT NOT NULL,
      owner_name TEXT NOT NULL,
      commission_pct REAL NOT NULL DEFAULT 20.0,
      total_referred INTEGER NOT NULL DEFAULT 0,
      total_volume REAL NOT NULL DEFAULT 0.0,
      total_earned REAL NOT NULL DEFAULT 0.0,
      created_at TEXT NOT NULL,
      FOREIGN KEY (owner_id) REFERENCES users(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS referral_rewards (
      id TEXT PRIMARY KEY,
      referrer_id TEXT NOT NULL,
      referrer_name TEXT NOT NULL,
      referral_code TEXT NOT NULL,
      referred_user_id TEXT NOT NULL,
      referred_username TEXT NOT NULL,
      source_type TEXT NOT NULL CHECK(source_type IN ('TRADE_COMMISSION', 'SIGNUP_BONUS', 'DEPOSIT_BONUS')),
      trade_id TEXT,
      trade_volume REAL NOT NULL DEFAULT 0.0,
      commission_gold REAL NOT NULL,
      created_at TEXT NOT NULL,
      FOREIGN KEY (referrer_id) REFERENCES users(id),
      FOREIGN KEY (referred_user_id) REFERENCES users(id)
    );
  `);

  // Indexes for the queries every poll runs (order book, trade tape and charts, holders, purses)
  for (const ddl of [
    "CREATE INDEX IF NOT EXISTS idx_orders_book ON orders(company_id, type, status, price)",
    "CREATE INDEX IF NOT EXISTS idx_orders_user ON orders(user_id, status)",
    "CREATE INDEX IF NOT EXISTS idx_trades_company_time ON trades(company_id, created_at)",
    "CREATE INDEX IF NOT EXISTS idx_trades_time ON trades(created_at)",
    "CREATE INDEX IF NOT EXISTS idx_portfolios_company ON portfolios(company_id, shares)",
    "CREATE INDEX IF NOT EXISTS idx_wallet_user ON wallet_transactions(user_id, created_at)",
    "CREATE INDEX IF NOT EXISTS idx_wallet_status ON wallet_transactions(status)",
    "CREATE INDEX IF NOT EXISTS idx_earnings_company ON earnings_reports(company_id, created_at)",
    "CREATE INDEX IF NOT EXISTS idx_earnings_due ON earnings_reports(status, scheduled_for)",
    "CREATE INDEX IF NOT EXISTS idx_payouts_user ON dividend_payouts(user_id, created_at)",
    "CREATE INDEX IF NOT EXISTS idx_stock_gifts_code ON stock_gifts(code)",
    "CREATE INDEX IF NOT EXISTS idx_stock_gifts_sender ON stock_gifts(sender_id)",
    "CREATE INDEX IF NOT EXISTS idx_company_ledger_company ON company_ledger(company_id, entry_date)",
    "CREATE INDEX IF NOT EXISTS idx_company_motions_company ON company_motions(company_id, status)",
    "CREATE INDEX IF NOT EXISTS idx_company_motion_votes_motion ON company_motion_votes(motion_id)",
    "CREATE INDEX IF NOT EXISTS idx_company_motion_votes_user ON company_motion_votes(user_id)",
    "CREATE INDEX IF NOT EXISTS idx_referral_rewards_referrer ON referral_rewards(referrer_id, created_at)",
    "CREATE INDEX IF NOT EXISTS idx_referral_codes_owner ON referral_codes(owner_id)",
    "CREATE INDEX IF NOT EXISTS idx_users_referred_by ON users(referred_by)",
  ]) {
    await db.execute(ddl);
  }

  // Wrong-password counts per name and connection (see auth.ts)
  await db.execute(`
    CREATE TABLE IF NOT EXISTS login_attempts (
      key TEXT PRIMARY KEY,
      failures INTEGER NOT NULL,
      window_start INTEGER NOT NULL
    );
  `);

  // One-time password reset codes made by the operator; only a hash of each code is kept
  await db.execute(`
    CREATE TABLE IF NOT EXISTS password_resets (
      code_hash TEXT PRIMARY KEY,
      user_id TEXT NOT NULL,
      created_by TEXT NOT NULL,
      created_at INTEGER NOT NULL,
      expires_at INTEGER NOT NULL,
      used_at INTEGER
    );
  `);

  // The watcher's record of the House's trades in the game, by the game's own id: one trade pays one deposit
  await db.execute(`
    CREATE TABLE IF NOT EXISTS game_sales (
      id TEXT PRIMARY KEY,
      kind TEXT NOT NULL,
      at TEXT NOT NULL,
      units INTEGER,
      gross REAL NOT NULL,
      tax REAL NOT NULL DEFAULT 0,
      gold REAL NOT NULL,
      name TEXT NOT NULL,
      state TEXT NOT NULL,
      reason TEXT,
      user_id TEXT,
      claim TEXT,
      created_at TEXT NOT NULL
    );
  `);
  await db.execute(`CREATE INDEX IF NOT EXISTS idx_game_sales_state ON game_sales(state, at)`);
  try {
    await db.execute(`ALTER TABLE wallet_transactions ADD COLUMN game_sale TEXT;`);
  } catch {}
  await db.execute(`CREATE UNIQUE INDEX IF NOT EXISTS idx_wallet_game_sale ON wallet_transactions(game_sale) WHERE game_sale IS NOT NULL`);

  // Default settings
  await db.execute(`
    INSERT OR IGNORE INTO settings (key, value) VALUES
    ('tax_rate', '10'),
    ('iron_price', '5'),
    ('house_name', 'JosephArora'),
    ('ipo_listing_fee', '200'),
    ('trade_fee_percent', '1.0');
  `);

  // The watcher is the only automatic deposit path now: the webhook key, the auto-approve switch and the cookie
  // sync's settings (a pasted game session cookie among them) have nothing left to read them
  await db.execute(`
    DELETE FROM settings WHERE key IN ('api_key', 'auto_approve_deposits', 'parlamentum_cookie', 'parlamentum_trade_insights',
      'last_cloud_sync_at', 'last_cloud_sync_status', 'last_cloud_sync_message', 'last_cloud_sync_fills')
  `);

  // Ensure Exchange Treasury user exists (trading and buyback fees are credited to it). It starts empty:
  // the seed no longer wipes admin purses on every cold start, so a starting balance would stay as
  // gold nobody deposited. Existing databases keep their current treasury row.
  await db.execute(`
    INSERT OR IGNORE INTO users (id, username, password_hash, display_name, parlamentum_name, cash_balance, locked_cash, avatar, is_admin, created_at)
    VALUES ('usr_treasury', 'ExchangeTreasury', 'none', 'Exchange Treasury', 'ExchangeTreasury', 0.0, 0.0, '🏛️', 1, '2026-01-01T00:00:00Z');
  `);

  // Listing approval used to drop the application's weekly revenue and Discord handle. Copy them onto
  // companies listed before the fix, once, so a founder who later edits them isn't overwritten.
  const backfilled = await db.execute("SELECT value FROM settings WHERE key = 'migr_company_profile_backfill'");
  if (backfilled.rows.length === 0) {
    await db.execute(`
      UPDATE companies SET
        weekly_revenue = CASE WHEN COALESCE(weekly_revenue, 0) > 0 THEN weekly_revenue ELSE COALESCE((
          SELECT a.weekly_revenue FROM ipo_applications a
          WHERE UPPER(a.ticker) = UPPER(companies.ticker) AND a.user_id = companies.creator_id AND a.status = 'APPROVED'
          ORDER BY a.created_at DESC LIMIT 1), 0) END,
        discord_handle = COALESCE(discord_handle, (
          SELECT a.discord_id FROM ipo_applications a
          WHERE UPPER(a.ticker) = UPPER(companies.ticker) AND a.user_id = companies.creator_id AND a.status = 'APPROVED'
          ORDER BY a.created_at DESC LIMIT 1))
    `);
    await db.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('migr_company_profile_backfill', 'done')");
  }

  // ── NFT Auction System ───────────────────────────────────────────────────
  await db.execute(`
    CREATE TABLE IF NOT EXISTS nfts (
      id                  TEXT PRIMARY KEY,
      title               TEXT NOT NULL,
      description         TEXT,
      image_url           TEXT NOT NULL,
      creator_id          TEXT NOT NULL,
      creator_name        TEXT NOT NULL,
      current_owner_id    TEXT NOT NULL,
      edition_note        TEXT,
      creator_royalty_bps INTEGER NOT NULL DEFAULT 500,
      status              TEXT NOT NULL DEFAULT 'OWNED'
                            CHECK(status IN ('OWNED','IN_AUCTION','LISTED_FOR_SALE')),
      minted_at           TEXT NOT NULL,
      FOREIGN KEY (creator_id)       REFERENCES users(id),
      FOREIGN KEY (current_owner_id) REFERENCES users(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS nft_auctions (
      id                  TEXT PRIMARY KEY,
      nft_id              TEXT NOT NULL,
      seller_id           TEXT NOT NULL,
      reserve_price       REAL NOT NULL DEFAULT 0.0,
      start_price         REAL NOT NULL,
      current_bid         REAL,
      current_bidder_id   TEXT,
      bid_count           INTEGER NOT NULL DEFAULT 0,
      starts_at           TEXT NOT NULL,
      ends_at             TEXT NOT NULL,
      extended_at         TEXT,
      status              TEXT NOT NULL DEFAULT 'SCHEDULED'
                            CHECK(status IN ('SCHEDULED','LIVE','ENDED','SETTLED','CANCELLED')),
      house_cut_bps       INTEGER NOT NULL DEFAULT 1500,
      settled_at          TEXT,
      created_at          TEXT NOT NULL,
      FOREIGN KEY (nft_id)    REFERENCES nfts(id),
      FOREIGN KEY (seller_id) REFERENCES users(id)
    );
  `);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS nft_bids (
      id          TEXT PRIMARY KEY,
      auction_id  TEXT NOT NULL,
      bidder_id   TEXT NOT NULL,
      amount      REAL NOT NULL,
      max_bid     REAL,
      placed_at   TEXT NOT NULL,
      status      TEXT NOT NULL DEFAULT 'ACTIVE'
                    CHECK(status IN ('ACTIVE','OUTBID','WON','REFUNDED')),
      FOREIGN KEY (auction_id) REFERENCES nft_auctions(id),
      FOREIGN KEY (bidder_id)  REFERENCES users(id)
    );
  `);

  try {
    await db.execute(`ALTER TABLE nft_bids ADD COLUMN max_bid REAL;`);
  } catch {}

  // P2P Marketplace Listings (Fixed price instant buy)
  await db.execute(`
    CREATE TABLE IF NOT EXISTS nft_listings (
      id             TEXT PRIMARY KEY,
      nft_id         TEXT NOT NULL,
      seller_id      TEXT NOT NULL,
      price          REAL NOT NULL,
      status         TEXT NOT NULL DEFAULT 'ACTIVE'
                       CHECK(status IN ('ACTIVE','SOLD','CANCELLED')),
      created_at     TEXT NOT NULL,
      completed_at   TEXT,
      FOREIGN KEY (nft_id)    REFERENCES nfts(id),
      FOREIGN KEY (seller_id) REFERENCES users(id)
    );
  `);
  await db.execute(`CREATE INDEX IF NOT EXISTS idx_nft_listings_nft ON nft_listings(nft_id, status)`);
  await db.execute(`CREATE INDEX IF NOT EXISTS idx_nft_listings_seller ON nft_listings(seller_id, status)`);

  // Direct Private Offers & P2P Trade Offers
  await db.execute(`
    CREATE TABLE IF NOT EXISTS nft_offers (
      id             TEXT PRIMARY KEY,
      nft_id         TEXT NOT NULL,
      buyer_id       TEXT NOT NULL,
      amount         REAL NOT NULL,
      status         TEXT NOT NULL DEFAULT 'ACTIVE'
                       CHECK(status IN ('ACTIVE','ACCEPTED','REJECTED','CANCELLED')),
      created_at     TEXT NOT NULL,
      completed_at   TEXT,
      FOREIGN KEY (nft_id)   REFERENCES nfts(id),
      FOREIGN KEY (buyer_id) REFERENCES users(id)
    );
  `);
  await db.execute(`CREATE INDEX IF NOT EXISTS idx_nft_offers_nft ON nft_offers(nft_id, status)`);
  await db.execute(`CREATE INDEX IF NOT EXISTS idx_nft_offers_buyer ON nft_offers(buyer_id, status)`);

  await db.execute(`
    CREATE TABLE IF NOT EXISTS nft_history (
      id           TEXT PRIMARY KEY,
      nft_id       TEXT NOT NULL,
      event        TEXT NOT NULL CHECK(event IN ('MINTED','SOLD','TRANSFERRED','GIFTED','P2P_SALE','DIRECT_OFFER')),
      from_user_id TEXT,
      to_user_id   TEXT NOT NULL,
      price        REAL,
      auction_id   TEXT,
      note         TEXT,
      created_at   TEXT NOT NULL,
      FOREIGN KEY (nft_id) REFERENCES nfts(id)
    );
  `);

  await db.execute(`CREATE INDEX IF NOT EXISTS idx_nft_auctions_status ON nft_auctions(status, ends_at)`);
  await db.execute(`CREATE INDEX IF NOT EXISTS idx_nft_bids_auction    ON nft_bids(auction_id, placed_at)`);
  await db.execute(`CREATE INDEX IF NOT EXISTS idx_nft_history_nft     ON nft_history(nft_id, created_at)`);

  // NFT default settings
  await db.execute(`
    INSERT OR IGNORE INTO settings (key, value) VALUES
    ('nft_house_cut_bps',        '1500'),
    ('nft_creator_royalty_bps',  '500'),
    ('nft_min_bid_increment_pct','5'),
    ('nft_snipe_extension_min',  '5'),
    ('nft_default_duration_hours','72');
  `);

  isInitialized = true;
}
