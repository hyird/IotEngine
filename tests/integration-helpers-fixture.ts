import { createHash, createHmac } from 'node:crypto';

const FALLBACK_ADMIN_USER_ID = '00000000-0000-7000-8000-000000000002';

async function resolveBootstrappedAdminUserId(): Promise<string> {
    const url = Bun.env.ARCHITECTURE_DATABASE_URL;
    if (!url) return FALLBACK_ADMIN_USER_ID;
    const sql = new Bun.SQL(url);
    try {
        const rows =
            await sql`SELECT id FROM sys_user WHERE username = 'admin' AND deleted_at IS NULL ORDER BY created_at ASC LIMIT 1`;
        return rows.length ? String(rows[0].id) : FALLBACK_ADMIN_USER_ID;
    } catch {
        return FALLBACK_ADMIN_USER_ID;
    } finally {
        await sql.close();
    }
}

export const ADMIN_USER_ID = await resolveBootstrappedAdminUserId();
export const TEST_ACCESS_SECRET = 'architecture-test-only-access-secret-000000000';

export interface SignAccessTokenOptions {
    secret?: string;
    ttlSeconds?: number;
    username?: string;
    sessionId?: string;
    tokenVersion?: number | string;
    extra?: Record<string, unknown>;
}

const encodeBase64Url = (value: unknown) =>
    Buffer.from(JSON.stringify(value)).toString('base64url');

/**
 * Derives a deterministic UUIDv4 session identifier for test tokens of a given user.
 */
export function defaultSessionId(userId = ADMIN_USER_ID): string {
    const digest = createHash('sha256').update(`iot-test-session:${userId}`).digest();
    digest[6] = (digest[6] & 0x0f) | 0x40;
    digest[8] = (digest[8] & 0x3f) | 0x80;
    const hex = digest.toString('hex');
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}

/**
 * Signs a short-lived HS256 access token compatible with the local architecture test server.
 */
export function signAccessToken(
    userId = ADMIN_USER_ID,
    options: SignAccessTokenOptions = {}
): string {
    const now = Math.floor(Date.now() / 1000);
    const {
        secret = TEST_ACCESS_SECRET,
        ttlSeconds = 3600,
        username = userId === ADMIN_USER_ID ? 'admin' : userId,
        sessionId = defaultSessionId(userId),
        tokenVersion = '0',
        extra = {},
    } = options;
    const unsigned = `${encodeBase64Url({ alg: 'HS256', typ: 'JWT' })}.${encodeBase64Url({
        iss: 'iot-engine',
        aud: 'iot-engine-web',
        sub: userId,
        user_id: userId,
        username,
        token_type: 'access',
        sid: sessionId,
        ver: String(tokenVersion),
        iat: now,
        exp: now + ttlSeconds,
        ...extra,
    })}`;
    const signature = createHmac('sha256', secret).update(unsigned).digest('base64url');
    return `${unsigned}.${signature}`;
}

/**
 * Ensures an active row exists in `sys_auth_session` matching `signAccessToken(userId, ...)`.
 */
export async function ensureAuthSession(
    db: Bun.SQL,
    userId = ADMIN_USER_ID,
    options: { sessionId?: string; tokenVersion?: number; ttlSeconds?: number } = {}
): Promise<{ sessionId: string; tokenVersion: number }> {
    const sessionId = options.sessionId ?? defaultSessionId(userId);
    let tokenVersion = options.tokenVersion;
    if (tokenVersion === undefined) {
        const rows = await db`SELECT token_version FROM sys_user WHERE id=${userId} LIMIT 1`;
        tokenVersion = rows.length ? Number(rows[0].token_version ?? 0) : 0;
    }
    const ttlSeconds = Math.max(60, options.ttlSeconds ?? 86400);
    const refreshHash = createHash('sha256').update(`refresh:${sessionId}`).digest('hex');
    await db`INSERT INTO sys_auth_session(id, user_id, refresh_token_hash, token_version, expires_at)
        VALUES (${sessionId}, ${userId}, ${refreshHash}, ${tokenVersion}, NOW() + (${ttlSeconds} * INTERVAL '1 second'))
        ON CONFLICT (id) DO UPDATE SET
            user_id = EXCLUDED.user_id,
            token_version = EXCLUDED.token_version,
            revoked_at = NULL,
            expires_at = EXCLUDED.expires_at,
            updated_at = NOW()`;
    return { sessionId, tokenVersion };
}

/**
 * Seeds `sys_auth_session` for tests that do not already hold a `Bun.SQL` connection.
 */
export async function ensureAdminSession(
    databaseUrl: string,
    userId = ADMIN_USER_ID,
    options: { sessionId?: string; tokenVersion?: number; ttlSeconds?: number } = {}
): Promise<{ sessionId: string; tokenVersion: number }> {
    const sql = new Bun.SQL(databaseUrl);
    try {
        return await ensureAuthSession(sql, userId, options);
    } finally {
        await sql.close();
    }
}

/**
 * Seeds a stateful session in PostgreSQL and returns the matching signed access token.
 */
export async function issueAccessToken(
    db: Bun.SQL,
    userId = ADMIN_USER_ID,
    options: SignAccessTokenOptions = {}
): Promise<string> {
    const { sessionId, tokenVersion } = await ensureAuthSession(db, userId, {
        sessionId: options.sessionId,
        tokenVersion: options.tokenVersion !== undefined ? Number(options.tokenVersion) : undefined,
    });
    return signAccessToken(userId, { ...options, sessionId, tokenVersion });
}

/**
 * Polls an integration predicate until truthy or throws after `timeoutMs`.
 */
export async function until(
    check: () => boolean | Promise<boolean>,
    message: string,
    timeoutMs = 25000,
    intervalMs = 50
): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
        if (await check()) return;
        await Bun.sleep(intervalMs);
    }
    throw new Error(message);
}
