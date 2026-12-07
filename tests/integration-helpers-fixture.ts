import { createHmac } from 'node:crypto';

export const ADMIN_USER_ID = '00000000-0000-7000-8000-000000000002';
export const TEST_ACCESS_SECRET = 'architecture-test-only-access-secret-000000000';

export interface SignAccessTokenOptions {
    secret?: string;
    ttlSeconds?: number;
    username?: string;
    extra?: Record<string, unknown>;
}

const encodeBase64Url = (value: unknown) =>
    Buffer.from(JSON.stringify(value)).toString('base64url');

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
        extra = {},
    } = options;
    const unsigned = `${encodeBase64Url({ alg: 'HS256', typ: 'JWT' })}.${encodeBase64Url({
        iss: 'iot-engine',
        aud: 'iot-engine-web',
        sub: userId,
        user_id: userId,
        username,
        token_type: 'access',
        iat: now,
        exp: now + ttlSeconds,
        ...extra,
    })}`;
    const signature = createHmac('sha256', secret).update(unsigned).digest('base64url');
    return `${unsigned}.${signature}`;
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
