import assert from 'node:assert/strict';
import { apiBase, databaseUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ensureAdminSession,
    signAccessToken,
} from '../../fixtures/integration/integration-helpers-fixture';

await ensureAdminSession(databaseUrl);
const token = signAccessToken();
const response = await fetch(`${apiBase}/v1/gb28181/health`, {
    headers: { Authorization: `Bearer ${token}` },
    signal: AbortSignal.timeout(15000),
});
const body = await response.json();
assert.equal(response.status, 200, JSON.stringify(body));
assert.equal(body.code, 0);
assert.equal(body.data.enabled, false);
assert.equal(body.data.status, 'disabled');
console.log('PASS disabled GB28181 health without a Collector projection');
