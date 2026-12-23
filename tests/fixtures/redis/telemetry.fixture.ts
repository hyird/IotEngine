import { redisUrl } from '../integration/architecture-fixture';
import { sharedChannel } from './redis_channel.fixture';

export const journal = 'iot:v5:telemetry';
export const journalScript = await Bun.file('service/infra/redis/partition_log.lua').text();
export const journalPrefix = sharedChannel(redisUrl, `${journal}:`);

// Fault waves must be one claim, including across different device UUIDs. Inject
// them at slot zero and return their actual IDs before ingest reclaims them.
export async function fixturePartition(redis: Bun.RedisClient) {
    return `${journal}:p:${await redis.send('HGET', [journal, 'version'])}:0`;
}

export async function journalDrained(redis: Bun.RedisClient) {
    return String(await redis.send('HGET', [journal, 'entries'])) === '0';
}

function sample(fields: string[]) {
    const row: Record<string, string> = {};
    for (let i = 0; i < fields.length; i += 2) row[fields[i]] = fields[i + 1];
    row.message_id = row.acquisition_id;
    row.storage_interval_seconds ??= '0';
    // Keep integer literals intact, including values outside the JS safe range.
    // The history projection infers type and quality for bare points.
    if (row.model_id) {
        row.values_json = row.values_json.replace(
            /^\s*\{/,
            `{"model":{"id":${JSON.stringify(row.model_id)}},`
        );
    }
    const data = Object.entries(row)
        .map(([key, value]) => `${key}=${Buffer.byteLength(value)}:${value}`)
        .join('');
    return [
        '0',
        row.protocol === 'SL651' ? row.acquisition_id : '',
        row.protocol !== 'MQTT' && row.raw_packet_ids && row.raw_packet_ids !== '[]'
            ? 'raw'
            : 'normal',
        data,
    ];
}

const script = `local function append()\n${journalScript}\nend
    local key=KEYS[1]..':p:'..redis.call('HGET',KEYS[1],'version')..':0'
    local before=redis.call('XLEN',key)
    assert(append()==1)
    local added=redis.call('XLEN',key)-before
    if added==0 then return {} end
    local rows=redis.call('XREVRANGE',key,'+','-','COUNT',added)
    local ids={}
    for i=#rows,1,-1 do ids[#ids+1]=rows[i][1] end
    return ids`;

export async function appendTelemetry(redis: Bun.RedisClient, entries: string[][]) {
    return (await redis.send('EVAL', [
        script,
        '2',
        journal,
        journalPrefix,
        'append',
        ...entries.flatMap(sample),
    ])) as string[];
}
