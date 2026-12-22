import { z } from 'zod';
import type { ProtocolType } from '../protocol.types';
import {
    CONFIG_PROTOCOL_TYPES,
    DEVICE_TYPE_BASIC_CAPABILITIES,
    DEVICE_TYPE_BASIC_LIMITS,
} from './device_type.defaults';
import { STORAGE_POLICIES } from './device_type.types';

export const protocolIdSchema = z.uuid({ error: 'id 必须是 UUID' });
export const protocolTypeSchema = z.enum(CONFIG_PROTOCOL_TYPES);

const basicSeconds = (label: string, { min, max }: { min: number; max: number }) => {
    const range = `${label}须为 ${min}–${max} 的整数秒`;
    return z.number({ error: range }).int(range).min(min, range).max(max, range);
};

/** 基础设置片段：存储策略与存储间隔，全部协议共用。 */
export const deviceTypeStorageBasicsSchema = z.object({
    storagePolicy: z.enum(STORAGE_POLICIES, { error: '存储策略须为 report 或 change' }),
    storageIntervalSeconds: basicSeconds(
        '存储间隔',
        DEVICE_TYPE_BASIC_LIMITS.storageIntervalSeconds
    ).optional(),
    storageInterval: z
        .never({ error: '配置不允许 storageInterval，请使用 storageIntervalSeconds' })
        .optional(),
});

/** 基础设置片段：增加采集间隔（ExternalIO）。 */
export const deviceTypeReportBasicsSchema = deviceTypeStorageBasicsSchema.extend({
    readInterval: basicSeconds('采集间隔', DEVICE_TYPE_BASIC_LIMITS.readInterval).optional(),
});

/** 基础设置片段：增加写入后快读（Modbus、S7、MC、FINS、DLT645）。 */
export const deviceTypePollingBasicsSchema = deviceTypeReportBasicsSchema.extend({
    commandFastReadDuration: basicSeconds(
        '写入后快读时长',
        DEVICE_TYPE_BASIC_LIMITS.commandFastReadDuration
    ).optional(),
    commandFastReadInterval: basicSeconds(
        '快读间隔',
        DEVICE_TYPE_BASIC_LIMITS.commandFastReadInterval
    ).optional(),
});

/** 按协议能力选择基础设置片段；各协议 config schema 均由此片段扩展。 */
export function deviceTypeBasicSchema(protocol: ProtocolType) {
    const { readInterval, commandFastRead } = DEVICE_TYPE_BASIC_CAPABILITIES[protocol];
    if (commandFastRead) return deviceTypePollingBasicsSchema;
    return readInterval ? deviceTypeReportBasicsSchema : deviceTypeStorageBasicsSchema;
}

export const configIssues = (result: z.ZodSafeParseResult<unknown>) =>
    result.success
        ? []
        : result.error.issues.map((issue) => ({
              code: 'custom' as const,
              path: ['config', ...issue.path],
              message: issue.message,
          }));

export function isObject(value: unknown): value is Record<string, unknown> {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}
