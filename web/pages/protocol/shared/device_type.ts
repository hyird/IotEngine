import type { ProtocolType } from '../protocol.types';
import { DEVICE_TYPE_BASIC_CAPABILITIES, DEVICE_TYPE_BASIC_DEFAULTS } from './device_type.defaults';
import type { DeviceTypeBasicConfig, DeviceTypeBasicFormValues } from './device_type.types';
import type { RegisterByteOrder } from './register.types';

export const numberOrDefault = (value: unknown, fallback: number) => {
    const numericValue = Number(value);
    return Number.isFinite(numericValue) ? numericValue : fallback;
};

/** 按协议能力取出写入 config 的基础设置字段；不适用的字段不写入。 */
export function buildDeviceTypeBasicConfig(
    protocol: ProtocolType,
    values: DeviceTypeBasicConfig &
        Pick<DeviceTypeBasicFormValues, 'storagePolicy' | 'storageIntervalSeconds'>
) {
    const { readInterval, commandFastRead } = DEVICE_TYPE_BASIC_CAPABILITIES[protocol];
    return {
        ...(readInterval ? { readInterval: values.readInterval } : {}),
        ...(commandFastRead
            ? {
                  commandFastReadDuration: values.commandFastReadDuration,
                  commandFastReadInterval: values.commandFastReadInterval,
              }
            : {}),
        storagePolicy: values.storagePolicy,
        storageIntervalSeconds: values.storageIntervalSeconds,
    };
}

/** 基础设置表单值：新增时取默认值，编辑时回填，缺省字段回填默认值。 */
export function getDeviceTypeBasicFormValues(
    protocol: ProtocolType,
    data?: {
        name?: string;
        enabled?: boolean;
        remark?: string;
        config?: DeviceTypeBasicConfig;
    }
): DeviceTypeBasicFormValues {
    const config = data?.config;
    return {
        name: data?.name ?? '',
        enabled: data?.enabled ?? true,
        remark: data?.remark ?? '',
        ...buildDeviceTypeBasicConfig(protocol, {
            readInterval: numberOrDefault(
                config?.readInterval,
                DEVICE_TYPE_BASIC_DEFAULTS.readInterval
            ),
            commandFastReadDuration: numberOrDefault(
                config?.commandFastReadDuration,
                DEVICE_TYPE_BASIC_DEFAULTS.commandFastReadDuration
            ),
            commandFastReadInterval: numberOrDefault(
                config?.commandFastReadInterval,
                DEVICE_TYPE_BASIC_DEFAULTS.commandFastReadInterval
            ),
            storagePolicy: config?.storagePolicy ?? DEVICE_TYPE_BASIC_DEFAULTS.storagePolicy,
            storageIntervalSeconds: numberOrDefault(
                config?.storageIntervalSeconds,
                DEVICE_TYPE_BASIC_DEFAULTS.storageIntervalSeconds
            ),
        }),
    };
}

export const ByteOrderOptions: {
    value: RegisterByteOrder;
    label: string;
}[] = [
    { value: 'BIG_ENDIAN', label: 'Big-endian' },
    { value: 'LITTLE_ENDIAN', label: 'Little-endian' },
    { value: 'BIG_ENDIAN_BYTE_SWAP', label: 'Big-endian byte swap' },
    { value: 'LITTLE_ENDIAN_BYTE_SWAP', label: 'Little-endian byte swap' },
];
