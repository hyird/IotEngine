import type { SL651 } from '../protocol.types';
import { getDeviceTypeBasicFormValues } from '../shared/device_type';

/** 设备类型表单默认值与编辑回填值。 */
export const getSl651DeviceTypeFormValues = (data?: {
    name?: string;
    enabled?: boolean;
    remark?: string;
    config?: Partial<SL651.Config>;
}) => {
    const config = data?.config;
    return {
        ...getDeviceTypeBasicFormValues('SL651', data),
        responseMode: config?.responseMode ?? 'M1',
    };
};
