import request, { type RequestConfig } from '@/lib/http';
import type { PaginatedResult } from '@/types/pagination';
import type {
    ExpressionTestRequest,
    ExpressionTestResult,
    ExpressionValidateRequest,
    ExpressionValidateResult,
} from './derived/expression.types';
import type { ExternalIoHardwareModel } from './external_io/external_io.types';
import { dlt645PointCreateSchema } from './industrial/industrial.schema';
import type { Dlt645PointCreateDto } from './industrial/industrial.types';
import type { MqttPreviewRequest, MqttPreviewResult } from './mqtt/mqtt.types';
import { mqttStoredQos } from './mqtt/report.schema';
import { protocolCreateSchema, protocolUpdateSchema } from './protocol.schema';
import type {
    CreateProtocolConfigDto,
    ProtocolConfigItem,
    ProtocolConfigOption,
    ProtocolConfigPageParams,
    ProtocolType,
    UpdateProtocolConfigDto,
} from './protocol.types';
import { protocolIdSchema, protocolTypeSchema } from './shared/common.schema';

export const getExternalIoModels = (signal?: AbortSignal) =>
    request.get<ExternalIoHardwareModel[]>('/v1/protocols/external-io-models', { signal });

// 在响应进入缓存前升级，避免编辑派生值、调整点位顺序或导出时带回旧 QoS。
function upgradeStoredConfig<P extends ProtocolType>(item: ProtocolConfigItem<P>) {
    if (item.protocol !== 'MQTT') return;
    const { config } = item;
    config.qos = mqttStoredQos(config.qos);
    config.reports?.forEach((report) => {
        report.qos = mqttStoredQos(report.qos);
    });
}

export const getProtocolConfigPage = async <P extends ProtocolType = ProtocolType>(
    { protocol, page, pageSize }: ProtocolConfigPageParams<P>,
    config?: RequestConfig
) => {
    const result = await request.get<PaginatedResult<ProtocolConfigItem<P>>>('/v1/protocols', {
        ...config,
        params: { protocol, page, pageSize },
    });
    result.list.forEach(upgradeStoredConfig<P>);
    return result;
};
export const getDetail = async (id: string, signal?: AbortSignal) => {
    const item = await request.get<ProtocolConfigItem>(
        `/v1/protocols/${protocolIdSchema.parse(id)}`,
        { signal }
    );
    upgradeStoredConfig(item);
    return item;
};
export const create = (data: CreateProtocolConfigDto, config?: RequestConfig) =>
    request.post<void>('/v1/protocols', protocolCreateSchema.parse(data), config);
export const update = (id: string, data: UpdateProtocolConfigDto) =>
    request.put<void>(
        `/v1/protocols/${protocolIdSchema.parse(id)}`,
        protocolUpdateSchema.parse(data)
    );
export const createDlt645Point = (id: string, data: Dlt645PointCreateDto) =>
    request.post<void>(
        `/v1/protocols/${protocolIdSchema.parse(id)}/points`,
        dlt645PointCreateSchema.parse(data)
    );
export const remove = (id: string) =>
    request.delete<void>(`/v1/protocols/${protocolIdSchema.parse(id)}`);
export const getOptions = (protocol: ProtocolType, signal?: AbortSignal) =>
    request.get<PaginatedResult<ProtocolConfigOption>>('/v1/protocols/options', {
        params: { protocol: protocolTypeSchema.parse(protocol) },
        signal,
    });

export const testExpression = (data: ExpressionTestRequest) =>
    request.post<ExpressionTestResult>('/v1/protocols/test-expression', data, {
        _silent: true,
    });

export const validateExpression = (data: ExpressionValidateRequest, signal?: AbortSignal) =>
    request.post<ExpressionValidateResult>('/v1/protocols/validate-expression', data, {
        _silent: true,
        signal,
    });

export const previewMqtt = (data: MqttPreviewRequest) =>
    request.post<MqttPreviewResult>('/v1/protocols/preview-mqtt', data, { _silent: true });
