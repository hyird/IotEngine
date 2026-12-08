import request from '@/lib/http';
import { createSseSnapshotStream } from '@/lib/snapshot_request';
import type { PaginatedResult } from '@/types/pagination';
import {
    alertIdSchema,
    alertIdsSchema,
    alertQueryParamsSchema,
    alertRuleSaveSchema,
    alertTemplateSaveSchema,
    applyTemplateSchema,
} from './alert.schema';
import type { Alert } from './alert.types';

const cleanQuery = (params?: Record<string, unknown>) =>
    params ? alertQueryParamsSchema.parse(params) : undefined;

export const getRules = (params?: Record<string, unknown>, signal?: AbortSignal) =>
    request.get<PaginatedResult<Alert.RuleItem>>('/v1/alerts/rules', {
        params: cleanQuery(params),
        signal,
    });
export const createRule = (data: Alert.RuleDto) =>
    request.post<void>('/v1/alerts/rules', alertRuleSaveSchema.parse(data));
export const updateRule = (id: string, data: Alert.RuleDto) =>
    request.put<void>(
        `/v1/alerts/rules/${alertIdSchema.parse(id)}`,
        alertRuleSaveSchema.parse(data)
    );
export const deleteRule = (id: string) =>
    request.delete<void>(`/v1/alerts/rules/${alertIdSchema.parse(id)}`);
export const batchDeleteRules = (ids: string[]) =>
    request.delete<void>('/v1/alerts/rules', { data: { ids: alertIdsSchema.parse(ids) } });
export const applyTemplate = (data: Alert.ApplyTemplateRequest) =>
    request.post<Alert.ApplyTemplateResponse>(
        '/v1/alerts/rules/apply-template',
        applyTemplateSchema.parse(data)
    );
export const getTemplates = (params?: Record<string, unknown>, signal?: AbortSignal) =>
    request.get<PaginatedResult<Alert.TemplateItem>>('/v1/alerts/templates', {
        params: cleanQuery(params),
        signal,
    });
export const getTemplateDetail = (id: string, signal?: AbortSignal) =>
    request.get<Alert.TemplateDetail>(`/v1/alerts/templates/${alertIdSchema.parse(id)}`, {
        signal,
    });
export const createTemplate = (data: Alert.TemplateDto) =>
    request.post<void>('/v1/alerts/templates', alertTemplateSaveSchema.parse(data));
export const updateTemplate = (id: string, data: Alert.TemplateDto) =>
    request.put<void>(
        `/v1/alerts/templates/${alertIdSchema.parse(id)}`,
        alertTemplateSaveSchema.parse(data)
    );
export const deleteTemplate = (id: string) =>
    request.delete<void>(`/v1/alerts/templates/${alertIdSchema.parse(id)}`);
export const getRecords = (params?: Record<string, unknown>) =>
    createSseSnapshotStream<PaginatedResult<Alert.RecordItem>>(
        '/v1/alerts/events',
        cleanQuery(params),
        'records'
    );
export const acknowledgeRecord = (id: string) =>
    request.post<void>(`/v1/alerts/records/${alertIdSchema.parse(id)}/ack`);
export const batchAcknowledge = (ids: string[]) =>
    request.post<void>('/v1/alerts/records/batch-ack', { ids: alertIdsSchema.parse(ids) });
export const getStats = (params?: Record<string, unknown>) =>
    createSseSnapshotStream<Alert.ActiveStats>('/v1/alerts/events', cleanQuery(params), 'stats');
