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
    request.get<PaginatedResult<Alert.RuleItem>>('/v1/alert/rules', {
        params: cleanQuery(params),
        signal,
    });
export const createRule = (data: Alert.RuleDto) =>
    request.post<void>('/v1/alert/rules', alertRuleSaveSchema.parse(data));
export const updateRule = (id: string, data: Alert.RuleDto) =>
    request.put<void>(
        `/v1/alert/rules/${alertIdSchema.parse(id)}`,
        alertRuleSaveSchema.parse(data)
    );
export const deleteRule = (id: string) =>
    request.delete<void>(`/v1/alert/rules/${alertIdSchema.parse(id)}`);
export const batchDeleteRules = (ids: string[]) =>
    request.delete<void>('/v1/alert/rules', { data: { ids: alertIdsSchema.parse(ids) } });
export const applyTemplate = (data: Alert.ApplyTemplateRequest) =>
    request.post<Alert.ApplyTemplateResponse>(
        '/v1/alert/rules/apply-template',
        applyTemplateSchema.parse(data)
    );
export const getTemplates = (params?: Record<string, unknown>, signal?: AbortSignal) =>
    request.get<PaginatedResult<Alert.TemplateItem>>('/v1/alert/templates', {
        params: cleanQuery(params),
        signal,
    });
export const getTemplateDetail = (id: string, signal?: AbortSignal) =>
    request.get<Alert.TemplateDetail>(`/v1/alert/templates/${alertIdSchema.parse(id)}`, { signal });
export const createTemplate = (data: Alert.TemplateDto) =>
    request.post<void>('/v1/alert/templates', alertTemplateSaveSchema.parse(data));
export const updateTemplate = (id: string, data: Alert.TemplateDto) =>
    request.put<void>(
        `/v1/alert/templates/${alertIdSchema.parse(id)}`,
        alertTemplateSaveSchema.parse(data)
    );
export const deleteTemplate = (id: string) =>
    request.delete<void>(`/v1/alert/templates/${alertIdSchema.parse(id)}`);
export const getRecords = (params?: Record<string, unknown>) =>
    createSseSnapshotStream<PaginatedResult<Alert.RecordItem>>(
        '/v1/alert/events',
        cleanQuery(params),
        'records'
    );
export const acknowledgeRecord = (id: string) =>
    request.post<void>(`/v1/alert/records/${alertIdSchema.parse(id)}/ack`);
export const batchAcknowledge = (ids: string[]) =>
    request.post<void>('/v1/alert/records/batch-ack', { ids: alertIdsSchema.parse(ids) });
export const getStats = (params?: Record<string, unknown>) =>
    createSseSnapshotStream<Alert.ActiveStats>('/v1/alert/events', cleanQuery(params), 'stats');
