import request from '@/lib/http';
import type { PaginatedResult } from '@/types/pagination';
import type { Sync } from './sync.types';

export const getRules = (params: Sync.RuleQuery, signal?: AbortSignal) =>
    request.get<PaginatedResult<Sync.RuleItem>>('/v1/sync/rules', { params, signal });
export const createRule = (data: Sync.RuleDto) => request.post<void>('/v1/sync/rules', data);
export const updateRule = (id: string, data: Sync.RuleDto) =>
    request.put<void>(`/v1/sync/rules/${id}`, data);
export const deleteRule = (id: string) => request.delete<void>(`/v1/sync/rules/${id}`);
export const getPoints = (deviceId: string, signal?: AbortSignal) =>
    request.get<Sync.Point[]>('/v1/sync/points', { params: { device_id: deviceId }, signal });
