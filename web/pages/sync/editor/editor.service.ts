import { useQuery } from '@tanstack/react-query';
import { HttpRequestError } from '@/lib/http';
import { validateProtocolExpression } from '@/pages/protocol/protocol.service';
import { getPoints } from '../sync.api';
import { SYNC_FORMULA_VARIABLES } from '../sync.schema';
import { syncKeys } from '../sync.service';

export function useSyncPoints(deviceId: string | undefined, options?: { enabled?: boolean }) {
    return useQuery({
        queryKey: syncKeys.points(deviceId ?? ''),
        queryFn: ({ signal }) => getPoints(deviceId ?? '', signal),
        enabled: !!deviceId && (options?.enabled ?? true),
        refetchOnWindowFocus: false,
    });
}
/**
 * 用后端表达式解析器校验同步公式（validate-expression）。只有公式被拒绝（400）才抛出；
 * 无协议查询权限或网络错误不阻止编辑，保存接口仍做最终校验。
 */
export async function validateSyncFormula(expression: string, signal?: AbortSignal): Promise<void> {
    try {
        await validateProtocolExpression(expression, SYNC_FORMULA_VARIABLES, signal);
    } catch (error) {
        if (error instanceof HttpRequestError && error.status === 400) throw error;
    }
}
