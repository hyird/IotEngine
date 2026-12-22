import { useMutationWithMessage } from '@/hooks/use_mutation';
import * as api from '../protocol.api';
import { protocolQueryKeys } from '../protocol.service';
import type { Dlt645PointCreateDto } from './industrial.types';

export function useDlt645PointCreate() {
    return useMutationWithMessage({
        mutationFn: ({ id, point }: { id: string; point: Dlt645PointCreateDto }) =>
            api.createDlt645Point(id, point),
        successMessage: '新增点位成功',
        invalidateKeys: [protocolQueryKeys.all],
    });
}
