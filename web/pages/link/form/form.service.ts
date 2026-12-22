import { useQuery } from '@tanstack/react-query';
import { useSaveMutation } from '@/hooks/use_mutation';
import { create, getEnums, update } from '../link.api';
import { linkQueryKeys } from '../link.service';
import type { Link } from '../link.types';

export function useLinkEnums(options?: { enabled?: boolean }) {
    return useQuery({
        queryKey: linkQueryKeys.enums,
        queryFn: ({ signal }) => getEnums(signal),
        enabled: options?.enabled ?? true,
        staleTime: Number.POSITIVE_INFINITY,
    });
}
export function useLinkSave() {
    return useSaveMutation<
        Link.SaveDto & {
            id?: string;
        },
        Link.SaveDto,
        Link.SaveDto
    >({
        createFn: create,
        updateFn: update,
        toUpdatePayload: ({ id: _id, ...data }) => data,
        createMessage: '保存成功',
        updateMessage: '保存成功',
        invalidateKeys: [linkQueryKeys.options],
    });
}
