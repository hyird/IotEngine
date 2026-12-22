import { expect, test } from 'bun:test';
import { QueryClient } from '@tanstack/react-query';
import { protocolQueryKeys } from '../../../web/pages/protocol/protocol.service';
import type {
    ProtocolConfigItem,
    ProtocolConfigPageParams,
} from '../../../web/pages/protocol/protocol.types';

test('全量配置跨页复用，切换协议后缓存和失效范围相互隔离', async () => {
    const client = new QueryClient();
    const page: ProtocolConfigPageParams<'ExternalIO'> = {
        protocol: 'ExternalIO',
        page: 1,
        pageSize: 1,
    };
    const next = { ...page, page: 2, pageSize: 20 };
    const configs: ProtocolConfigItem<'ExternalIO'>[] = ['A', 'B'].map((id) => ({
        id,
        name: id,
        protocol: 'ExternalIO',
        enabled: true,
        config: { points: [] },
    }));
    try {
        const selected = protocolQueryKeys.full({ protocol: 'ExternalIO' });
        const other = protocolQueryKeys.full({ protocol: 'S7' });
        client.setQueryData(protocolQueryKeys.full(page), configs);
        client.setQueryData(other, []);

        expect(client.getQueryData(protocolQueryKeys.full(next))).toBe(configs);
        expect(client.getQueryData(selected)).toBe(configs);
        expect(client.getQueryData(protocolQueryKeys.full())).toBeUndefined();
        expect(client.getQueryData(other)).toEqual([]);

        await client.invalidateQueries({ queryKey: selected });
        expect(client.getQueryState(protocolQueryKeys.full(page))?.isInvalidated).toBe(true);
        expect(client.getQueryState(other)?.isInvalidated).toBe(false);
    } finally {
        client.clear();
    }
});
