import { expect, test } from 'bun:test';
import { QueryClient } from '@tanstack/react-query';
import { Form } from 'antd';
import { renderToStaticMarkup } from 'react-dom/server';
import { resolveFormModalStyles } from '../web/components/form_modal';
import { HelpTip } from '../web/components/help_tip';
import { LiveQueryError } from '../web/components/live_query_error';
import { PageContainer } from '../web/components/page_container';
import { PointAccessFields } from '../web/pages/protocol/components/point_access_fields';
import { APP_PALETTE, appTheme } from '../web/config/theme';
import { snapshotCacheObserver } from '../web/hooks/use_snapshot_query';

test('PointAccessFields places visible switch in the first column when writable is hidden', () => {
    const readOnlyMarkup = renderToStaticMarkup(
        <Form>
            <PointAccessFields showWritable={false} />
        </Form>
    );
    expect(readOnlyMarkup).toContain('显示');
    expect(readOnlyMarkup).not.toContain('可写');
    expect(readOnlyMarkup).not.toContain('col-start-2');

    const writableMarkup = renderToStaticMarkup(
        <Form>
            <PointAccessFields showWritable />
        </Form>
    );
    expect(writableMarkup).toContain('可写');
    expect(writableMarkup).toContain('显示');
    expect(writableMarkup).toContain('sm:grid-cols-2');
});

test('PageContainer renders a flex-col body and LiveQueryError reserves bottom spacing', () => {
    const markup = renderToStaticMarkup(
        <PageContainer title="示例页面">
            <LiveQueryError error={new Error('连接中断')} retry={() => undefined} />
            <div className="min-h-0 flex-1 overflow-auto">内容区域</div>
        </PageContainer>
    );

    expect(markup).toContain('flex min-h-0 flex-1 flex-col overflow-hidden');
    expect(markup).toContain('mb-3 shrink-0');
    expect(markup).toContain('实时连接已断开');
});

test('FormModal lets caller styles override defaults and uses maxHeight instead of fixed height', () => {
    const token = { colorBgContainer: '#ffffff', colorSplit: '#f0f0f0' };
    const customStyles = resolveFormModalStyles(
        {
            container: { height: 'min(720px, 90dvh)' },
            body: { overflow: 'hidden', padding: 12 },
        },
        token
    ) as Record<string, Record<string, unknown>>;
    expect(customStyles.container.maxHeight).toBe('min(720px, 90dvh)');
    expect(customStyles.container.height).toBe('min(720px, 90dvh)');
    expect(customStyles.body.overflow).toBe('hidden');
    expect(customStyles.body.padding).toBe(12);

    const compactStyles = resolveFormModalStyles(undefined, token) as Record<
        string,
        Record<string, unknown>
    >;
    expect(compactStyles.container.height).toBeUndefined();
    expect(compactStyles.container.maxHeight).toBe('min(720px, 90dvh)');
    expect(compactStyles.body.overflowY).toBe('auto');
});

test('QueryClient invalidateQueries settlement waits for active refetch before resolving', async () => {
    const queryClient = new QueryClient();
    let releaseRefetch!: () => void;
    let value = 'old';
    const refetched = new Promise<void>((resolve) => {
        releaseRefetch = resolve;
    });

    await queryClient.prefetchQuery({
        queryKey: ['demo-list'],
        queryFn: async () => value,
    });
    const unsubscribe = queryClient.getQueryCache().subscribe(() => undefined);
    const observerPromise = queryClient.fetchQuery({
        queryKey: ['demo-list'],
        queryFn: async () => {
            await refetched;
            return value;
        },
        staleTime: 0,
    });
    value = 'new';
    let settled = false;
    const invalidation = Promise.allSettled([
        queryClient.invalidateQueries({ queryKey: ['demo-list'] }),
    ]).then(() => {
        settled = true;
    });

    await Promise.resolve();
    expect(settled).toBe(false);
    releaseRefetch();
    await Promise.all([observerPromise, invalidation]);
    expect(settled).toBe(true);
    expect(queryClient.getQueryData(['demo-list'])).toBe('new');
    unsubscribe();
    queryClient.clear();
});

test('appTheme exposes unified Slate neutrals and single precision cobalt accent', () => {
    expect(appTheme.token?.colorPrimary).toBe(APP_PALETTE.primary);
    expect(appTheme.token?.colorBgLayout).toBe(APP_PALETTE.canvas);
    expect(appTheme.token?.colorText).toBe(APP_PALETTE.textPrimary);
    expect(appTheme.token?.colorText).not.toBe('#000000');
});

test('HelpTip renders an accessible question-circle button with tooltip label', () => {
    const markup = renderToStaticMarkup(<HelpTip title="选择节点筛选直属部门" />);
    expect(markup).toContain('aria-label="选择节点筛选直属部门"');
    expect(markup).toContain('anticon-question-circle');
});

test('snapshotCacheObserver keeps latest realtime value across streamKey re-subscriptions on one cache key', () => {
    const queryClient = new QueryClient();
    const stableKey = ['devices', 'realtime'] as const;
    const status = { received: () => {}, error: () => {} };
    const beforeCommand = snapshotCacheObserver<{ list: { id: string; value: number }[] }>(
        queryClient,
        stableKey,
        status
    );
    beforeCommand.next({ list: [{ id: 'dev-1', value: 0 }] });
    expect(queryClient.getQueryData(stableKey)).toEqual({ list: [{ id: 'dev-1', value: 0 }] });

    // Simulate commandIds stream pushing updated value 1 into the same stable cache key.
    const duringCommand = snapshotCacheObserver<{ list: { id: string; value: number }[] }>(
        queryClient,
        stableKey,
        status
    );
    duringCommand.next({ list: [{ id: 'dev-1', value: 1 }] });

    // After command completes and commandIds resets to [], reading the stable key stays at 1 (no 1->0->1 bounce).
    expect(queryClient.getQueryData(stableKey)).toEqual({ list: [{ id: 'dev-1', value: 1 }] });
    queryClient.clear();
});
