import { Button } from '@heroui/react/button';
import { Plus, RefreshCw } from 'lucide-react';
import { HelpTip } from '@/components/help_tip';
import { PageContainer } from '@/components/page_container';
import { Result } from '@/components/ui/feedback';
import { SearchInput } from '@/components/ui/input';
import { Pagination } from '@/components/ui/pagination';
import { usePermission } from '@/hooks/use_permission';
import { SyncRuleModal } from './editor/sync_rule_modal';
import { useRuleEditor } from './editor/use_rule_editor';
import { SyncRuleTable } from './rules/sync_rule_table';
import { useRuleList } from './rules/use_rule_list';

export function SyncPage() {
    const canQuery = usePermission('iot:sync:query');
    const canAdd = usePermission('iot:sync:add');
    const canEdit = usePermission('iot:sync:edit');
    const canDelete = usePermission('iot:sync:delete');
    const list = useRuleList(canQuery);
    const {
        query: { data, isLoading, isFetching, refetch },
        pagination,
        setPagination,
        search,
    } = list;
    const editor = useRuleEditor();

    if (!canQuery) {
        return (
            <PageContainer>
                <Result
                    status="403"
                    title="无权限"
                    subTitle="您没有查询数据同步的权限，请联系管理员"
                />
            </PageContainer>
        );
    }

    return (
        <PageContainer
            header={
                <div className="flex flex-wrap items-center justify-between gap-3">
                    <div className="flex items-center gap-1.5">
                        <h2 className="m-0 text-lg font-semibold text-foreground">数据同步</h2>
                        <HelpTip title="源点位值变化时按公式写入目标设备点位" />
                    </div>
                    <div className="inline-flex flex-wrap items-center gap-2">
                        <SearchInput
                            allowClear
                            placeholder="搜索规则名称"
                            onChange={(event) => search(event.target.value)}
                            onSearch={search}
                            className="w-[240px] max-w-full"
                        />
                        <Button
                            variant="outline"
                            isPending={isFetching && !isLoading}
                            onPress={() => refetch()}
                        >
                            <RefreshCw size="1em" />
                            刷新
                        </Button>
                        {canAdd && (
                            <Button onPress={() => editor.show(null)}>
                                <Plus size="1em" />
                                新增
                            </Button>
                        )}
                    </div>
                </div>
            }
            footer={
                <div className="flex justify-end">
                    <Pagination
                        current={pagination.page}
                        pageSize={pagination.pageSize}
                        total={data?.total || 0}
                        showSizeChanger
                        showTotal={(total) => `共 ${total} 条`}
                        onChange={(page, pageSize) => setPagination({ page, pageSize })}
                    />
                </div>
            }
        >
            <SyncRuleTable
                list={list}
                canEdit={canEdit}
                canDelete={canDelete}
                onEdit={editor.show}
            />
            <SyncRuleModal editor={editor} />
        </PageContainer>
    );
}

export default SyncPage;
