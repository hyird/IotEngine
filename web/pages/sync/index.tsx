import { PlusOutlined, ReloadOutlined } from '@ant-design/icons';
import { Button, Input, Pagination, Result } from 'antd';
import { HelpTip } from '@/components/help_tip';
import { PageContainer } from '@/components/page_container';
import { usePermission } from '@/hooks/use_permission';
import { SyncRuleModal } from './editor/sync_rule_modal';
import { useRuleEditor } from './editor/use_rule_editor';
import { SyncRuleTable } from './rules/sync_rule_table';
import { useRuleList } from './rules/use_rule_list';

const { Search } = Input;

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
                <>
                    <Search
                        allowClear
                        placeholder="搜索规则名称"
                        onChange={(event) => search(event.target.value)}
                        onSearch={search}
                        className="min-w-32 max-w-64 flex-[1_1_8rem]"
                    />
                    <HelpTip title="源点位值变化时按公式写入目标设备点位" />
                    <Button
                        className="ms-auto"
                        icon={<ReloadOutlined />}
                        loading={isFetching && !isLoading}
                        onClick={() => refetch()}
                    >
                        刷新
                    </Button>
                    {canAdd && (
                        <Button
                            type="primary"
                            icon={<PlusOutlined />}
                            onClick={() => editor.show(null)}
                        >
                            新增
                        </Button>
                    )}
                </>
            }
            footer={
                <Pagination
                    current={pagination.page}
                    pageSize={pagination.pageSize}
                    total={data?.total || 0}
                    showSizeChanger
                    showTotal={(total) => `共 ${total} 条`}
                    onChange={(page, pageSize) => setPagination({ page, pageSize })}
                />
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
