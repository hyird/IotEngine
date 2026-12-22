import { Button, Input, Pagination, Result, Tag } from 'antd';
import { LiveQueryError } from '@/components/live_query_error';
import { PageContainer } from '@/components/page_container';
import { usePermissions } from '@/hooks/use_permission';
import { LinkFormModal } from './form/link_form_modal';
import { useLinkEditor } from './form/use_link_editor';
import { LinkTable } from './list/link_table';
import { useLinkOverview } from './list/use_link_overview';

const { Search } = Input;

export function IotLinkPage() {
    const { has } = usePermissions();
    const canQuery = has('iot:link:query');
    const canAdd = has('iot:link:add');
    const canEdit = has('iot:link:edit');
    const canDelete = has('iot:link:delete');
    const { list, publicIp, pagination, setPagination, doSearch, debouncedSearch } =
        useLinkOverview(canQuery);
    const { data, isLoading, error, connectionError, refetch, isFetching } = list;
    const editor = useLinkEditor(canQuery);
    if (!canQuery)
        return (
            <PageContainer>
                <Result
                    status="403"
                    title="无权限"
                    subTitle="您没有查询链路列表的权限，请联系管理员"
                />
            </PageContainer>
        );
    return (
        <PageContainer
            header={
                <>
                    <Search
                        allowClear
                        className="min-w-36 max-w-64 flex-[1_1_9rem]"
                        placeholder="链路名称 / IP地址"
                        onChange={(event) => debouncedSearch(event.target.value)}
                        onSearch={doSearch}
                    />
                    {publicIp?.ip && <Tag color="blue">公网 IP: {publicIp.ip}</Tag>}
                    {canAdd && (
                        <Button
                            className="ms-auto"
                            type="primary"
                            onClick={() => editor.show(null)}
                        >
                            新建链路
                        </Button>
                    )}
                </>
            }
            footer={
                <Pagination
                    current={pagination.page}
                    pageSize={pagination.pageSize}
                    total={data?.total ?? 0}
                    showSizeChanger
                    showTotal={(total, range) => `${range[0]}-${range[1]} / 共 ${total} 条`}
                    onChange={(page, pageSize) => setPagination({ page, pageSize })}
                />
            }
        >
            <LiveQueryError error={error ?? connectionError} retry={refetch} loading={isFetching} />
            <LinkTable
                items={data?.list}
                loading={isLoading}
                canEdit={canEdit}
                canDelete={canDelete}
                onEdit={editor.show}
            />
            <LinkFormModal editor={editor} />
        </PageContainer>
    );
}

export default IotLinkPage;
