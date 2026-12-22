import { Alert, Button } from 'antd';

export function LiveQueryError({
    error,
    retry,
    loading = false,
}: {
    error?: Error | null;
    retry: () => unknown;
    loading?: boolean;
}) {
    if (!error) return null;
    return (
        <Alert
            className="mb-3 shrink-0"
            type="error"
            showIcon
            title="实时连接已断开"
            description={error.message}
            action={
                <Button loading={loading} onClick={() => void retry()}>
                    重新连接
                </Button>
            }
        />
    );
}
