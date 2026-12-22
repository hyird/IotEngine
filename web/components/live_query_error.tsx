import { Button } from '@heroui/react/button';
import { Notice } from '@/components/ui/feedback';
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
        <Notice
            className="mb-3 shrink-0"
            type="error"
            showIcon
            title="实时连接已断开"
            description={error.message}
            action={
                <Button variant="outline" isPending={loading} onPress={() => void retry()}>
                    重新连接
                </Button>
            }
        />
    );
}
