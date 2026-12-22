import { DebugOperationError } from '@/lib/edge_debug_connection';
import { refreshSession } from '@/lib/http';
import { getMessageInstance } from '@/providers/message_context_bridge';
import { useAuthStore } from '@/store/auth_store';
import {
    authenticateDebugConnection,
    configureDebugErrorNotification,
    edgeDebugConnection,
} from '../edge_node.api';

async function restoreDebugConnectionSession(): Promise<void> {
    const token = useAuthStore.getState().token;
    if (!token) return;
    try {
        await authenticateDebugConnection(token);
    } catch (error) {
        if (useAuthStore.getState().token !== token) throw error;
        if (
            error instanceof DebugOperationError &&
            error.code === 11005 &&
            (await refreshSession())
        )
            return;
        if (
            error instanceof DebugOperationError &&
            (error.code === 11004 || error.code === 11005 || error.code === 11006)
        )
            useAuthStore.getState().clearAuth();
        throw error;
    }
}

configureDebugErrorNotification((message) => {
    void getMessageInstance()?.error(message);
});
edgeDebugConnection.configureSessionRestore(restoreDebugConnectionSession);
