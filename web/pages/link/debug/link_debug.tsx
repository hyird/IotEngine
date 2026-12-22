import { useEffect, useRef } from 'react';
import { PacketDebugPanel } from '@/components/packet_debug_panel';
import type { Link } from '../link.types';
import { useLinkDebug } from './debug.service';

export function LinkDebug({
    item,
    open,
    onOpen,
    onClose,
}: {
    item: Link.Item;
    open: boolean;
    onOpen: () => void;
    onClose: () => void;
}) {
    const { packets, toggle } = useLinkDebug(item.id, open && item.debug_enabled === true);
    const onCloseRef = useRef(onClose);
    onCloseRef.current = onClose;
    useEffect(() => {
        if (!open) return;
        return () => onCloseRef.current();
    }, [open]);
    return (
        <PacketDebugPanel
            scope="link"
            protocol={item.protocol}
            title={`链路调试 · ${item.name}`}
            enabled={item.debug_enabled === true}
            open={open}
            pending={toggle.isPending}
            loading={packets.isLoading}
            error={packets.error}
            connectionError={packets.connectionError}
            retry={packets.refetch}
            acquisitions={packets.data}
            onToggle={() => toggle.mutate(!item.debug_enabled)}
            onOpen={onOpen}
            onClose={onClose}
        />
    );
}
