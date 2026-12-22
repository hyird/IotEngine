import { useState } from 'react';
import type { Edge } from '../edge_node.types';

/** Keep the opening snapshot until the dialog has finished closing. */
export function useActionTarget<T = Edge.Node>() {
    const [target, setTarget] = useState<T>();
    const [open, setOpen] = useState(false);
    function show(value: T) {
        setTarget(value);
        setOpen(true);
    }
    return {
        target,
        show,
        modal: { open, onClose: () => setOpen(false), afterClose: () => setTarget(undefined) },
    };
}
