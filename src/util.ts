import { createFuture } from "./future.ts" 

export { delay, timeout }

function delay<T>(ms: number, data?: T) {
    const { onCancel, settle, future } = createFuture<T>("delay");
    const timer = setTimeout(settle, ms, data);
    onCancel(() => clearTimeout(timer));
    return future;
}

function timeout(ms: number, error?: unknown) {
    const { onCancel, abort, future } = createFuture<void>("timeout");
    const timer = setTimeout(abort, ms, error);
    onCancel(() => clearTimeout(timer));
    return future;
}