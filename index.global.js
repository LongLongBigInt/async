import { aborted, createFuture, delay, emit, F_GUARD, F_TRY, FutureCancel, gen, onUnhandledAbortion, ParallelRunner, run, settled, timeout } from "./index.ts"

globalThis.async = {
    future: createFuture,
    settled,
    aborted,
    run,
    parallel: (x) => new ParallelRunner(x),
    gen,
    emit,
    delay,
    timeout,
    FutureCancel,
    catch: onUnhandledAbortion,
    F_GUARD, F_TRY
};