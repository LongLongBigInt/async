import { aborted, createFuture, delay, emit, F_EMIT, F_GUARD, F_TRY, gen, ParallelRunner, run, settled, timeout } from "./index.ts"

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
    F_EMIT, F_GUARD, F_TRY
};