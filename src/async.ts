import { createFuture, isFuture, settled, type Future } from "./future.ts";

type Result<T> = [T | undefined, unknown | undefined];
export type G1<T, R> = Generator<T | Future<T>, R, T>;
export type G2<T, R> = Generator<T | Future<T>, R, Result<T>>;

export type Options = {
    name?: string,
    noncancellable?: boolean,
    thisArg?: unknown,
    mute?: boolean,
    errorAsValue?: boolean
}

export function async<T, R, Args extends unknown[]>(
    fn: (...args: Args) => (G1<T, R> | G2<T, R>),
    options: Options = {}
) {
    return function (...args: Args) {
        return runAsync(fn, { args, thisArg: this, ...options })
    }
}

export function runAsync<
    T, R,
    Args extends unknown[]
>(
    fn: (...args: Args) => (G1<T, R> | G2<T, R>),
    options: Options & { args?: Args } = {}
) {
    const { args, thisArg, name, noncancellable, mute, errorAsValue } = options;
    const { future, settle, abort, onCancel } = createFuture<R>({
        name: name || fn.name, mute, noncancellable
    });
    let currentTask: Future<T> | undefined;
    let cancelled = false;
    let generator = fn.call(thisArg ?? this, ...(args ?? []));;
    if (!noncancellable) {
        onCancel(() => {
            cancelled = true;
            currentTask?.cancel(`External future ${future.name} cancellation`);
        });
    }
    function step(value?: T, error?: unknown) {
        if (cancelled) {
            generator.return(undefined!);
            return;
        }
        let ret: ReturnType<typeof generator.next>;
        try {
            if (errorAsValue) {
                ret = generator.next([value, error]);
            } else {
                ret = error ? generator.throw(error) : generator.next(value!);
            }
        } catch (e: unknown) {
            abort(e);
            return;
        }
        // if generator itself called `cancel`
        if (cancelled) {
            // future status is aborted
            // the return value has to be omitted
            if (ret.done) return;
            if (isFuture(ret.value)) {
                if (ret.value.status === "aborted") {
                    // prevent unhandled abortion error
                    ret.value.onFinish(() => {});
                }
                // whatever the status, cancellation is okay
                ret.value.cancel();
            }
            generator.return(undefined!);
            return;
        }
        if (ret.done) {
            settle(ret.value);
        } else {
            currentTask = isFuture(ret.value) ? ret.value : settled(ret.value);
            currentTask.subscribe(step);
        }
    };
    step();
    return future;
}
