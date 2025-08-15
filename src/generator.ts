import { type Future, createFuture, isFuture, settled } from "./future.ts"
import { type G1, type G2, type Options } from "./async.ts";

const _stopper = Symbol("stopper");
type Stopper<T> = { 
    value: T
}
export function stopped<T>(value: T) {
    const stopper = { value };
    Object.defineProperty(stopper, _stopper, {
        value: true,
        enumerable: false
    });
    return stopper;
}
function isStopper<T>(x: any): x is Stopper<T> {
    return x != null && typeof x === "object" && Reflect.has(x, _stopper);
}
export function genAsync<T, R, Args extends unknown[]>(
    fn: (...args: Args) => (G1<T, R> | G2<T, R>),
    options: Options & { args?: Args } = {}
) {
    const { args, thisArg, noncancellable, mute, errorAsValue } = options;
    let name = options.name || fn.name || "anonymous";
    let status: "BEFORE_START" | "RUNNING" | "YIELD" | "END" | "ERROR" = "BEFORE_START";
    let current: ReturnType<typeof createFuture<IteratorResult<T>>>;
    let cancelled = false;
    let currentTask: Future<T> | undefined;
    let generator = fn.call(thisArg ?? this, ...(args ?? []));
    function handleCancel() {
        status = "END";
        cancelled = true;
        currentTask?.cancel();
    }
    function next(value?: T, error?: unknown) {
        current = createFuture({ 
            name: `Generator[${name}].${error ? "throw" : "next"}`,
            noncancellable,
            mute
        });
        if (!noncancellable) 
            current.onCancel(handleCancel);
        status = "RUNNING";
        step(value, error);        
        return current.future;
    }
    function step(data?: T, error?: unknown) {
        // if cancelled, G will return at next possible moment
        if (cancelled) {
            generator.return(undefined!);
            return;
        }
        let ret: ReturnType<typeof generator.next>;
        try {
            if (errorAsValue) {
                ret = generator.next([data, error]);
            } else {
                ret = error ? generator.throw(error) : generator.next(data!);
            }
        } catch (e: unknown) {
            status = "ERROR";
            current.abort(e);
            return;
        }
        if (cancelled) {
            if (isFuture(ret.value)) {
                if (ret.value.status === "aborted") {
                    ret.value.onFinish(() => {});
                }
                ret.value.cancel();
            }
            generator.return(undefined!);
        } else if (ret.done) {
            current.settle({ value: ret.value, done: true });
        } else if (isStopper<T>(ret.value)) {
            status = "YIELD";
            const { value } = ret.value;
            current.settle({ value, done: false });
        } else {
            currentTask = (isFuture(ret.value) ? ret.value : settled(ret.value)) as Future<T>;
            currentTask.subscribe(step);
        }
    };
    return {
        get status() {
            return status;
        },
        next(value: T) {
            switch (status) {
                case "BEFORE_START":
                case "YIELD":
                    return next(value);
                case "RUNNING":
                    status = "ERROR";
                    throw new TypeError("Generator is already running");
                case "ERROR":
                case "END":
                    return settled({ value: undefined, done: true });
            }
        },
        throw(e: any) {
            switch (status) {
                case "BEFORE_START":
                case "ERROR":
                case "END":
                    status = "ERROR";
                    throw e;
                case "RUNNING":
                    status = "ERROR";
                    throw new TypeError("Generator is already running");
                case "YIELD":
                    return next(undefined, e);
            }
        },
        // return at next possible point
        // this method return a future to align with JavaScript behaviour
        return(ret: R) {
            switch (status) {
                case "RUNNING":
                    status = "ERROR";
                    throw new TypeError("Generator is already running");
                case "YIELD":
                    generator.return(ret);
                case "END":
                case "BEFORE_START":
                    status = "END"; // gothrough
                case "ERROR":
                    return settled({ value: ret, done: true });
            }
        },
    }
}
