import { _Future, _FutureWrapper, type Future, isFuture } from "./future.ts";

type Result<T> = [T | undefined, unknown];
type FutureCompatible<T> = Future<T> | Generator<FutureCompatible<any>, T, any>;
type WithFlags<T> = [FutureCompatible<T>, number];
type Yieldable<T> = FutureCompatible<T> | WithFlags<T>;
type Co<T, R> = Generator<Yieldable<T>, R, T | Result<T>>;
type Fn<Args extends unknown[], Ret> = (...args: Args) => Ret | FutureCompatible<Ret>

function isGeneratorObject<T>(x: any): x is Generator<any, T, any> {
    return Object.prototype.toString.call(x) === "[object Generator]";
}

function generatorToFuture<T>(gen: Generator<any, T, any>): Future<T> {
    return new _FutureWrapper<T>(new _Task(gen));
}

function futureCompatibleToFuture<T>(x: FutureCompatible<T>) {
    if (isFuture(x)) {
        return x;
    } else if (isGeneratorObject<T>(x)) {
        return generatorToFuture(x);
    } else {
        throw new TypeError;
    }
}

function yieldableToFuture<T>(x: Yieldable<T>) {
    let flags = 0;
    if (Array.isArray(x)) {
        [x, flags] = x;
    }
    x = futureCompatibleToFuture(x);
    return [x, flags] as const;
}

_FutureWrapper.prototype.then = function then<T, R>(
    this: _FutureWrapper<T>,
    onSuccess?: Fn<[T], R>,
    onFailure?: Fn<[unknown], R>,
    options: { cascade?: boolean, name?: string } = {}
) {
    const future = new _Future<R>(options.name || `${this.name}.then`);
    let cancelled = false;
    function bindCancel(x: Future<unknown>) {
        future.cancelHandler = x.cancelable
            ? options.cascade === false
                ? () => { }
                : (msg) => { cancelled = x.cancel(msg) }
            : undefined
    }
    function helper(fn: Fn<[unknown], R>, arg: unknown) {
        try {
            var ret = fn(arg);
        } catch (e) {
            future.abort(e);
            return;
        }
        if (isGeneratorObject<R>(ret)) {
            ret = generatorToFuture(ret);
        }
        if (isFuture<R>(ret)) {
            bindCancel(ret);
            ret.subscribe((v, e) => {
                if (cancelled) return;
                e == null ? future.settle(v) : future.abort(e);
            })
        } else {
            future.settle(ret)
        }
    }
    this.subscribe((v, e) => {
        if (cancelled) return;
        if (e == null) {
            if (typeof onSuccess !== "function") {
                future.settle(v as unknown as R);
            } else {
                helper(onSuccess, v);
            }
        } else {
            if (typeof onFailure !== "function") {
                future.abort(e);
            } else {
                helper(onFailure, e);
            }
        }
    });
    bindCancel(this);
    return new _FutureWrapper(future);
}

interface RunnerOptions {
    name?: string
}

const cancelWarning = "The whole task is cancelled, " +
    "but cleanup code use `yield` to perform async task or emit values. " +
    "It will be ignored, keeping coroutine never closed. " +
    "Try use `F_GUARD` flag to save important task, or make it disposable.";

class _Task<T, R> extends _Future<T> {
    generator: Co<T, R>
    currentTask?: Future<T>
    currentFlags = 0
    cancelHandler = () => {
        this.currentFlags & F_GUARD || this.currentTask?.cancel();
    }

    constructor(generator: Co<T, R>, options: RunnerOptions = {}) {
        super(options.name);
        this.generator = generator;
        this.step();
    }

    checkCancel() {
        if (!this.cancelled) return false;
        const { done } = this.generator.return(undefined!);
        if (!done) console.warn(cancelWarning);
        return true;
    }

    step(data?: T, error?: unknown) {
        if (this.checkCancel()) return;
        try {
            if (this.currentFlags & F_TRY) {
                var { value, done } = this.generator.next([data, error]);
            } else {
                var { value, done } = error == null ?
                    this.generator.next(data) : this.generator.throw(error);
            }
        } catch (e: unknown) {
            this.checkCancel() || this.abort(e);
            return;
        }
        if (done) {
            this.checkCancel() || this.settle(value as T);
            return;
        }
        [this.currentTask, this.currentFlags] = yieldableToFuture(value as Yieldable<T>);
        if (this.checkCancel()) {
            this.currentTask.mute();
            this.cancelHandler();
            return;
        }
        this.currentTask.subscribe(this.step.bind(this));
    }
}

/**
 * Start an async context
 * 
 * @example
 * function* fetchData(id) {
 *  const future = getDataSomehow(id);
 *  setTimeout(() => future.cancel(), 2000);
 *  return yield future;
 * }
 * 
 * run(function*() {
 *  while (true) {
 *    const id = yield inquire("UserID: ");
 *    const [data, err] = yield [fetchData(id), F_TRY]; // or use try-catch block
 *    if (err == null) {
 *      console.log("Get data:", data); break;
 *    } else if (err instanceof FutureCancel) {
 *      console.log("Wait too long");
 *    } else {
 *      console.log("Other error:", err);
 *    }
 *  }
 * });
 * 
 */
function run<T, R = void>(
    runnable: Co<T, R> | (() => Co<T, R>),
    options: RunnerOptions & { thisArg?: unknown } = {}
): Future<R> {
    if (typeof runnable === "function") {
        options.name ??= runnable.name;
        runnable = runnable.call(options.thisArg ?? this);
    }
    if (isGeneratorObject(runnable)) {
        // @ts-ignore
        return new _FutureWrapper<R>(new _Task(runnable, options));
    } else {
        throw new TypeError;
    }
}

export const
    F_TRY = 1,
    F_GUARD = 1 << 1
export type {
    Fn,
    Result,
    FutureCompatible,
    Co,
    RunnerOptions,
    WithFlags,
    Yieldable
}
export {
    _Task,
    cancelWarning,
    run,
    generatorToFuture,
    futureCompatibleToFuture,
    yieldableToFuture,
    isGeneratorObject
}