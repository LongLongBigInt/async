export interface Future<T> {
    readonly name: string;
    readonly status: FutureStatus;
    readonly cancelable: boolean;
    mute(): void;
    subscribe(f: Subscription<T>): void;
    cancel(message?: string, value?: T): boolean;
    then<R>(
        onSuccess?: (value: T) => R | Future<R>, 
        onFailure?: (error: unknown) => R | Future<R>
    ): Future<R>
}
type FutureStatus = "pending" | "settled" | "aborted";
type Subscription<T> = (value?: T, error?: unknown) => void;
type CancelHandler<T> = (message?: string, fallback?: T) => T | void;

export class _Future<T> {
    name: string;
    value: T | undefined;
    error: unknown;
    cancelled = false;
    status: FutureStatus = "pending";
    handled: boolean;
    cancelHandler: CancelHandler<T> | undefined;
    subscriptions: Subscription<T>[] = [];

    constructor(name?: string) {
        this.name = name;
    }

    private triggerSubscriptions() {
        for (const f of this.subscriptions) {
            f(this.value, this.error);
        }
        this.subscriptions.length = 0;
    }

    use(other: Future<T>) {
        if (this.status !== "pending")
            throw new Error("Call use on a finished future " + this.name);
        other.subscribe((v, e) => {
            e == null ? this.settle(v) : this.abort(e);
        })
    }

    settle(data?: T) {
        if (this.status !== "pending")
            throw new Error("Settle finished future " + this.name);
        this.value = data;
        this.status = "settled";
        queueMicrotask(() => this.triggerSubscriptions());
    }

    abort(err?: unknown) {
        if (this.status !== "pending")
            throw new TypeError("Abort finished future " + this.name);
        if (err == null)
            err = new Error;
        this.error = err;
        this.status = "aborted";
        queueMicrotask(() => {
            if (this.handled) {
                this.triggerSubscriptions();
            } else if (typeof _globalHandler === "function") {
                _globalHandler(err);
            } else {
                throw new UnhandleFutureAbortion(
                    `Future ${this.name} aborted but not handled`,
                    { cause: err }
                );
            }
        });
    }

    /**
     * @deprecated
     * use `future.cancelhandler = fn` instead
     */
    onCancel(f: CancelHandler<T>) {        
        if (this.status !== "pending")
            throw new TypeError("Cannot add cancel handler to finished future " + this.name);
        this.cancelHandler = f;
    }

    subscribe(f: Subscription<T>) {
        this.handled = true;
        if (this.status !== "pending") {
            queueMicrotask(() => f(this.value, this.error));
        } else {
            this.subscriptions.push(f);
        }
    }

    cancel(message?: string, fallback?: T): boolean {
        if (this.status !== "pending" || typeof this.cancelHandler !== "function")
            return false;
        const e = new FutureCancel<T>(message);
        e.fallback = fallback;
        this.error = e;
        this.status = "aborted";
        this.cancelled = true;
        const ret = this.cancelHandler?.(message, fallback) as T;
        this.cancelHandler = undefined;
        this.value = fallback ?? ret;
        queueMicrotask(() => this.triggerSubscriptions());
        return true;
    }
    
}

export class _FutureWrapper<T> implements Future<T> {
    [Symbol.toStringTag] = "Future"

    #future: _Future<T>;

    get name() { 
        return this.#future.name || "[anonymous]"; 
    }
    get status() { 
        return this.#future.status; 
    }
    get cancelable() { 
        return typeof this.#future.cancelHandler === "function";
    }

    constructor(internalFuture: _Future<T>) {
        this.#future = internalFuture;
    }

    /* flat map, JS await compatible */
    then<R>(
        onSuccess?: (value: T) => R | Future<R>, 
        onFailure?: (error: unknown) => R | Future<R>
    ): Future<R> {
        const future = new _Future<R>(`${this.name}.then`)
        function helper(fn: Function, arg: unknown) {
            try {
                var ret = fn(arg);
            } catch (e) {
                future.abort(e ?? new Error);
                return;
            }
            if (isFuture<R>(ret)) {
                future.use(ret);
            } else {
                future.settle(ret)
            }   
        }
        this.#future.subscribe((v, e) => {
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
        })
        return new _FutureWrapper(future);
    }

    mute() {
        this.#future.handled = true;
    }

    subscribe(f: Subscription<T>) {
        return this.#future.subscribe(f);
    }

    cancel(message?: string, fallback?: T): boolean {
        return this.#future.cancel(message, fallback);
    }
}

export function settled<T>(value: T): Future<T> {
    const _future = new _Future<T>;
    _future.value = value;
    _future.status = "settled";
    return new _FutureWrapper(_future);
}

export function aborted<T>(error?: unknown): Future<T> {
    const _future = new _Future<T>;
    _future.error = error;
    _future.status = "aborted";
    return new _FutureWrapper(_future);
}

let _globalHandler: (error: unknown) => void;

export function onUnhandledAbortion(fn: typeof _globalHandler) {
    _globalHandler = fn;
}

export class FutureCancel<T> extends Error {
    name = "FutureCancel";
    fallback: T;
}

class UnhandleFutureAbortion extends Error {
    name = "UnhandleFutureAbortion";
}

export function isFuture<T>(obj: any): obj is Future<T> {
    return obj != null && typeof obj === "object" && obj instanceof _FutureWrapper;
}

/**
 * Create a future object
 * 
 * @example
 * function fread(fd, size, position = null) {
    const { future, settle, abort } = createFuture("fread");
    const data = Buffer.alloc(size);
    read(fd, data, 0, size, position, (err, byteRead) => {
        if (err) {
            abort(new Error("fail to read file", { cause: err }));
        } else {
            settle({ byteRead, data });
        }
    }); 
    return future;   
 * }
 */
export function createFuture<T>(name?: string): {
    future: Future<T>,
    settle: (data?: T) => void,
    abort: (error?: unknown) => void,
    onCancel: (f: CancelHandler<T>) => void;
} {
    const _future = new _Future<T>(name);
    return {
        future: new _FutureWrapper<T>(_future),
        settle: _future.settle.bind(_future),
        abort: _future.abort.bind(_future),
        onCancel: _future.onCancel.bind(_future)
    };
}

/**
 * Another way to create a future
 * 
 */
export function createFuture1<T>(
    fn: (
        settle: (data?: T) => void,
        abort: (error?: unknown) => void,
    ) => CancelHandler<T> | void
) {
    const _future = new _Future<T>
    _future.cancelHandler = fn(
        v => _future.settle(v), 
        e => _future.abort(e)
    ) as unknown as CancelHandler<T>
    return new _FutureWrapper(_future)
}