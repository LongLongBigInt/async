type FutureStatus = "pending" | "settled" | "aborted";

export interface FutureOptions {
    name?: string;
    mute?: boolean;
    noncancellable?: boolean;
}
export interface Future<T> {
    readonly name: string;
    readonly status: FutureStatus;
    subscribe(f: (value?: T, error?: unknown) => void): boolean;
    cancel(message?: string, fallback?: T): boolean;
    catch(fn: (err: unknown, fallback?: T) => T | Future<T>): Future<T>;
}

export class FutureCancel extends Error {
    name = "FutureCancel";
}

export class UnhandleFutureAbortion extends Error {
    name = "UnhandleFutureAbortion";
}

export function isFuture<T>(obj: any): obj is Future<T> {
    return obj != null && typeof obj === "object" && obj instanceof _FutureWrapper;
}

class _Future<T> {
    #value: T | undefined;
    #error: unknown;
    #status: FutureStatus = "pending";
    #everCaught: boolean;
    #cancelHandler: (() => T | void) | undefined;
    #subscriptions: ((value?: T, error?: unknown) => void)[] = [];
    #options: FutureOptions

    get name() {
        return this.#options.name || "[anonymous]"
    }

    get status() {
        return this.#status
    }
    constructor(options: FutureOptions = {}) {
        this.#options = options;
        this.#everCaught = !!options.mute;
    }

    private triggerSubscriptions() {
        for (const f of this.#subscriptions) {
            f(this.#value, this.#error);
        }
        this.#subscriptions.length = 0;
    }

    settle(data?: T) {
        if (this.#status !== "pending")
            throw new Error("Settle finished future " + this.name);
        this.#value = data;
        this.#status = "settled";
        queueMicrotask(() => this.triggerSubscriptions());
    }

    abort(err?: unknown) {
        if (this.#status !== "pending")
            throw new Error("Abort finished future " + this.name);
        this.#error = err;
        this.#status = "aborted";
        queueMicrotask(() => {
            if (this.#everCaught) {
                this.triggerSubscriptions();
            } else {
                throw new UnhandleFutureAbortion(
                    `Future ${this.name} aborted but not handled`,
                    { cause: err }
                );
            }
        });
    }

    onCancel(f: () => T | void) {
        if (this.#options.noncancellable)
            throw new Error("Cannot add cancel handler to noncancellable future " + this.name);
        if (this.#status !== "pending")
            throw new Error("Cannot add cancel handler to finished future " + this.name);
        this.#cancelHandler = f;
    }

    subscribe(f: (value?: T, error?: unknown) => void): boolean {
        this.#everCaught = true;
        if (this.#status !== "pending") {
            queueMicrotask(() => f(this.#value, this.#error));
            return true;
        }
        this.#subscriptions.push(f);
        return false;
    }

    cancel(message?: string, fallback?: T): boolean {
        if (this.#status !== "pending" || this.#options.noncancellable)
            return false;
        this.#error = new FutureCancel(message);
        this.#status = "aborted";
        this.#value = fallback ?? (this.#cancelHandler?.() as T | undefined);
        queueMicrotask(() => this.triggerSubscriptions());
        return true;
    }

    catch(fn: (err: unknown, fallback?: T) => T | Future<T>) {
        const { future: successor, settle, abort } = createFuture({
            name: `catch ${this.name}`,
            mute: this.#options.mute,
            noncancellable: this.#options.noncancellable
        });
        this.subscribe((value, err) => {
            if (!err) {
                settle(value);
                return;
            }
            let ret: T | Future<T>;
            try {
                ret = fn(err, value);
            } catch (e) {
                abort(e);
                return;
            }
            if (isFuture(ret)) {
                ret.subscribe((v, e) => {
                    if (e) {
                        abort(e);
                    } else {
                        settle(v);
                    }
                });
            } else {
                settle(ret);
            }
        });
        return successor;
    }
}

class _FutureWrapper<T> implements Future<T> {
    #future: _Future<T>;

    constructor(internalFuture: _Future<T>) {
        this.#future = internalFuture;
    }

    get name() { return this.#future.name; }
    get status() { return this.#future.status; }

    subscribe(f: (value?: T, error?: unknown) => void): boolean {
        return this.#future.subscribe(f);
    }

    cancel(message?: string, fallback?: T): boolean {
        return this.#future.cancel(message, fallback);
    }

    catch(fn: (err: unknown, fallback?: T) => any): Future<any> {
        return this.#future.catch(fn);
    }
}

export function createFuture<T>(options: FutureOptions = {}) {
    const _future = new _Future<T>(options);
    return {
        future: new _FutureWrapper<T>(_future),
        settle: _future.settle.bind(_future),
        abort: _future.abort.bind(_future),
        onCancel: _future.onCancel.bind(_future)
    };
}

export function settled<T>(value: T, name?: string) {
    const { future, settle } = createFuture<T>({ name });
    settle(value);
    return future;
}

export function aborted<T>(error?: unknown, mute: boolean = false, name?: string) {
    const { future, abort } = createFuture<T>({ name, mute });
    abort(error);
    return future;
}