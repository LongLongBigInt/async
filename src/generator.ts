import { type Future, _Future, _FutureWrapper, aborted, settled } from "./future.ts";
import type { RunnerOptions, Result, Yieldable } from "./task.ts";
import { F_TRY, F_GUARD, yieldableToFuture, cancelWarning } from "./task.ts";

const _value = Symbol("value yield");
interface Emitter<T> {}
export function emit<T>(value: T): Emitter<T> {
    return Object.create(null, {
        [_value]: { enumerable: false, value }
    });
}
function isEmitter<T>(value: any): value is Emitter<T> {
    return value && typeof value === 'object' && Reflect.has(value, _value);
}

export interface IAsyncGenerator<TEmit, TReturn, TNext> {
    next(value?: TNext): Future<IteratorResult<TEmit, TReturn>>;
    throw(e: unknown): Future<IteratorResult<TEmit, TReturn>>;
    return(ret: TReturn): Future<IteratorResult<TEmit, TReturn>>;
}

export type Gen<TEmit, TReturn, TNext, TFuture> = Generator<
    Yieldable<TFuture> | Emitter<TEmit>, 
    TReturn, 
    TNext | TFuture | Result<TFuture>
>;

export class AsyncGenerator<TEmit, TReturn, TNext, TFuture> 
    implements IAsyncGenerator<TEmit, TReturn, TNext> 
{
    [Symbol.toStringTag] = "AsyncGenerator"
    #status: "suspended" | "running" | "closed" = "suspended"
    #queue: [
        _Future<IteratorResult<TEmit, TReturn>>, 
        TNext | TReturn | unknown, 
        "next" | "return" | "throw"
    ][] = []
    #currentTask?: Future<TFuture>
    #currentFlags = 0
    #generator: Gen<TEmit, TReturn, TNext, TFuture>
    #cancelled = false
    #options: RunnerOptions

    constructor(
        generator: Gen<TEmit, TReturn, TNext, TFuture>, 
        options: RunnerOptions = {}
    ) {
        this.#generator = generator;
        this.#options = options;
    }

    #shift() {
        console.assert(this.#queue.length > 0);
        return this.#queue.shift()[0];
    }

    #cancel() {
        this.#cancelled = true;
        (this.#currentFlags & F_GUARD) || this.#currentTask?.cancel();
        this.#close();
    }

    #checkCancel() {
        if (!this.#cancelled) return false;
        const { done } = this.#generator.return(undefined);
        if (!done) console.warn(cancelWarning);
        return true;
    }

    #close() {
        this.#queue.forEach(([future]) => 
            future.cancelled || future.settle({ done: true, value: undefined }));
        this.#queue.length = 0;
        this.#status = "closed";
    }

    #yield(value: TEmit) {
        this.#shift().settle({ done: false, value });
        if (this.#queue.length) {
            this.#step();
        } else {
            this.#status = "suspended";
        }
    }

    #step() {
        const [fut, value, op] = this.#queue[0];
        if (fut.cancelled) this.#cancel();
        switch (op) {
            case "next": this.#_step(value as TNext); break;
            case "throw": this.#_step(undefined, value); break;
            case "return": this.#_step(value as TReturn, undefined, true); break;
        }
    }

    #_step(data?: TNext | TFuture | TReturn, error?: unknown, ret = false) { 
        const taskDriven = !!this.#currentTask;
        this.#currentTask = undefined;
        try {
            if (ret) {
                var { value, done } = this.#generator.return(data as TReturn); 
            } else if (taskDriven && (this.#currentFlags & F_TRY)) {
                var { value, done } = this.#generator.next([data, error] as Result<TFuture>);
            } else {
                var { value, done } = error == null 
                    ? this.#generator.next(data as TFuture | TNext) 
                    : this.#generator.throw(error);
            }
        } catch (e: unknown) {
            if (this.#checkCancel()) return;
            this.#shift().abort(e);
            this.#close();
            return;
        }
        if (done) {
            if (this.#checkCancel()) return;
            this.#shift().settle({ done, value: value as TReturn });
            this.#close();
            return;
        }
        if (isEmitter(value)) {
            if (this.#checkCancel()) return;
            this.#yield(value[_value]);
            return;
        }
        [this.#currentTask, this.#currentFlags] = yieldableToFuture(value as Yieldable<TFuture>);
        if (this.#checkCancel()) {
            this.#currentTask.mute();
            (this.#currentFlags & F_GUARD) || this.#currentTask.cancel();
            return;
        }
        this.#currentTask.subscribe((v, e) => {
            if (this.#checkCancel()) return;
            // if (this.#currentFlags & F_EMIT) {
            //     if (this.#currentFlags & F_TRY)
            //         // @ts-ignore
            //         this.#yield([v, e]);
            //     else if (e != null)
            //         this.#shift().abort(e);
            //     // @ts-ignore
            //     else this.#yield(v);
            // } else {
                this.#_step(v, e);
            // }
        });
    }

    #_next(op: keyof IAsyncGenerator<TEmit, TReturn, TNext>, value: unknown)
        : Future<IteratorResult<TEmit, TReturn>> {
        switch (this.#status) {
            case "closed":
                return op === "throw" ? aborted(value) : settled({ done: true, value: undefined });                
            case "suspended":
                if (!this.#queue.length) {
                    queueMicrotask(() => { 
                        if (this.#cancelled) return;
                        this.#status = "running";
                        this.#step();
                    });
                } // fallthrough
            case "running":
                const _future = new _Future<IteratorResult<TEmit, TReturn>>(
                    `${this.#options.name || "generator"}.${op}`);
                // if (!this.#options.noncancellable) {
                _future.onCancel(() => {
                    if (_future === this.#queue[0]?.[0]) this.#cancel();
                });
                // }
                this.#queue.push([_future, value, op]);
                return new _FutureWrapper(_future);
        }
    }

    next(value?: TNext) {
        return this.#_next("next", value);
    }

    throw(error?: unknown) {
        return this.#_next("throw", error ?? new Error);
    }

    return(value?: TReturn) {
        return this.#_next("return", value);
    }
}

/**
 * Create an async generator
 * 
 * @example
 * function* helper(para) {
 *   while (para.hasNextLine()) {
 *     const buf = yield para.nextLine();
 *     yield emit(buf.toString());
 *   }
 * }
 * 
 * function* readByLine(article) {
 *   for (const para of article) {
 *     console.log("reading", para.name);
 *     yield* helper(para);
 *   }
 * }
 * 
 * run(function*() {
 *   const g = gen(readByLine, articleObj);
 *   while (true) {
 *      const { done, value } = yield g.next();
 *      if (done) break;
 *      console.log(value);
 *   }
 * })
 */
export function gen<Args extends unknown[], TEmit, TReturn, TNext, TFuture>(
    f: (...args: Args) => Gen<TEmit, TReturn, TNext, TFuture>, ...args: Args
) {
    return new AsyncGenerator(f(...args), { name: f.name });    
}

