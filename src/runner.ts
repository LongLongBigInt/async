import type { Future } from "./future.ts";
import type { FutureCompatible } from "./task.ts";
import { _Future, _FutureWrapper, settled } from "./future.ts";
import { futureCompatibleToFuture } from "./task.ts";

type OrderType = "finished" | "settled" | "aborted";
export type ParallelRunnerResult<T> = [number, T, unknown][];
export class ParallelRunner<T> implements Iterable<Future<T>> {
    futures: readonly Future<T>[]
    finished: number[] = []
    settled: number[] = []
    aborted: number[] = []
    #queue: [OrderType, number, _Future<T>][] = []
    #results: ParallelRunnerResult<T>
    #ntotal: number

    get done() {
        return this.finished.length === this.#ntotal;
    }

    constructor(tasks: FutureCompatible<T>[]) {
        let n = this.#ntotal = tasks.length;
        this.#results = new Array(n);
        this.futures = tasks.map(futureCompatibleToFuture);
        this.futures.forEach((future, i) => {
            future.subscribe((v, e) => this.#collect(i, v, e));
        });
    }

    result() {
        if (this.#ntotal === 0) return settled([]);
        const future = new _Future<ParallelRunnerResult<T>>("runner.result");
        this.nth("finished", -1).subscribe(() => {
            future.settle([...this.#results]);
        });
        return new _FutureWrapper(future);
    }

    values() {
        if (this.#ntotal === 0) return settled([]);
        const future = new _Future<T[]>("runner.values");
        this.nth("aborted", 0).subscribe((v, e) => {
            if (e != null) future.abort(e);
            else future.settle(this.#results.map(([,res]) => res));
        });
        return new _FutureWrapper(future);
    }

    anyValue() {
        if (this.#ntotal === 0) return settled([]);
        const future = new _Future<T>("runner.anyValue");
        this.nth("settled", 0).subscribe((v, e) => {
            if (e == null) future.settle(v);
            else future.abort(this.#results.map(([,,err]) => err));
        });
        return new _FutureWrapper(future);       
    }

    #handleQueueItem([type, order, future]: [OrderType, number, _Future<T>]): boolean {
        if (order < this[type].length) {
            const [, res, err] = this.#results[this[type][order]];
            err == null ? future.settle(res) : future.abort(err);
            return false;
        } 
        if (this.done) {
            switch (type) {
                case "settled": future.abort(); break;
                case "aborted": future.settle(); break;
            }
            return false;
        }
        return true;
    }

    nth(type: OrderType, order: number): Future<T> {
        if (order < 0) order += this.#ntotal;
        if (order < 0 || order >= this.#ntotal) throw new RangeError;
        const fut = new _Future<T>(`runner.nth(${order + 1}, ${type})`);
        const item = [type, order, fut] as [OrderType, number, _Future<T>];
        if (this.#handleQueueItem(item)) {
            this.#queue.push(item);
        }
        return new _FutureWrapper(fut);
    }

    #collect(idx: number, value?: T, error?: unknown) {
        const n = this.finished.push(idx);
        this[error == null ? "settled" : "aborted"].push(idx);
        this.#results[idx] = [n - 1, value, error];
        this.#queue = this.#queue.filter(x => this.#handleQueueItem(x));
    }

    [Symbol.iterator]() {
        let idx = 0;
        let runner = this;
        return {
            next: () => idx < runner.#ntotal
                ? { done: false, value: runner.nth("finished", idx++) }
                : { done: true, value: undefined }
        }
    }
}
