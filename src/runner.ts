import type { Future } from "./future.ts";
import type { FutureCompatible } from "./task.ts";
import { _Future, _FutureWrapper, settled } from "./future.ts";
import { futureCompatibleToFuture } from "./task.ts";

type OrderType = "finished" | "settled" | "aborted";
export type ParallelRunnerResult<T> = [number, T, unknown][];

/**
 * Manage a collection of async operations
 * @example
    function* createTask(id) {
        const time = Math.random() * 2000;
        yield delay(time);
        if (Math.random() < 0.5) {
            return { id, data: Math.random(), time };
        }
        throw new Error(`task ${id} failed`);
    }
    const tasks = Array.from({length: 10}, (_, i) => i).map(createTask);
    const runner = new ParallelRunner(tasks);
    function* main() {
        for (let res of runner) {
            const [value, _] = yield [res, F_TRY];
            if (value.data > 0.5) {
                console.log("first greater than 0.5", value);
                break;
            };
        }
        console.log("task 4 result:", yield [runner.futures[4], F_TRY]);
        console.log("all result:", yield runner.result());
    }
    await run(main);
 */
export class ParallelRunner<T> implements Iterable<Future<T>> {
    futures: readonly Future<T>[]
    finished: number[] = []
    settled: number[] = []
    aborted: number[] = []
    #requestQueue: [OrderType, number, _Future<T>][] = []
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
        const cb = () => [...this.#results];
        return this.nth("finished", -1).then(cb, cb, { name: "runner.result" });
    }

    values() {
        if (this.#ntotal === 0) return settled([]);
        const cb = () => this.#results.map(([,res]) => res)
        return this.nth("aborted", 0).then(cb, undefined, { name: "runner.values" });
    }

    anyValue() {
        if (this.#ntotal === 0) return settled([]);
        const cb = () => this.#results.map(([,,err]) => err);
        return this.nth("settled", 0).then(undefined, cb, { name: "runner.anyValue" });    
    }

    #handleRequest([type, order, future]: [OrderType, number, _Future<T>]): boolean {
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
        if (this.#handleRequest(item)) {
            this.#requestQueue.push(item);
            fut.cancelHandler = () => {
                const idx = this.#requestQueue.indexOf(item)
                if (idx >= 0) this.#requestQueue.splice(idx, 1)
            }
        }
        return new _FutureWrapper(fut);
    }

    #collect(idx: number, value?: T, error?: unknown) {
        const n = this.finished.push(idx);
        this[error == null ? "settled" : "aborted"].push(idx);
        this.#results[idx] = [n - 1, value, error];
        this.#requestQueue = this.#requestQueue.filter(x => this.#handleRequest(x));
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

    [Symbol.asyncIterator]() {
        let idx = 0;
        let runner = this;
        return {
            next: () => idx < runner.#ntotal
                ? runner.nth("finished", idx++).then(value => ({ value, done: false }))
                : settled({ done: true, value: undefined })
        }
    }
}
