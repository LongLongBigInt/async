import { createFuture, aborted, isFuture, settled } from "./future.ts";
import { runAsync, async } from "./async.ts"
export function sleep(ms) {
    const { future, settle, onCancel } = createFuture({ name: "sleep" });
    const timer = setTimeout(settle, ms);
    onCancel(() => clearTimeout(timer));
    return future;
}
export function delay(ms) {
    return data => runAsync(function*() {
        yield sleep(ms);
        return data;
    });
}

export function timeout(fn, ms) {
    return (...args) => {
        const f = fn(...args);
        if (!isFuture(f)) return f;
        const t = setTimeout(() => f.cancel("timeout"), ms);
        f.subscribe(() => clearTimeout(t));
        return f;
    }
}

export function latestOnly(fn) {
    let prev;
    return (...args) => {
        prev?.cancel();
        const ret = fn(...args);
        if (!isFuture(ret)) return ret;
        return (prev = ret);
    }
}

export function debounce(ms) {
    return latestOnly(delay(ms));
}

export function retry(afunc, attempts = 1, options = {}) {
    const { onRetry } = options;
    return async(function*(...args) {
        let err, res;
        for (let attempt = 0; attempt < attempts; attempt += 1) {
            if (attempt != 0) onRetry?.(attempt, err);
            [res, err] = yield afunc(...args);
            if (!err) return res;
        }
        throw err;
    }, { 
        name: `retry ${afunc.name}`,
        errorAsValue: true
    });
}

export function tap(fn) {
    return (arg) => {
        fn(arg);
        return arg;
    }
}

export const forEach = async(function*(arr, fn) {
    for (let i = 0; i < arr.length; i++) {
        yield fn(arr[i], i, arr);
    }
});

export const map = async(function*(arr, fn) {
    const newArr = Array(arr.length);
    for (let i = 0; i < arr.length; i++) {
        newArr[i] = yield fn(arr[i], i, arr);
    }
    return newArr;
});

export function reduce(arr, fn, inital, options = {}) {
    return runAsync(function*() {
        let acc = inital;
        for (const cur of arr) {
            acc = yield fn(acc, cur, arr); 
        }
        return acc;
    }, options);
}

/**
 * @example
 * ```js
 * inputEl.oninput = createPipeline([
 *  e => e.target.value,
 *  debounce(300),
 *  value => value.trim() || aborted("empty search"),
 *  tap(setLoading),
 *  latestOnly(withRetry(fetchData, 3, {
 *      onFail: (err) => showError(err.message)
 *  }),
 *  {code, data, message} => {
 *      if (code === 0) return data;
 *      showError(message);
 *      return aborted(message);
 *  },
 *  render
 * ]);
 * ```
 */
export function createPipeline(tasks, options = { name: "pipeline" }) {
    return arg => reduce(tasks, 
        async(function*(arg, task) {
            return yield task(arg);
        }), arg, options);
}
