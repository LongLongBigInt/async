import { open, read } from "node:fs";
import { resolve } from "node:path";
import { log } from "node:console";

import { aborted, createFuture, delay, sleep, createPipeline, debounce, timeout, retry } from "./index.js";
import { createInterface } from "node:readline";
import { stdin } from "node:process";

export function fopen(path, flags, mode = 0o666) {
    const { future, settle, abort } = createFuture({
        name: "fopen",
        noncancellable: true
    });
    open(resolve(import.meta.dirname, path), flags, mode, (err, fd) => {
        if (err) {
            abort(new Error("fail to open file", { cause: err }));
        } else {
            settle(fd);
        }
    });
    return future;
}

export function fread(fd, size, position = null) {
    const { future, settle, abort } = createFuture({
        name: "fread",
        noncancellable: true
    });
    const data = Buffer.alloc(size);
    read(fd, data, 0, size, position, (err, nread) => {
        if (err) {
            abort(new Error("fail to read file", { cause: err }));
        } else {
            settle({ nread, data });
        }
    }); 
    return future;   
}
function taplog(f) {
    return arg => {
        typeof f === "function" ? log(f(arg)) : log(arg);
        return arg;
    };
}

function abortIf(f, err, p) {
    return arg => {
        if (f(arg)) return aborted(err);
        return p ? p(arg) : arg;
    }
}

function randomCancel(ms, prob = 0.5) {
    const f = sleep(ms);
    const rms = Math.random() * ms / prob;
    console.log("will be settle in", ms);
    console.log("will be cancel in", rms);
    setTimeout(() => f.cancel(), rms);
    return f;
}

// const f = runAsync(function* demo() {
//     yield sleep(2000);
//     console.log("1st");
    
//     yield runAsync(function* demo1() {
//         console.log("2a");
//         yield sleep(2000);
//         console.log("2b");
//         f.cancel();
//         console.log("2ba");
//         try {
//         yield aborted(42);
//         } catch {
//             console.log("it's ok");
            
//         }
//         yield sleep(2000);
//         console.log("2c");
//     });
//     console.log("done");
// })

if (import.meta.main) {
    const rl = createInterface(stdin);
    rl.on("line", createPipeline([
        taplog(x => "the input is " + x),
        abortIf(x => x.length < 3, "too few char"),
        debounce(1000),
        taplog(x => "searching " + x +" for you!"),
        retry(timeout(delay(Math.random() * 5000), 2000), 3),
        log
    ], { mute: true }))
}

