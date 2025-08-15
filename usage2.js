import { log } from "node:console";
import { fopen, fread } from "./usage.js";
import { aborted, genAsync, runAsync, sleep, stopped } from "./index.js";

function* readByChunks(filename, chunksize = 64) {
    const fd = yield fopen(filename, "r");
    while (true) {
        const { data, nread } = yield fread(fd, chunksize);
        aborted("no").catch(log);
        if (nread == 0) return;
        yield stopped(data.toString());
    }
}

function* app() {
    const g = genAsync(readByChunks, {args: ["usage.js"]});
    while (true) {
        const { done, value } = yield g.next();
        yield sleep(100);
        if (done) return;
        log(value);
    }
}

runAsync(app);
