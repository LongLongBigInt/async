import typescript from '@rollup/plugin-typescript';
import terser from '@rollup/plugin-terser'; 

export default {
    input: "index.global.js",
    output: [
        {
            file: 'dist/index.global.js',
            format: 'iife',
            name: 'async'
        }
    ],
    plugins: [
        typescript(),
        terser()
    ],
};
