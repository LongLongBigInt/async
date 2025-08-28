import typescript from '@rollup/plugin-typescript';
import terser from "@rollup/plugin-terser";
import dts from 'rollup-plugin-dts';

export default [{
  input: "index.ts",
  output: [
    {
      file: 'dist/index.js',
      format: 'esm'
    },
    {
      file: 'dist/index.cjs',
      format: 'cjs'
    }
  ],
  plugins: [
    typescript(),
  ]
}, {
  input: "index.ts",
  output: {
    file: 'dist/index.d.ts',
    format: 'esm',
  },
  plugins: [
    dts()
  ]
}, {
  input: "index.global.js",
  output: {
    file: 'dist/index.global.js',
    format: 'iife',
  },
  plugins: [
    typescript(),
    terser()
  ]
}]
