import { defineConfig } from 'tsup'

// Published build: compiled ESM + types per subpath. The workspace (`ui/`) imports `src/` directly (`main`/`exports`);
// `publishConfig` points the tarball at `dist/`.
export default defineConfig({
  entry: {
    index: 'src/index.ts',
  },
  format: ['esm'],
  dts: true,
  sourcemap: true,
  clean: true,
  treeshake: true,
  splitting: true,
  external: ['react', 'react-dom'],
  esbuildOptions: o => { o.jsx = 'automatic' },
})
