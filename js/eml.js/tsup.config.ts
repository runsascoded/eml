import { copyFileSync, mkdirSync } from 'node:fs'
import { defineConfig } from 'tsup'

// Published build: compiled ESM + types per subpath. The workspace (`ui/`) imports `src/` directly (`main`/`exports`);
// `publishConfig` points the tarball at `dist/`. `.` and `./core` are one file, so one module instance.
export default defineConfig({
  entry: {
    index: 'src/index.ts',
    'react/index': 'src/react/index.ts',
    parse: 'src/parse.ts',
  },
  format: ['esm'],
  dts: true,
  sourcemap: true,
  clean: true,
  treeshake: true,
  splitting: true,
  external: ['react', 'react-dom', 'react/jsx-runtime', '@floating-ui/react'],
  esbuildOptions: o => { o.jsx = 'automatic' },
  onSuccess: async () => {
    mkdirSync('dist/react', { recursive: true })
    copyFileSync('src/react/styles.css', 'dist/react/styles.css')
  },
})
