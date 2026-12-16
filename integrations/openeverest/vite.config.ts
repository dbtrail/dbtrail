import { defineConfig } from 'vitest/config';
import react from '@vitejs/plugin-react-swc';

// The host UI provides React through its import map, so the plugin shares it.
const HOST_PROVIDED = ['react', 'react-dom', 'react/jsx-runtime'];

export default defineConfig(({ command }) => ({
  plugins: [react()],
  // Library mode leaves process.env as is, and MUI reads NODE_ENV.
  define:
    command === 'build'
      ? { 'process.env.NODE_ENV': JSON.stringify('production') }
      : undefined,
  build: {
    outDir: 'backend/dist',
    emptyOutDir: false,
    lib: {
      entry: 'src/main.tsx',
      formats: ['es'],
      fileName: () => 'main.js',
    },
    rollupOptions: {
      external: HOST_PROVIDED,
    },
  },
  test: {
    environment: 'jsdom',
  },
}));
