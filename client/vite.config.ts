import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

// https://vite.dev/config/
export default defineConfig({
  plugins: [react(), {
    name: 'large-csv-uploads',
    configureServer({ httpServer }) {
      // Node's five-minute request timeout otherwise cuts off large uploads.
      if (httpServer && 'requestTimeout' in httpServer) httpServer.requestTimeout = 4 * 60 * 60 * 1000
    },
  }],
  server: {
    proxy: {
      '/api': {
        target: process.env.COORDINATOR_URL ?? 'http://localhost:3000',
        rewrite: (path) => path.replace(/^\/api/, ''),
      },
    },
  },
})
