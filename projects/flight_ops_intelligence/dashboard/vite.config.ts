import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [react()],
  test: { environment: "jsdom", setupFiles: "./src/test/setup.ts", restoreMocks: true, exclude: ["e2e/**", "node_modules/**"] },
  server: { port: 5173 },
  preview: { port: 4173 },
  build: { sourcemap: false },
});
