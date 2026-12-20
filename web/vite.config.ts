import fs from "node:fs";
import path from "node:path";
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";

const apiTarget = process.env.MIDBOX_API_URL || "http://127.0.0.1:20480";
const outDir = path.resolve(__dirname, "../internal/console/dist");

export default defineConfig({
  // HTML assets are rooted by the server. Resolve dynamic preloads beside
  // the importing chunk so the same bundle works under a proxy prefix.
  experimental: {
    renderBuiltUrl(_filename, { hostType }) {
      if (hostType === "js") return { relative: true };
    },
  },
  plugins: [
    react(),
    tailwindcss(),
    {
      name: "preserve-gitkeep",
      closeBundle() {
        fs.mkdirSync(outDir, { recursive: true });
        fs.writeFileSync(path.join(outDir, ".gitkeep"), "");
      },
    },
  ],
  resolve: {
    alias: {
      "@": path.resolve(__dirname, "src"),
    },
  },
  server: {
    host: "127.0.0.1",
    port: 5173,
    proxy: {
      "/api": {
        target: apiTarget,
        changeOrigin: true,
      },
    },
  },
  build: {
    outDir,
    emptyOutDir: true,
    sourcemap: false,
    rollupOptions: {
      output: {
        manualChunks: {
          "react-vendor": ["react", "react-dom"],
        },
      },
    },
  },
});
