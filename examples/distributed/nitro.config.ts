import { defineConfig } from "nitro";

export default defineConfig({
  modules: ["workflow/nitro"],
  plugins: ["./plugins/start-world.ts"],
  routes: {
    "/**": "./src/index.ts",
  },
});
