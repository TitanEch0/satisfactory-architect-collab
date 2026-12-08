// Bundles src/main.ts (+ the upstream server code + ws) into dist/app.mjs for Node 24.
import { build } from "esbuild";
import { writeFileSync, mkdirSync, copyFileSync } from "node:fs";

mkdirSync("dist", { recursive: true });
await build({
	entryPoints: ["src/main.ts"],
	outfile: "dist/app.mjs",
	bundle: true,
	platform: "node",
	format: "esm",
	target: "node24",
	external: ["bufferutil", "utf-8-validate"],
	banner: { js: "import { createRequire } from 'node:module'; const require = createRequire(import.meta.url);" },
	logLevel: "info",
});
writeFileSync("dist/package.json", JSON.stringify({ type: "module", main: "app.mjs", private: true }) + "\n");
copyFileSync("deploy/keepalive.sh", "dist/keepalive.sh");
copyFileSync("deploy/keepalive.php", "dist/keepalive.php");
copyFileSync("deploy/htaccess", "dist/htaccess");
console.log("built dist/");
