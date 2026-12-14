import { spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import { Miniflare } from "miniflare";

const serve = process.argv.includes("--serve");
const mf = new Miniflare({
  cf: false,
  host: serve ? "0.0.0.0" : "127.0.0.1",
  port: serve ? 8443 : 0,
  ...(serve && {
    unsafeCdnCgiAllowedHosts: ["miniflare"],
    https: true,
    httpsKey: readFileSync("/tls/tls.key", "utf8"),
    httpsCert: readFileSync("/tls/tls.crt", "utf8"),
  }),
  workers: [{
    config: {
      name: "",
      compatibilityDate: "2025-05-01",
      manifest: {
        mainModule: "worker.mjs",
        modulesRoot: process.cwd(),
        modules: {
          "worker.mjs": {
            type: "esm",
            contents: "export default { fetch() { return new Response(null, { status: 404 }); } }",
          },
        },
      },
      env: {
        BUCKET: {
          type: "r2",
          name: "proof-bucket",
          dev: {
            experimentalS3Credentials: {
              accessKeyId: serve ? process.env.R2_ACCESS_KEY_ID : "L".repeat(32),
              secretAccessKey: serve ? process.env.R2_SECRET_ACCESS_KEY : "local-only-proof-secret",
            },
          },
        },
      },
    },
  }],
});

const endpoint = new URL("/cdn-cgi/local/r2/s3/", await mf.ready).href;
console.log(`Node ${process.version}; local endpoint ${endpoint}`);
if (serve) {
  process.once("SIGTERM", () => mf.dispose());
} else {
  try {
    const child = spawn("go", ["test", "-count=1", "-race", "-v", "-run", "^TestSignedR2$", "./cmd/godo"], {
      env: { ...process.env, MINIFLARE_S3: endpoint },
      stdio: "inherit",
    });
    process.exitCode = await new Promise((resolve, reject) => {
      child.once("error", reject);
      child.once("exit", (status) => resolve(status ?? 1));
    });
  } finally {
    await mf.dispose();
  }
}
