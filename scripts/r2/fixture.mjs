import { spawn } from "node:child_process";
import { Miniflare } from "miniflare";

const mf = new Miniflare({
  cf: false,
  host: "127.0.0.1",
  port: 0,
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
              accessKeyId: "L".repeat(32),
              secretAccessKey: "local-only-proof-secret",
            },
          },
        },
      },
    },
  }],
});

try {
  const endpoint = new URL("/cdn-cgi/local/r2/s3/", await mf.ready).href;
  console.log(`Node ${process.version}; local endpoint ${endpoint}`);
  const child = spawn("go", ["test", "-count=1", "-race", "-v", "-run", "^TestSignedR2$", "./cmd/godo"], {
    env: { ...process.env, MINIFLARE_S3: endpoint },
    stdio: "inherit",
  });
  const code = await new Promise((resolve, reject) => {
    child.once("error", reject);
    child.once("exit", (status) => resolve(status ?? 1));
  });
  process.exitCode = code;
} finally {
  await mf.dispose();
}
