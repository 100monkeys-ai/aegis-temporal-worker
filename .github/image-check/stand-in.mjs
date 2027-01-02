// SPDX-License-Identifier: AGPL-3.0-only
// Copyright 2026 100monkeys.ai
//
// Stand-in for the HTTP services the worker calls besides Temporal, Postgres
// and the platform listener (platform-stand-in.mjs): Keycloak's
// client-credentials token endpoint, and the orchestrator's /health/ready,
// which the worker asks before it starts. Used by run.sh in CI's Image job.
import http from "node:http";

const port = Number(process.env.STUB_PORT || 18088);

http
  .createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      if (req.method === "POST" && req.url.endsWith("/protocol/openid-connect/token")) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ access_token: "stub-token", expires_in: 300 }));
        return;
      }
      if (req.method === "GET" && req.url === "/health/ready") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ status: "ready" }));
        return;
      }
      res.writeHead(404);
      res.end();
    });
  })
  .listen(port, "127.0.0.1", () => console.error(`stub listening ${port}`));
