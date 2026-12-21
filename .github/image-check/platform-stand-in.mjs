// SPDX-License-Identifier: AGPL-3.0-only
// Copyright 2026 100monkeys.ai
//
// Stand-in for the orchestrator's platform listener (AEGIS ADR-170,
// ADR-171): ExecutionEvents over mutual TLS. It presents a certificate that
// names spiffe://aegis/platform/orchestrator, requires a client certificate
// from the same CA, and appends every published event to EVENTS_FILE.
//
// Runs inside the worker's image, which holds @grpc/grpc-js and the vendored
// aegis-proto, so the stand-in speaks the contract the image was built with.
// Used by run.sh in CI's Image job.
import { appendFileSync, readFileSync } from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";

const require = createRequire("/app/package.json");
const grpc = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");

const dir = process.env.PLATFORM_DIR;
const port = Number(process.env.PLATFORM_PORT || 18058);
const eventsFile = process.env.EVENTS_FILE;
const protoDir = "/app/vendor/aegis-proto/proto";

const definition = protoLoader.loadSync(path.join(protoDir, "aegis_execution_events.proto"), {
  keepCase: true,
  longs: Number,
  enums: String,
  defaults: true,
  oneofs: true,
});
const service = grpc.loadPackageDefinition(definition).aegis.execution_events.v1.ExecutionEvents.service;

const read = (name) => readFileSync(path.join(dir, name));
const server = new grpc.Server();
const record = (call, callback) => {
  const request = call.request;
  appendFileSync(
    eventsFile,
    JSON.stringify({
      event_type: request.event ?? "output",
      seq: request.sequence,
      execution_id: request.execution_id,
      tenant_id: request.tenant_id,
    }) + "\n",
  );
  callback(null, { repeated: false });
};
server.addService(service, { Publish: record, PublishOutput: record });
server.bindAsync(
  `127.0.0.1:${port}`,
  grpc.ServerCredentials.createSsl(
    read("ca.pem"),
    [{ private_key: read("orchestrator-key.pem"), cert_chain: read("orchestrator-cert.pem") }],
    true,
  ),
  (error) => {
    if (error) {
      console.error(`platform stand-in: ${error.message}`);
      process.exit(1);
    }
    console.error(`platform stand-in listening ${port}`);
  },
);
