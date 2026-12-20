/**
 * The worker on the platform listener (AEGIS ADR-170, ADR-171): it publishes
 * a run's events over mutual TLS with its platform certificate, sends no
 * Keycloak token on that path, trusts only an orchestrator whose certificate
 * names spiffe://aegis/platform/orchestrator, and keeps its certificate
 * current without a restart.
 */

import "reflect-metadata";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { webcrypto } from "node:crypto";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import * as x509 from "@peculiar/x509";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";

const { getServiceToken } = vi.hoisted(() => ({ getServiceToken: vi.fn() }));
vi.mock("../auth/token-manager.js", () => ({ getServiceToken }));
vi.mock("../logger.js", () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

import { PROTO_LOADER_OPTIONS, PROTO_PATH } from "../grpc/proto-options.js";
import {
  ExecutionEventsChannel,
  PlatformIdentity,
  installPlatform,
} from "./client.js";
import { newKeyAndRequest } from "./csr.js";
import { publishEventActivity } from "../activities/event-activities.js";

x509.cryptoProvider.set(
  webcrypto as unknown as Parameters<typeof x509.cryptoProvider.set>[0],
);

const EC = { name: "ECDSA", namedCurve: "P-256", hash: "SHA-256" } as const;
const ORCHESTRATOR = "spiffe://aegis/platform/orchestrator";
const WORKER = "spiffe://aegis/platform/temporal-worker";
const DAY_MS = 24 * 60 * 60 * 1000;

interface Pki {
  rootPem: string;
  issue(
    san: string,
    publicKey?: webcrypto.CryptoKey,
    from?: Date,
  ): Promise<{ certificatePem: string; keyPem?: string }>;
}

async function pki(): Promise<Pki> {
  const rootKeys = (await webcrypto.subtle.generateKey(EC, true, [
    "sign",
    "verify",
  ])) as webcrypto.CryptoKeyPair;
  const root = await x509.X509CertificateGenerator.createSelfSigned({
    serialNumber: "01",
    name: "CN=AEGIS platform CA (test)",
    notBefore: new Date(Date.now() - 60_000),
    notAfter: new Date(Date.now() + 365 * DAY_MS),
    keys: rootKeys,
    signingAlgorithm: EC,
    extensions: [
      new x509.BasicConstraintsExtension(true, undefined, true),
      new x509.KeyUsagesExtension(
        x509.KeyUsageFlags.keyCertSign | x509.KeyUsageFlags.cRLSign,
        true,
      ),
    ],
  });
  let serial = 2;
  return {
    rootPem: root.toString("pem"),
    async issue(san, publicKey, from = new Date(Date.now() - 60_000)) {
      let keyPem: string | undefined;
      if (!publicKey) {
        const keys = (await webcrypto.subtle.generateKey(EC, true, [
          "sign",
          "verify",
        ])) as webcrypto.CryptoKeyPair;
        publicKey = keys.publicKey;
        keyPem = x509.PemConverter.encode(
          await webcrypto.subtle.exportKey("pkcs8", keys.privateKey),
          "PRIVATE KEY",
        );
      }
      const leaf = await x509.X509CertificateGenerator.create({
        serialNumber: (serial++).toString(16).padStart(2, "0"),
        subject: "CN=platform service",
        issuer: root.subject,
        notBefore: from,
        notAfter: new Date(from.getTime() + DAY_MS),
        publicKey,
        signingKey: rootKeys.privateKey,
        signingAlgorithm: EC,
        extensions: [
          new x509.SubjectAlternativeNameExtension([
            { type: "url", value: san },
          ]),
          new x509.ExtendedKeyUsageExtension([
            x509.ExtendedKeyUsage.serverAuth,
            x509.ExtendedKeyUsage.clientAuth,
          ]),
        ],
      });
      return { certificatePem: leaf.toString("pem"), keyPem };
    },
  };
}

function service(file: string, pkg: string[], name: string): any {
  const definition = protoLoader.loadSync(
    path.join(path.dirname(PROTO_PATH), file),
    PROTO_LOADER_OPTIONS,
  );
  let node: any = grpc.loadPackageDefinition(definition);
  for (const part of pkg) node = node[part];
  return node[name].service;
}

interface Seen {
  request: any;
  authorization: grpc.MetadataValue[];
  peerSan: string | undefined;
}

/** A platform listener: mutual TLS optional, as the orchestrator's is. */
async function listener(
  ca: Pki,
  serverSan: string,
  handlers: {
    publish?: (request: any) => { repeated: boolean } | grpc.ServiceError;
    issue?: (request: any, peerSan: string | undefined) => Promise<any>;
  },
): Promise<{ url: string; seen: Seen[]; stop: () => void }> {
  const server = new grpc.Server();
  const seen: Seen[] = [];
  const peerSan = (call: any): string | undefined => {
    const certificate = call.getAuthContext?.().sslPeerCertificate;
    return certificate?.subjectaltname;
  };
  server.addService(
    service(
      "aegis_execution_events.proto",
      ["aegis", "execution_events", "v1"],
      "ExecutionEvents",
    ),
    {
      Publish: (call: any, callback: any) => {
        seen.push({
          request: call.request,
          authorization: call.metadata.get("authorization"),
          peerSan: peerSan(call),
        });
        const answer = handlers.publish?.(call.request) ?? { repeated: false };
        if ("code" in answer) callback(answer);
        else callback(null, answer);
      },
      PublishOutput: (_call: any, callback: any) =>
        callback({ code: grpc.status.UNIMPLEMENTED }),
    },
  );
  server.addService(
    service(
      "aegis_platform_identity.proto",
      ["aegis", "platform_identity", "v1"],
      "PlatformIdentity",
    ),
    {
      IssuePlatformCertificate: (call: any, callback: any) => {
        seen.push({
          request: call.request,
          authorization: call.metadata.get("authorization"),
          peerSan: peerSan(call),
        });
        handlers.issue!(call.request, peerSan(call))
          .then((answer) => callback(null, answer))
          .catch((error) => callback(error));
      },
    },
  );
  // A client certificate is asked for and checked when sent, never
  // required, as on the orchestrator's platform listener: the first request
  // of a service with none comes without one.
  const identity = await ca.issue(serverSan);
  const files = mkdtempSync(path.join(tmpdir(), "aegis-listener-"));
  dirs.push(files);
  writeFileSync(path.join(files, "cert.pem"), identity.certificatePem);
  writeFileSync(path.join(files, "key.pem"), identity.keyPem!);
  writeFileSync(path.join(files, "ca.pem"), ca.rootPem);
  const provider = new grpc.experimental.FileWatcherCertificateProvider({
    certificateFile: path.join(files, "cert.pem"),
    privateKeyFile: path.join(files, "key.pem"),
    caCertificateFile: path.join(files, "ca.pem"),
    refreshIntervalMs: 60_000,
  });
  const credentials =
    grpc.experimental.createCertificateProviderServerCredentials(
      provider,
      provider,
      false,
    );
  const port = await new Promise<number>((resolve, reject) =>
    server.bindAsync("localhost:0", credentials, (error, bound) =>
      error ? reject(error) : resolve(bound),
    ),
  );
  return {
    url: `localhost:${port}`,
    seen,
    stop: () => server.forceShutdown(),
  };
}

const EVENT = {
  event_type: "WorkflowStateEntered",
  execution_id: "f6e31891-0000-4000-8000-000000000000",
  tenant_id: "tenant-acme",
  temporal_sequence_number: 7,
  state_name: "BUILD",
};

let dirs: string[] = [];
let stops: Array<() => void> = [];

afterEach(() => {
  installPlatform(undefined);
  for (const stop of stops) stop();
  for (const dir of dirs) rmSync(dir, { recursive: true, force: true });
  stops = [];
  dirs = [];
});

async function volume(ca: Pki): Promise<string> {
  const dir = mkdtempSync(path.join(tmpdir(), "aegis-platform-"));
  dirs.push(dir);
  const worker = await ca.issue(WORKER);
  writeFileSync(path.join(dir, "cert.pem"), worker.certificatePem);
  writeFileSync(path.join(dir, "key.pem"), worker.keyPem!);
  writeFileSync(path.join(dir, "ca.pem"), ca.rootPem);
  return dir;
}

async function installVolumeClient(url: string, dir: string) {
  const identity = new PlatformIdentity({
    url,
    certificates: { mode: "volume", dir },
  });
  await identity.start();
  identity.stop();
  const channel = new ExecutionEventsChannel(url, identity);
  installPlatform({ identity, channel });
  return { identity, channel };
}

describe("publishing over the platform listener", () => {
  let ca: Pki;
  beforeAll(async () => {
    ca = await pki();
  });

  it("publishes with the worker's certificate and sends no Keycloak token", async () => {
    const server = await listener(ca, ORCHESTRATOR, {});
    stops.push(server.stop);
    await installVolumeClient(server.url, await volume(ca));

    await publishEventActivity(EVENT);

    expect(getServiceToken).not.toHaveBeenCalled();
    expect(server.seen).toHaveLength(1);
    expect(server.seen[0].authorization).toEqual([]);
    expect(server.seen[0].peerSan).toBe(`URI:${WORKER}`);
    expect(server.seen[0].request).toMatchObject({
      execution_id: EVENT.execution_id,
      tenant_id: "tenant-acme",
      sequence: 7,
      event: "workflow_state_entered",
      workflow_state_entered: { state_name: "BUILD" },
    });
  });

  it("trusts no listener whose certificate does not name the orchestrator", async () => {
    const server = await listener(ca, WORKER, {});
    stops.push(server.stop);
    await installVolumeClient(server.url, await volume(ca));

    await expect(publishEventActivity(EVENT)).rejects.toMatchObject({
      code: grpc.status.UNAVAILABLE,
    });
    expect(server.seen).toHaveLength(0);
  });

  it("retries what may change and stops at a refusal", async () => {
    let answer: grpc.ServiceError | { repeated: boolean } = {
      code: grpc.status.FAILED_PRECONDITION,
      details: "event 7 is ahead of the sequence",
    } as grpc.ServiceError;
    const server = await listener(ca, ORCHESTRATOR, {
      publish: () => answer,
    });
    stops.push(server.stop);
    await installVolumeClient(server.url, await volume(ca));

    const ahead = await publishEventActivity(EVENT).catch((e) => e);
    expect(ahead.code).toBe(grpc.status.FAILED_PRECONDITION);
    expect(ahead.nonRetryable).toBeFalsy();

    answer = {
      code: grpc.status.PERMISSION_DENIED,
      details: "execution is not a run of tenant tenant-acme",
    } as grpc.ServiceError;
    const refused = await publishEventActivity(EVENT).catch((e) => e);
    expect(refused.nonRetryable).toBe(true);
    expect(refused.message).toContain("not a run of tenant tenant-acme");

    answer = { repeated: true };
    await expect(publishEventActivity(EVENT)).resolves.toBeUndefined();
  });

  it("swaps to the certificate the runtime writes into its volume, with no restart", async () => {
    const server = await listener(ca, ORCHESTRATOR, {});
    stops.push(server.stop);
    const dir = await volume(ca);
    const { identity } = await installVolumeClient(server.url, dir);
    await publishEventActivity(EVENT);

    expect(await identity.refresh()).toBe(false);
    const renewed = await ca.issue(WORKER);
    writeFileSync(path.join(dir, "key.pem"), renewed.keyPem!);
    writeFileSync(path.join(dir, "cert.pem"), renewed.certificatePem);
    expect(await identity.refresh()).toBe(true);
    expect(identity.current().certificatePem).toBe(renewed.certificatePem);

    await publishEventActivity({ ...EVENT, temporal_sequence_number: 8 });
    expect(server.seen.map((s) => s.request.sequence)).toEqual([7, 8]);
  });
});

describe("a certificate issued by the orchestrator (Kubernetes)", () => {
  it("asks first with its service-account token and no certificate, then renews at half-life over its session without it", async () => {
    const ca = await pki();
    const server = await listener(ca, ORCHESTRATOR, {
      issue: async (request) => {
        const csr = new x509.Pkcs10CertificateRequest(
          new Uint8Array(request.csr_der),
        );
        expect(await csr.verify()).toBe(true);
        const publicKey = await csr.publicKey.export(EC, ["verify"]);
        const issued = await ca.issue(WORKER, publicKey as any);
        return {
          certificate_pem: issued.certificatePem,
          trust_bundle_pem: ca.rootPem,
          not_after: new x509.X509Certificate(
            issued.certificatePem,
          ).notAfter.toISOString(),
        };
      },
    });
    stops.push(server.stop);
    const dir = mkdtempSync(path.join(tmpdir(), "aegis-platform-"));
    dirs.push(dir);
    writeFileSync(path.join(dir, "ca.pem"), ca.rootPem);
    writeFileSync(path.join(dir, "token"), "worker-sa-token\n");

    const identity = new PlatformIdentity({
      url: server.url,
      certificates: {
        mode: "token_review",
        trustBundlePath: path.join(dir, "ca.pem"),
        serviceAccountTokenPath: path.join(dir, "token"),
      },
    });
    await identity.start();
    identity.stop();
    expect(server.seen[0].request.service_account_token).toBe(
      "worker-sa-token",
    );
    expect(server.seen[0].peerSan).toBeUndefined();
    const first = identity.current();

    // Half-life: about twelve hours after the certificate's start.
    const due = identity.dueInMs();
    expect(due).toBeGreaterThan(DAY_MS / 2 - 5 * 60_000);
    expect(due).toBeLessThanOrEqual(DAY_MS / 2);

    expect(await identity.refresh()).toBe(true);
    expect(server.seen[1].request.service_account_token).toBeFalsy();
    expect(server.seen[1].peerSan).toBe(`URI:${WORKER}`);
    expect(identity.current().certificatePem).not.toBe(first.certificatePem);
    expect(identity.current().keyPem).not.toBe(first.keyPem);
  });
});

describe("the worker's CSR", () => {
  it("is a P-256 request openssl verifies, naming no SAN", async () => {
    const { csrDer, keyPem } = await newKeyAndRequest();
    const dir = mkdtempSync(path.join(tmpdir(), "aegis-csr-"));
    dirs.push(dir);
    const file = path.join(dir, "request.der");
    writeFileSync(file, csrDer);
    const text = execFileSync(
      "openssl",
      ["req", "-inform", "DER", "-in", file, "-noout", "-text", "-verify"],
      { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] },
    );
    expect(text).toMatch(/NIST CURVE: P-256|prime256v1/);
    expect(text).toContain("ecdsa-with-SHA256");
    expect(text).not.toContain("Subject Alternative Name");
    expect(text).not.toContain("URI:");

    // The request is for the key the worker keeps.
    const keyFile = path.join(dir, "key.pem");
    writeFileSync(keyFile, keyPem);
    const fromKey = execFileSync(
      "openssl",
      ["pkey", "-in", keyFile, "-pubout"],
      {
        encoding: "utf8",
      },
    );
    const fromRequest = execFileSync(
      "openssl",
      ["req", "-inform", "DER", "-in", file, "-noout", "-pubkey"],
      { encoding: "utf8" },
    );
    expect(fromRequest).toBe(fromKey);
  });
});
