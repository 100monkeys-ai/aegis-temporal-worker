/**
 * The worker's side of the platform listener (AEGIS ADR-171): mutual TLS
 * with its platform certificate, the orchestrator checked by its URI SAN
 * against the platform trust bundle alone.
 *
 * `PlatformIdentity` holds the worker's current certificate. In the compose
 * stack it re-reads the files the runtime writes; in Kubernetes it asks for
 * its first certificate with its service-account token and renews at
 * half-life over its own session. On every change the `ExecutionEvents`
 * channel is rebuilt; the old one closes once its calls finish.
 */

import { readFile } from "node:fs/promises";
import { X509Certificate } from "node:crypto";
import path from "node:path";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { logger } from "../logger.js";
import { PROTO_LOADER_OPTIONS, PROTO_PATH } from "../grpc/proto-options.js";
import { newKeyAndRequest } from "./csr.js";
import { ORCHESTRATOR_SAN, type PlatformConfig } from "./config.js";

export interface PlatformCredentials {
  certificatePem: string;
  keyPem: string;
  trustBundlePem: string;
  notAfter: Date;
}

function loadService(file: string, pkg: string[], service: string): any {
  const definition = protoLoader.loadSync(
    path.join(path.dirname(PROTO_PATH), file),
    PROTO_LOADER_OPTIONS,
  );
  let node: any = grpc.loadPackageDefinition(definition);
  for (const part of pkg) node = node[part];
  return node[service];
}

const ExecutionEventsService = () =>
  loadService(
    "aegis_execution_events.proto",
    ["aegis", "execution_events", "v1"],
    "ExecutionEvents",
  );
const PlatformIdentityService = () =>
  loadService(
    "aegis_platform_identity.proto",
    ["aegis", "platform_identity", "v1"],
    "PlatformIdentity",
  );

/**
 * The orchestrator is known by its SAN, not a host name: platform
 * certificates name none.
 */
export function checkOrchestratorIdentity(
  _host: string,
  certificate: { subjectaltname?: string },
): Error | undefined {
  const names = (certificate.subjectaltname ?? "")
    .split(",")
    .map((name) => name.trim());
  if (names.includes(`URI:${ORCHESTRATOR_SAN}`)) return undefined;
  return new Error(
    `the platform listener's certificate does not name ${ORCHESTRATOR_SAN} (it names ${
      certificate.subjectaltname ?? "nothing"
    })`,
  );
}

export function channelCredentials(
  trustBundlePem: string,
  identity?: { keyPem: string; certificatePem: string },
): grpc.ChannelCredentials {
  return grpc.credentials.createSsl(
    Buffer.from(trustBundlePem),
    identity ? Buffer.from(identity.keyPem) : null,
    identity ? Buffer.from(identity.certificatePem) : null,
    { checkServerIdentity: checkOrchestratorIdentity },
  );
}

function notAfter(certificatePem: string): Date {
  return new Date(new X509Certificate(certificatePem).validTo);
}

function unary<Req, Res>(
  client: any,
  method: string,
  request: Req,
  deadlineMs: number,
): Promise<Res> {
  return new Promise((resolve, reject) => {
    client[method](
      request,
      { deadline: new Date(Date.now() + deadlineMs) },
      (error: grpc.ServiceError | null, response: Res) =>
        error ? reject(error) : resolve(response),
    );
  });
}

const ISSUE_DEADLINE_MS = 30_000;

/** Ask the orchestrator for a certificate for a fresh key. */
export async function issueCertificate(
  url: string,
  credentials: grpc.ChannelCredentials,
  serviceAccountToken: string | undefined,
): Promise<PlatformCredentials> {
  const Service = PlatformIdentityService();
  const client = new Service(url, credentials);
  try {
    const { keyPem, csrDer } = await newKeyAndRequest();
    const response = await unary<any, any>(
      client,
      "IssuePlatformCertificate",
      {
        csr_der: Buffer.from(csrDer),
        ...(serviceAccountToken
          ? { service_account_token: serviceAccountToken }
          : {}),
      },
      ISSUE_DEADLINE_MS,
    );
    return {
      certificatePem: response.certificate_pem,
      keyPem,
      trustBundlePem: response.trust_bundle_pem,
      notAfter: new Date(response.not_after),
    };
  } finally {
    client.close();
  }
}

const VOLUME_POLL_MS = 30_000;
const RETRY_MS = 30_000;

export class PlatformIdentity {
  private credentials: PlatformCredentials | undefined;
  private timer: NodeJS.Timeout | undefined;
  private readonly listeners: Array<(c: PlatformCredentials) => void> = [];

  constructor(private readonly config: PlatformConfig) {}

  current(): PlatformCredentials {
    if (!this.credentials) {
      throw new Error("the worker has no platform certificate yet");
    }
    return this.credentials;
  }

  onChange(listener: (credentials: PlatformCredentials) => void): void {
    this.listeners.push(listener);
  }

  /** Get the first certificate; then keep it current. */
  async start(): Promise<void> {
    this.set(await this.fetch(undefined));
    this.schedule();
  }

  stop(): void {
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;
  }

  /** One step of keeping the certificate current, for the timer and tests. */
  async refresh(): Promise<boolean> {
    const next = await this.fetch(this.credentials);
    if (next.certificatePem === this.credentials?.certificatePem) return false;
    this.set(next);
    return true;
  }

  private set(credentials: PlatformCredentials): void {
    this.credentials = credentials;
    logger.info(
      { not_after: credentials.notAfter.toISOString() },
      "platform certificate in use",
    );
    for (const listener of this.listeners) listener(credentials);
  }

  private async fetch(
    current: PlatformCredentials | undefined,
  ): Promise<PlatformCredentials> {
    const certificates = this.config.certificates;
    if (certificates.mode === "volume") {
      const [certificatePem, keyPem, trustBundlePem] = await Promise.all(
        ["cert.pem", "key.pem", "ca.pem"].map((name) =>
          readFile(path.join(certificates.dir, name), "utf8"),
        ),
      );
      return {
        certificatePem,
        keyPem,
        trustBundlePem,
        notAfter: notAfter(certificatePem),
      };
    }
    if (current) {
      // Renewal: over the current session, without the token.
      return issueCertificate(
        this.config.url,
        channelCredentials(current.trustBundlePem, current),
        undefined,
      );
    }
    const [trustBundlePem, token] = await Promise.all([
      readFile(certificates.trustBundlePath, "utf8"),
      readFile(certificates.serviceAccountTokenPath, "utf8"),
    ]);
    return issueCertificate(
      this.config.url,
      channelCredentials(trustBundlePem),
      token.trim(),
    );
  }

  /** When the next refresh is due: the volume is polled; an issued certificate renews at half-life. */
  dueInMs(now: Date = new Date()): number {
    if (this.config.certificates.mode === "volume") return VOLUME_POLL_MS;
    const credentials = this.current();
    const issuedAt = new Date(
      new X509Certificate(credentials.certificatePem).validFrom,
    );
    const halfLife =
      issuedAt.getTime() +
      (credentials.notAfter.getTime() - issuedAt.getTime()) / 2;
    return Math.max(0, halfLife - now.getTime());
  }

  private schedule(delayMs: number = this.dueInMs()): void {
    this.timer = setTimeout(() => {
      this.refresh()
        .then(() => this.schedule())
        .catch((error) => {
          logger.error(
            { error },
            "the worker's platform certificate was not renewed; retrying",
          );
          this.schedule(RETRY_MS);
        });
    }, delayMs);
    this.timer.unref();
  }
}

/**
 * The `ExecutionEvents` client over the identity's current certificate. A
 * new certificate builds a new channel; the old one closes once its calls
 * finish (grpc-js `close`).
 */
export class ExecutionEventsChannel {
  private client: any;

  constructor(
    private readonly url: string,
    identity: PlatformIdentity,
  ) {
    this.client = this.build(identity.current());
    identity.onChange((credentials) => {
      const old = this.client;
      this.client = this.build(credentials);
      old.close();
    });
  }

  private build(credentials: PlatformCredentials): any {
    const Service = ExecutionEventsService();
    return new Service(
      this.url,
      channelCredentials(credentials.trustBundlePem, credentials),
    );
  }

  publish(
    request: unknown,
    deadlineMs: number,
  ): Promise<{ repeated: boolean }> {
    return unary(this.client, "Publish", request, deadlineMs);
  }

  close(): void {
    this.client.close();
  }
}

let installed:
  { identity: PlatformIdentity; channel: ExecutionEventsChannel } | undefined;

/** Called once at the worker's start, before it polls for tasks. */
export async function startPlatform(config: PlatformConfig): Promise<void> {
  const identity = new PlatformIdentity(config);
  await identity.start();
  installed = {
    identity,
    channel: new ExecutionEventsChannel(config.url, identity),
  };
}

export function executionEvents(): ExecutionEventsChannel {
  if (!installed) {
    throw new Error(
      "the platform client is not started: the worker publishes no run events without it",
    );
  }
  return installed.channel;
}

/** The worker's platform certificate, kept current. */
export function platformIdentity(): PlatformIdentity {
  if (!installed) {
    throw new Error(
      "the platform client is not started: the worker has no certificate without it",
    );
  }
  return installed.identity;
}

/** For tests. */
export function installPlatform(
  value:
    { identity: PlatformIdentity; channel: ExecutionEventsChannel } | undefined,
): void {
  installed = value;
}
