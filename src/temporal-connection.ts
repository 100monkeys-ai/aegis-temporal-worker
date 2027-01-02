/**
 * The worker's connection to Temporal. With `TEMPORAL_TLS_CA_CERT` it shows
 * Temporal's frontend the worker's platform certificate (AEGIS ADR-171) and
 * trusts only the CA that setting names. The certificate is renewed while the
 * worker runs: each new one opens a new connection, every Temporal worker
 * moves to it, and the old one is closed. Without the setting the connection
 * is plaintext.
 */

import { readFile } from "node:fs/promises";
import { NativeConnection, type Worker } from "@temporalio/worker";
import type { TemporalTls } from "./config.js";
import { logger } from "./logger.js";
import type { PlatformIdentity } from "./platform/client.js";

/** The pause after a new connection could not be opened. */
export const RENEW_RETRY_MS = 30_000;

/** A connection, and the certificate it shows. */
interface Dialled {
  connection: NativeConnection;
  shown?: string;
}

async function close(connection: NativeConnection): Promise<void> {
  try {
    await connection.close();
  } catch (error) {
    logger.warn({ error }, "A connection to Temporal did not close");
  }
}

export class TemporalConnection {
  private readonly secured:
    { tls: TemporalTls; identity: PlatformIdentity } | undefined;
  private connection: NativeConnection | undefined;
  /** The certificate the open connection shows. */
  private shown: string | undefined;
  private workers: Worker[] = [];
  private renewing = false;

  constructor(
    private readonly address: string,
    tls?: TemporalTls,
    identity?: PlatformIdentity,
  ) {
    if (tls && !identity) {
      throw new Error(
        "TEMPORAL_TLS_CA_CERT is set, but the worker has no platform certificate to show",
      );
    }
    this.secured = tls && identity ? { tls, identity } : undefined;
    this.secured?.identity.onChange(() => void this.renew());
  }

  /**
   * The connection to make workers with: the open one, or a new one when there
   * is none or the open one shows an old certificate. To be called while no
   * workers are followed.
   */
  async open(): Promise<NativeConnection> {
    const certificate = this.secured?.identity.current().certificatePem;
    if (this.connection && this.shown === certificate) return this.connection;
    const next = await this.dial();
    await this.use(next);
    return next.connection;
  }

  /** The open connection, for workers made beside those that are followed. */
  current(): NativeConnection | undefined {
    return this.connection;
  }

  /**
   * Move `workers` to a new connection each time the certificate changes, in
   * place of those followed before. With none, the open connection stays as it
   * is until the next `open`.
   */
  follow(workers: Worker[]): void {
    this.workers = workers;
    void this.renew();
  }

  private async dial(): Promise<Dialled> {
    if (!this.secured) {
      return {
        connection: await NativeConnection.connect({ address: this.address }),
      };
    }
    const { tls, identity } = this.secured;
    const serverRootCACertificate = await readFile(tls.caCertPath);
    const { certificatePem, keyPem } = identity.current();
    const connection = await NativeConnection.connect({
      address: this.address,
      tls: {
        serverRootCACertificate,
        ...(tls.serverName ? { serverNameOverride: tls.serverName } : {}),
        clientCertPair: {
          crt: Buffer.from(certificatePem),
          key: Buffer.from(keyPem),
        },
      },
    });
    return { connection, shown: certificatePem };
  }

  /** Make `next` the open connection and close the one before. */
  private async use(next: Dialled): Promise<void> {
    const old = this.connection;
    this.connection = next.connection;
    this.shown = next.shown;
    if (old) await close(old);
  }

  /** Whether workers run on a connection that shows an old certificate. */
  private due(): boolean {
    return (
      this.workers.length > 0 &&
      this.secured !== undefined &&
      this.secured.identity.current().certificatePem !== this.shown
    );
  }

  /** Runs once at a time, until the connection shows the current certificate. */
  private async renew(): Promise<void> {
    if (this.renewing) return;
    this.renewing = true;
    try {
      while (this.due()) {
        try {
          await this.replace();
        } catch (error) {
          logger.warn(
            { error },
            "The connection to Temporal was not renewed; the open one is kept and it is tried again",
          );
          await new Promise((resolve) => {
            setTimeout(resolve, RENEW_RETRY_MS).unref();
          });
        }
      }
    } finally {
      this.renewing = false;
    }
  }

  private async replace(): Promise<void> {
    const workers = this.workers;
    const next = await this.dial();
    if (this.workers !== workers) {
      // These have ended, and others may be being made on the open one.
      await close(next.connection);
      return;
    }
    for (const worker of workers) worker.connection = next.connection;
    await this.use(next);
    logger.info("The connection to Temporal shows the new certificate");
  }
}
