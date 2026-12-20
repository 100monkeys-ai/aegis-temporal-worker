/**
 * A fresh P-256 key and a PKCS#10 request for it, for
 * `IssuePlatformCertificate` (AEGIS ADR-171 Update U3, U4). The request
 * names no SAN: the orchestrator decides the SAN, from the reviewed service
 * account or the caller's session, and ignores every name a CSR asks for.
 */

// @peculiar/x509 resolves its parts through tsyringe, which needs the
// Reflect metadata API.
import "reflect-metadata";
import { webcrypto } from "node:crypto";
import * as x509 from "@peculiar/x509";

x509.cryptoProvider.set(
  webcrypto as unknown as Parameters<typeof x509.cryptoProvider.set>[0],
);

const ALGORITHM = {
  name: "ECDSA",
  namedCurve: "P-256",
  hash: "SHA-256",
} as const;

export interface KeyAndRequest {
  /** PKCS#8 PEM. */
  keyPem: string;
  /** DER. */
  csrDer: Uint8Array;
}

export async function newKeyAndRequest(): Promise<KeyAndRequest> {
  const keys = (await webcrypto.subtle.generateKey(ALGORITHM, true, [
    "sign",
    "verify",
  ])) as webcrypto.CryptoKeyPair;
  const request = await x509.Pkcs10CertificateRequestGenerator.create({
    name: "CN=aegis-platform-service",
    keys,
    signingAlgorithm: ALGORITHM,
  });
  const pkcs8 = await webcrypto.subtle.exportKey("pkcs8", keys.privateKey);
  return {
    keyPem: x509.PemConverter.encode(pkcs8, "PRIVATE KEY"),
    csrDer: new Uint8Array(request.rawData),
  };
}
