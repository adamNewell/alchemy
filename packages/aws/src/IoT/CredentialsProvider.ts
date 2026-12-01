import * as https from "node:https";
import * as iot from "@distilled.cloud/aws/iot";
import * as Binding from "alchemy/Binding";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import * as AWSBindings from "../AWSBindings.ts";

export class CredentialsProviderError extends Data.TaggedError("AWS.IoT.CredentialsProviderError")<{
  readonly message: string;
  readonly cause?: unknown;
}> {}

export interface TemporaryIotCredentials {
  readonly accessKeyId: string;
  readonly secretAccessKey: string;
  readonly sessionToken: string;
  readonly expiration: string;
}

const unwrapKeyPem = (keyPem: string | Redacted.Redacted<string>): string =>
  Redacted.isRedacted(keyPem) ? Redacted.value(keyPem) : keyPem;

/**
 * Fetches temporary STS credentials from the AWS IoT Credentials Provider
 * (`GET /role-aliases/{roleAlias}/credentials`) using an X.509 client certificate.
 *
 * The target {@link RoleAlias} IAM role must trust `credentials.iot.amazonaws.com`
 * (see `roleAliasAssumeRoleTrustPolicy()`), and the certificate's IoT policy must
 * allow `iot:AssumeRoleWithCertificate` on the RoleAlias ARN.
 */
export interface CredentialsProvider extends Binding.Service<
  CredentialsProvider,
  "AWS.IoT.CredentialsProvider",
  (
    roleAliasName: string,
    options?: {
      readonly thingName?: string;
      readonly certPem?: string;
      readonly keyPem?: string | Redacted.Redacted<string>;
      /** Override the `iot:CredentialProvider` endpoint (skips `iot:DescribeEndpoint`). */
      readonly endpoint?: string;
      /** Custom CA PEM for mTLS verification (e.g. local dev CA). */
      readonly caCertPem?: string;
    },
  ) => Effect.Effect<TemporaryIotCredentials, CredentialsProviderError>
> {}

export const CredentialsProvider = Binding.Service<CredentialsProvider>(
  "AWS.IoT.CredentialsProvider",
);

/**
 * Exchanges an X.509 certificate for temporary STS credentials via
 * `GET /role-aliases/{roleAlias}/credentials`. Does not require IAM credentials
 * or `AWSBindings.Bind`.
 */
export const fetchMtlsIotCredentials = (input: {
  readonly endpointUrl: string;
  readonly roleAliasName: string;
  readonly thingName?: string;
  readonly certPem: string;
  readonly keyPem: string | Redacted.Redacted<string>;
  readonly caCertPem?: string;
  readonly servername?: string;
}): Effect.Effect<TemporaryIotCredentials, CredentialsProviderError> =>
  Effect.gen(function* () {
    const base = input.endpointUrl.startsWith("http")
      ? input.endpointUrl
      : `https://${input.endpointUrl}`;
    const url = new URL(
      `${base.replace(/\/+$/, "")}/role-aliases/${encodeURIComponent(input.roleAliasName)}/credentials`,
    );
    const keyPemPlain = unwrapKeyPem(input.keyPem);
    const { statusCode, body } = yield* Effect.tryPromise({
      try: () =>
        new Promise<{ statusCode: number; body: Record<string, unknown> }>((resolve, reject) => {
          const req = https.request(
            {
              hostname: url.hostname,
              port: url.port ? Number(url.port) : 443,
              path: url.pathname,
              method: "GET",
              ...(input.caCertPem ? { ca: input.caCertPem } : {}),
              cert: input.certPem,
              key: keyPemPlain,
              ...(input.servername ? { servername: input.servername } : {}),
              headers: input.thingName ? { "x-amzn-iot-thingname": input.thingName } : undefined,
            },
            (res) => {
              const chunks: Buffer[] = [];
              res.on("data", (c: Buffer) => chunks.push(c));
              res.on("end", () => {
                try {
                  resolve({
                    statusCode: res.statusCode ?? 500,
                    body: JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<
                      string,
                      unknown
                    >,
                  });
                } catch (e) {
                  reject(e);
                }
              });
            },
          );
          req.on("error", reject);
          req.end();
        }),
      catch: (err) =>
        new CredentialsProviderError({
          message: `CredentialsProvider mTLS request failed: ${String(err)}`,
          cause: err,
        }),
    });
    if (statusCode < 200 || statusCode >= 300) {
      return yield* new CredentialsProviderError({
        message: (body.message as string | undefined) ?? `CredentialsProvider HTTP ${statusCode}`,
      });
    }
    return body.credentials as TemporaryIotCredentials;
  });

/**
 * HTTP/mTLS implementation of {@link CredentialsProvider}.
 * Grants `iot:DescribeEndpoint` at deploy time and resolves the account's
 * `iot:CredentialProvider` endpoint at runtime.
 */
export const CredentialsProviderHttp = Layer.effect(
  CredentialsProvider,
  Effect.gen(function* () {
    const bind = yield* AWSBindings.Bind;
    const describeEndpoint = yield* AWSBindings.withCredentials(iot.describeEndpoint);
    let cachedEndpoint: string | undefined;

    if (!globalThis.__ALCHEMY_RUNTIME__) {
      yield* bind`AWS.IoT.CredentialsProvider`({
        policyStatements: [
          {
            Effect: "Allow",
            Action: ["iot:DescribeEndpoint"],
            Resource: ["*"],
          },
        ],
      });
    }

    return (roleAliasName, options) =>
      Effect.gen(function* () {
        if (!options?.certPem || !options?.keyPem) {
          return yield* new CredentialsProviderError({
            message: "CredentialsProviderHttp requires certPem and keyPem for mTLS authentication",
          });
        }
        let endpoint = options.endpoint;
        if (!endpoint) {
          if (!cachedEndpoint) {
            const ep = yield* describeEndpoint({ endpointType: "iot:CredentialProvider" }).pipe(
              Effect.mapError(
                (e) =>
                  new CredentialsProviderError({
                    message: `DescribeEndpoint failed: ${String(e)}`,
                    cause: e,
                  }),
              ),
            );
            cachedEndpoint = ep.endpointAddress;
          }
          endpoint = cachedEndpoint;
        }
        if (!endpoint) {
          return yield* new CredentialsProviderError({
            message: "DescribeEndpoint returned empty endpointAddress",
          });
        }
        return yield* fetchMtlsIotCredentials({
          endpointUrl: endpoint,
          roleAliasName,
          thingName: options.thingName,
          certPem: options.certPem,
          keyPem: options.keyPem,
          caCertPem: options.caCertPem,
        });
      });
  }),
);
