import * as crypto from "node:crypto";

const rfc3986Encode = (str: string): string =>
  encodeURIComponent(str).replace(
    /[!'()*]/g,
    (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`,
  );

const sha256Hex = (data: Uint8Array | string): string =>
  crypto.createHash("sha256").update(data).digest("hex");

const hmacSha256 = (key: Uint8Array | string, data: string): Uint8Array =>
  Uint8Array.from(crypto.createHmac("sha256", key).update(data).digest());

const hmacSha256Hex = (key: Uint8Array | string, data: string): string =>
  crypto.createHmac("sha256", key).update(data).digest("hex");

const formatAmzDate = (date: Date): { readonly amzDate: string; readonly dateStamp: string } => {
  const iso = date.toISOString().replace(/[:-]|\.\d{3}/g, "");
  return {
    amzDate: iso,
    dateStamp: iso.slice(0, 8),
  };
};

const deriveSigningKey = (
  secretAccessKey: string,
  dateStamp: string,
  region: string,
  service: string,
): Uint8Array => {
  const kDate = hmacSha256(`AWS4${secretAccessKey}`, dateStamp);
  const kRegion = hmacSha256(kDate, region);
  const kService = hmacSha256(kRegion, service);
  return hmacSha256(kService, "aws4_request");
};

const canonicalUri = (pathname: string): string => {
  if (pathname === "/" || pathname === "") return "/";
  return pathname
    .split("/")
    .map((seg) => rfc3986Encode(seg))
    .join("/");
};

const canonicalQueryFromParams = (params: Iterable<readonly [string, string]>): string => {
  const pairs: Array<readonly [string, string]> = [];
  for (const [k, v] of params) {
    pairs.push([rfc3986Encode(k), rfc3986Encode(v)]);
  }
  pairs.sort((a, b) =>
    a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0,
  );
  return pairs.map(([k, v]) => `${k}=${v}`).join("&");
};

/**
 * Generates an AWS SigV4 presigned path + query string for MQTT-over-WebSockets (`/mqtt`).
 */
export const signSigV4PresignedUrl = (input: {
  readonly method?: string;
  readonly host: string;
  readonly path: string;
  readonly region: string;
  readonly service: string;
  readonly accessKeyId: string;
  readonly secretAccessKey: string;
  readonly sessionToken?: string;
  readonly expiresSeconds?: number;
  readonly omitExpires?: boolean;
  readonly awsIotStyleToken?: boolean;
  readonly timestamp?: Date;
  readonly payloadHash?: string;
}): string => {
  const method = (input.method ?? "GET").toUpperCase();
  const { amzDate, dateStamp } = formatAmzDate(input.timestamp ?? new Date());
  const scope = `${dateStamp}/${input.region}/${input.service}/aws4_request`;
  const awsIotToken = input.awsIotStyleToken ?? input.service === "iotdevicegateway";

  const params = new URLSearchParams();
  params.set("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
  params.set("X-Amz-Credential", `${input.accessKeyId}/${scope}`);
  params.set("X-Amz-Date", amzDate);
  if (!input.omitExpires) {
    params.set("X-Amz-Expires", String(input.expiresSeconds ?? 300));
  }
  params.set("X-Amz-SignedHeaders", "host");
  if (input.sessionToken && !awsIotToken) {
    params.set("X-Amz-Security-Token", input.sessionToken);
  }

  const canonicalQuery = canonicalQueryFromParams(params.entries());
  const canonicalHeaders = `host:${input.host.toLowerCase()}\n`;
  const payloadHash = input.payloadHash ?? sha256Hex("");
  const canonicalRequest = [
    method,
    canonicalUri(input.path),
    canonicalQuery,
    canonicalHeaders,
    "host",
    payloadHash,
  ].join("\n");
  const stringToSign = ["AWS4-HMAC-SHA256", amzDate, scope, sha256Hex(canonicalRequest)].join("\n");
  const signingKey = deriveSigningKey(
    input.secretAccessKey,
    dateStamp,
    input.region,
    input.service,
  );
  const signature = hmacSha256Hex(signingKey, stringToSign);

  params.set("X-Amz-Signature", signature);
  if (input.sessionToken && awsIotToken) {
    params.set("X-Amz-Security-Token", input.sessionToken);
  }
  return `${input.path}?${params.toString()}`;
};
