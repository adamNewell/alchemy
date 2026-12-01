import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Floci from "./Floci.ts";

const IOT_TLS_DIR = path.join(os.homedir(), ".alchemy", "iot");
const IOT_CA_PATH = path.join(IOT_TLS_DIR, "ca.pem");
const IOT_CA_BUNDLE_PATH = path.join(IOT_TLS_DIR, "ca-bundle.pem");

const readLiveIotEndpoints = (): Record<string, string> => {
  try {
    const discPath =
      process.env.ALCHEMY_IOT_DISCOVERY_FILE ||
      path.join(os.homedir(), ".alchemy", "iot", "endpoints.json");
    if (!fs.existsSync(discPath)) return {};
    const parsed = JSON.parse(fs.readFileSync(discPath, "utf8")) as {
      pid?: number;
      httpEndpoint?: string;
      mqttPort?: number;
      tlsPort?: number;
      wssPort?: number;
      credentialsEndpoint?: string;
    };
    if (parsed.pid) {
      process.kill(parsed.pid, 0);
    }
    return {
      ...(parsed.httpEndpoint ? { ALCHEMY_IOT_HTTP_ENDPOINT: parsed.httpEndpoint } : {}),
      ...(parsed.tlsPort ? { ALCHEMY_IOT_TLS_PORT: String(parsed.tlsPort) } : {}),
      ...(parsed.mqttPort ? { ALCHEMY_IOT_MQTT_PORT: String(parsed.mqttPort) } : {}),
      ...(parsed.wssPort ? { ALCHEMY_IOT_WSS_PORT: String(parsed.wssPort) } : {}),
      ...(parsed.wssPort
        ? { ALCHEMY_IOT_WSS_ENDPOINT: `ws://127.0.0.1:${parsed.wssPort}/mqtt` }
        : {}),
      ...(parsed.credentialsEndpoint
        ? { ALCHEMY_IOT_CREDENTIALS_ENDPOINT: parsed.credentialsEndpoint }
        : {}),
    };
  } catch {
    return {};
  }
};

/**
 * `alchemy dev` trusts the local AWS emulator's CA bundle and Alchemist IoT's
 * local CA bundle, once created, so SDK clients in the dev process and its
 * sidecars accept local TLS certificates and discover live IoT endpoints.
 */
export const devEnv = Effect.gen(function* () {
  const fsSvc = yield* FileSystem.FileSystem;
  const iotEndpoints = readLiveIotEndpoints();
  const hasIotBundle = yield* fsSvc
    .exists(IOT_CA_BUNDLE_PATH)
    .pipe(Effect.orElseSucceed(() => false));
  if (hasIotBundle) return { NODE_EXTRA_CA_CERTS: IOT_CA_BUNDLE_PATH, ...iotEndpoints };
  const hasIotCa = yield* fsSvc.exists(IOT_CA_PATH).pipe(Effect.orElseSucceed(() => false));
  if (hasIotCa) return { NODE_EXTRA_CA_CERTS: IOT_CA_PATH, ...iotEndpoints };
  const hasCa = yield* fsSvc.exists(Floci.FLOCI_CA_PATH).pipe(Effect.orElseSucceed(() => false));
  const env: Record<string, string> = hasCa
    ? { NODE_EXTRA_CA_CERTS: Floci.FLOCI_CA_PATH, ...iotEndpoints }
    : iotEndpoints;
  return env;
});
