import { Credentials } from "@distilled.cloud/aws/Credentials";
import * as iot from "@distilled.cloud/aws/iot";
import { Region } from "@distilled.cloud/aws/Region";
import { AlchemyContext } from "alchemy/AlchemyContext";
import * as Binding from "alchemy/Binding";
import { CurrentRuntimeContext } from "alchemy/RuntimeContext";
import * as Config from "effect/Config";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Redacted from "effect/Redacted";
import type * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as AWSBindings from "../AWSBindings.ts";
import { AWSEnvironment } from "../Environment.ts";
import { partitionOf } from "../Partition.ts";
import { resolveLiveIotWssEndpoint, resolveLocalIotDeployEnv } from "./BindingHttp.ts";
import { mqttTopicMatches, resolveThingName } from "./internal.ts";
import { encodePacket, MqttFrameReader } from "./internal/MqttClientCodec.ts";
import { signSigV4PresignedUrl } from "./internal/SigV4Presign.ts";
import type { MqttTopic, MqttTopicError } from "./MqttTopic.ts";
import type { Thing } from "./Thing.ts";

export class DeviceClientError extends Data.TaggedError("AWS.IoT.DeviceClientError")<{
  readonly message: string;
  readonly cause?: unknown;
}> {}

const envOpt = (name: string): Effect.Effect<string | undefined> =>
  Config.option(Config.String(name)).pipe(
    Effect.map(Option.getOrUndefined),
    Effect.orElseSucceed(() => undefined),
  );

const toDeviceClientError = (err: unknown): DeviceClientError =>
  err instanceof DeviceClientError
    ? err
    : new DeviceClientError({
        message: err instanceof Error ? err.message : String(err),
        cause: err,
      });

export interface DeviceMessage {
  readonly topic: string;
  readonly payload: Uint8Array;
  readonly qos: 0 | 1;
  readonly retain: boolean;
}

export interface DeviceClientHandle {
  readonly clientId: string;
  readonly publish: (input: {
    readonly topic: string;
    readonly payload: Uint8Array | string | Record<string, unknown>;
    readonly qos?: 0 | 1;
    readonly retain?: boolean;
  }) => Effect.Effect<void, DeviceClientError>;
  readonly publishTyped: <S extends Schema.Top>(
    topic: MqttTopic<S>,
    value: S["Type"],
    options?: { readonly concreteTopic?: string; readonly qos?: 0 | 1; readonly retain?: boolean },
  ) => Effect.Effect<void, DeviceClientError | MqttTopicError>;
  readonly subscribe: (topicFilter: string, qos?: 0 | 1) => Effect.Effect<void, DeviceClientError>;
  readonly subscribeTyped: <S extends Schema.Top>(
    topic: MqttTopic<S>,
    qos?: 0 | 1,
  ) => Effect.Effect<Stream.Stream<S["Type"], MqttTopicError>, DeviceClientError, Scope.Scope>;
  readonly messages: Stream.Stream<DeviceMessage>;
  readonly sink: Sink.Sink<
    void,
    {
      readonly topic: string;
      readonly payload: Uint8Array | string | Record<string, unknown>;
      readonly qos?: 0 | 1;
      readonly retain?: boolean;
    }
  >;
  readonly disconnect: () => Effect.Effect<void>;
}

export interface DeviceClientOptions {
  readonly keepAliveSeconds?: number;
  readonly wsEndpoint?: string;
  /** Topic patterns allowed for `iot:Publish` / `iot:RetainPublish` (`["*"]` when omitted; pass `[]` to omit). */
  readonly publishTopics?: ReadonlyArray<string>;
  /** Topic filter patterns allowed for `iot:Subscribe` (`["*"]` when omitted; pass `[]` to omit). */
  readonly subscribeTopicFilters?: ReadonlyArray<string>;
  /** Topic patterns allowed for `iot:Receive` (defaults to wildcarded `subscribeTopicFilters`, or `["*"]`). */
  readonly receiveTopics?: ReadonlyArray<string>;
}

/** Bidirectional MQTT device client backed by Effect `Stream` and `Sink`. */
export interface DeviceClient extends Binding.Service<
  DeviceClient,
  "AWS.IoT.DeviceClient",
  (
    thingOrClientId: Thing | string,
    options?: DeviceClientOptions,
  ) => Effect.Effect<DeviceClientHandle, never, Scope.Scope>
> {}

export const DeviceClient = Binding.Service<DeviceClient>("AWS.IoT.DeviceClient");

const encodePayloadBytes = (payload: Uint8Array | string | Record<string, unknown>): Uint8Array =>
  payload instanceof Uint8Array
    ? payload
    : typeof payload === "string"
      ? new TextEncoder().encode(payload)
      : new TextEncoder().encode(JSON.stringify(payload));

/**
 * MQTT-over-WebSockets implementation of {@link DeviceClient}.
 * Grants `iot:DescribeEndpoint`, `iot:Connect`, `iot:Publish`, `iot:RetainPublish`,
 * `iot:Subscribe`, and `iot:Receive` at deploy time, and connects to `iot:Data-ATS`
 * with SigV4 presigned URLs at runtime.
 */
export const DeviceClientMqtt = Layer.effect(
  DeviceClient,
  Effect.gen(function* () {
    const bind = yield* AWSBindings.Bind;
    const describeEndpoint = yield* AWSBindings.withCredentials(iot.describeEndpoint);
    const credsOpt = yield* Effect.serviceOption(Credentials);
    const regionOpt = yield* Effect.serviceOption(Region);
    const awsEnvOpt = yield* Effect.serviceOption(AWSEnvironment);

    return (thingOrClientId, options) =>
      Effect.gen(function* () {
        const resolvedClientId = yield* resolveThingName(thingOrClientId);

        if (!globalThis.__ALCHEMY_RUNTIME__) {
          const { accountId, region } = Option.isSome(awsEnvOpt)
            ? yield* awsEnvOpt.value.pipe(Effect.orDie)
            : {
                accountId: "*",
                region: Option.isSome(regionOpt)
                  ? yield* regionOpt.value.pipe(Effect.orDie)
                  : "us-east-1",
              };
          const partition = partitionOf(region);
          const env = yield* resolveLocalIotDeployEnv;
          const pubTopics = options?.publishTopics ?? ["*"];
          const subFilters = options?.subscribeTopicFilters ?? ["*"];
          const recvTopics =
            options?.receiveTopics ??
            (options?.subscribeTopicFilters
              ? options.subscribeTopicFilters.map((f) =>
                  f.replaceAll("+", "*").replaceAll("#", "*"),
                )
              : ["*"]);
          const policyStatements: Array<{
            Effect: "Allow";
            Action: string[];
            Resource: string[];
          }> = [
            {
              Effect: "Allow",
              Action: ["iot:DescribeEndpoint"],
              Resource: ["*"],
            },
            {
              Effect: "Allow",
              Action: ["iot:Connect"],
              Resource: [`arn:${partition}:iot:${region}:${accountId}:client/${resolvedClientId}`],
            },
          ];
          if (pubTopics.length > 0) {
            policyStatements.push({
              Effect: "Allow",
              Action: ["iot:Publish", "iot:RetainPublish"],
              Resource: pubTopics.map(
                (t) => `arn:${partition}:iot:${region}:${accountId}:topic/${t}`,
              ),
            });
          }
          if (subFilters.length > 0) {
            policyStatements.push({
              Effect: "Allow",
              Action: ["iot:Subscribe"],
              Resource: subFilters.map(
                (f) => `arn:${partition}:iot:${region}:${accountId}:topicfilter/${f}`,
              ),
            });
          }
          if (recvTopics.length > 0) {
            policyStatements.push({
              Effect: "Allow",
              Action: ["iot:Receive"],
              Resource: recvTopics.map(
                (t) => `arn:${partition}:iot:${region}:${accountId}:topic/${t}`,
              ),
            });
          }
          yield* bind`AWS.IoT.DeviceClient(${resolvedClientId})`({
            policyStatements,
            ...(env ? { env } : {}),
          });
        }

        const envSessionToken = Option.isSome(credsOpt)
          ? undefined
          : yield* envOpt("AWS_SESSION_TOKEN");
        const resolvedCreds = Option.isSome(credsOpt)
          ? yield* credsOpt.value.pipe(Effect.orDie)
          : {
              accessKeyId: Redacted.make((yield* envOpt("AWS_ACCESS_KEY_ID")) ?? "test"),
              secretAccessKey: Redacted.make((yield* envOpt("AWS_SECRET_ACCESS_KEY")) ?? "test"),
              sessionToken: envSessionToken ? Redacted.make(envSessionToken) : undefined,
              region: ((yield* envOpt("AWS_REGION")) ?? "us-east-1") as any,
            };
        const region = Option.isSome(regionOpt)
          ? yield* regionOpt.value.pipe(Effect.orDie)
          : (resolvedCreds.region ?? "us-east-1");

        const runtime = yield* CurrentRuntimeContext;
        const ctxWsEndpoint = runtime
          ? yield* runtime.get<string>("ALCHEMY_IOT_WSS_ENDPOINT")
          : undefined;
        const envWsEndpoint = yield* envOpt("ALCHEMY_IOT_WSS_ENDPOINT");
        const alchemyCtx = yield* Effect.serviceOption(AlchemyContext);
        const explicitEndpoint =
          options?.wsEndpoint ??
          ctxWsEndpoint ??
          envWsEndpoint ??
          (Option.isSome(alchemyCtx) && alchemyCtx.value.dev
            ? resolveLiveIotWssEndpoint()
            : undefined);
        let wsScheme = "wss";
        let wsHost: string;
        if (explicitEndpoint) {
          const u = new URL(
            explicitEndpoint.startsWith("ws://") || explicitEndpoint.startsWith("wss://")
              ? explicitEndpoint
              : `wss://${explicitEndpoint}`,
          );
          wsScheme = u.protocol.replace(":", "");
          wsHost = u.host;
        } else {
          const ep = yield* describeEndpoint({ endpointType: "iot:Data-ATS" }).pipe(Effect.orDie);
          wsHost = ep.endpointAddress!;
        }

        const signedPath = signSigV4PresignedUrl({
          host: wsHost,
          path: "/mqtt",
          region,
          service: "iotdevicegateway",
          accessKeyId: Redacted.value(resolvedCreds.accessKeyId),
          secretAccessKey: Redacted.value(resolvedCreds.secretAccessKey),
          sessionToken: resolvedCreds.sessionToken
            ? Redacted.value(resolvedCreds.sessionToken)
            : undefined,
          expiresSeconds: 300,
        });
        const wsUrl = `${wsScheme}://${wsHost}${signedPath}`;

        const keepAliveSeconds = options?.keepAliveSeconds ?? 60;
        const inboundQueue = yield* Queue.unbounded<DeviceMessage>();
        const typedListeners = new Map<string, Set<Queue.Queue<Uint8Array>>>();
        const pendingAcks = new Map<
          number,
          {
            readonly resolve: (pkt: any) => void;
            readonly reject: (err: DeviceClientError) => void;
          }
        >();
        let nextPacketId = 1;
        const allocPacketId = () => {
          const id = nextPacketId;
          nextPacketId = nextPacketId >= 65535 ? 1 : nextPacketId + 1;
          return id;
        };

        const failAllPendingAcks = (err: DeviceClientError) => {
          for (const [id, entry] of pendingAcks.entries()) {
            pendingAcks.delete(id);
            entry.reject(err);
          }
        };

        const ws = yield* Effect.tryPromise({
          try: () =>
            new Promise<WebSocket>((resolve, reject) => {
              const socket = new WebSocket(wsUrl, ["mqtt"]);
              socket.binaryType = "arraybuffer";
              const reader = new MqttFrameReader();
              let connected = false;

              socket.addEventListener("open", () => {
                socket.send(
                  new Uint8Array(
                    encodePacket(
                      {
                        type: "CONNECT",
                        protocolVersion: 5,
                        clientId: resolvedClientId,
                        cleanSession: true,
                        keepAliveSeconds,
                      },
                      5,
                    ),
                  ),
                );
              });

              socket.addEventListener("message", (evt) => {
                const bytes =
                  evt.data instanceof ArrayBuffer
                    ? new Uint8Array(evt.data)
                    : evt.data instanceof Uint8Array
                      ? evt.data
                      : new Uint8Array(Buffer.from(evt.data as any));
                reader.push(bytes);
                while (true) {
                  const pulled = reader.pull(5);
                  if (pulled.kind !== "packet") break;
                  const pkt = pulled.packet;
                  if (!connected && pkt.type === "CONNACK") {
                    if (pkt.returnCode === 0) {
                      connected = true;
                      resolve(socket);
                    } else {
                      reject(
                        new DeviceClientError({
                          message: `MQTT CONNACK rejected with code ${pkt.returnCode}`,
                        }),
                      );
                    }
                  } else if (pkt.type === "PUBLISH") {
                    if (pkt.qos === 1 && pkt.packetId !== undefined) {
                      socket.send(
                        new Uint8Array(encodePacket({ type: "PUBACK", packetId: pkt.packetId }, 5)),
                      );
                    }
                    Queue.offerUnsafe(inboundQueue, {
                      topic: pkt.topic,
                      payload: pkt.payload,
                      qos: pkt.qos,
                      retain: pkt.retain,
                    });
                    for (const [filter, qs] of typedListeners.entries()) {
                      if (!mqttTopicMatches(filter, pkt.topic)) continue;
                      for (const q of qs) {
                        Queue.offerUnsafe(q, pkt.payload);
                      }
                    }
                  } else if (
                    (pkt.type === "PUBACK" || pkt.type === "SUBACK") &&
                    pkt.packetId !== undefined
                  ) {
                    const cb = pendingAcks.get(pkt.packetId);
                    if (cb) {
                      pendingAcks.delete(pkt.packetId);
                      cb.resolve(pkt);
                    }
                  }
                }
              });

              socket.addEventListener("error", (err) => {
                const msg = err instanceof Error ? err.message : "WebSocket error";
                const error = new DeviceClientError({
                  message: `WebSocket error: ${msg}`,
                  cause: err,
                });
                if (!connected) reject(error);
                failAllPendingAcks(error);
              });
              socket.addEventListener("close", () => {
                const error = new DeviceClientError({ message: "WebSocket closed before ack" });
                if (!connected) {
                  reject(new DeviceClientError({ message: "WebSocket closed before CONNACK" }));
                }
                failAllPendingAcks(error);
              });
            }),
          catch: toDeviceClientError,
        }).pipe(Effect.orDie);

        const heartbeatSec = Math.max(1, Math.floor(keepAliveSeconds / 2));
        yield* Effect.forkScoped(
          Effect.gen(function* () {
            while (ws.readyState === WebSocket.OPEN) {
              yield* Effect.sleep(`${heartbeatSec} seconds`);
              if (ws.readyState === WebSocket.OPEN) {
                ws.send(new Uint8Array(encodePacket({ type: "PINGREQ" }, 5)));
              }
            }
          }),
        );

        const disconnect = () =>
          Effect.sync(() => {
            if (ws.readyState === WebSocket.OPEN) {
              try {
                ws.send(new Uint8Array(encodePacket({ type: "DISCONNECT", reasonCode: 0x00 }, 5)));
              } catch {
                // best-effort disconnect
              }
              ws.close();
            }
          });

        yield* Effect.addFinalizer(disconnect);

        const publish: DeviceClientHandle["publish"] = (input) =>
          Effect.gen(function* () {
            const qos = input.qos ?? 0;
            const packetId = qos === 1 ? allocPacketId() : undefined;
            const frame = new Uint8Array(
              encodePacket(
                {
                  type: "PUBLISH",
                  topic: input.topic,
                  payload: encodePayloadBytes(input.payload),
                  qos,
                  retain: input.retain ?? false,
                  dup: false,
                  packetId,
                },
                5,
              ),
            );
            if (qos === 1 && packetId !== undefined) {
              yield* Effect.tryPromise({
                try: () =>
                  new Promise<void>((resolve, reject) => {
                    const timer = setTimeout(() => {
                      pendingAcks.delete(packetId);
                      reject(
                        new DeviceClientError({
                          message: `PUBACK timeout for packetId ${packetId}`,
                        }),
                      );
                    }, 5000);
                    pendingAcks.set(packetId, {
                      resolve: (pkt) => {
                        clearTimeout(timer);
                        if (typeof pkt?.reasonCode === "number" && pkt.reasonCode >= 0x80) {
                          reject(
                            new DeviceClientError({
                              message: `MQTT PUBACK rejected for topic ${input.topic} with reasonCode 0x${pkt.reasonCode.toString(16)}`,
                            }),
                          );
                          return;
                        }
                        resolve();
                      },
                      reject: (err) => {
                        clearTimeout(timer);
                        reject(err);
                      },
                    });
                    ws.send(frame);
                  }),
                catch: toDeviceClientError,
              });
            } else {
              ws.send(frame);
            }
          });

        const subscribe: DeviceClientHandle["subscribe"] = (topicFilter, qos = 1) =>
          Effect.tryPromise({
            try: () =>
              new Promise<void>((resolve, reject) => {
                const packetId = allocPacketId();
                const timer = setTimeout(() => {
                  pendingAcks.delete(packetId);
                  reject(new DeviceClientError({ message: `SUBACK timeout for ${topicFilter}` }));
                }, 5000);
                pendingAcks.set(packetId, {
                  resolve: (pkt) => {
                    clearTimeout(timer);
                    const codes: ReadonlyArray<number> | undefined =
                      pkt?.reasonCodes ?? pkt?.returnCodes;
                    if (
                      !Array.isArray(codes) ||
                      codes.length === 0 ||
                      codes.some((c) => c >= 0x80)
                    ) {
                      const formatted = Array.isArray(codes)
                        ? codes.map((c) => `0x${c.toString(16)}`).join(", ")
                        : "none";
                      reject(
                        new DeviceClientError({
                          message: `MQTT SUBACK rejected for ${topicFilter} with codes [${formatted}]`,
                        }),
                      );
                      return;
                    }
                    resolve();
                  },
                  reject: (err) => {
                    clearTimeout(timer);
                    reject(err);
                  },
                });
                ws.send(
                  new Uint8Array(
                    encodePacket(
                      {
                        type: "SUBSCRIBE",
                        packetId,
                        subscriptions: [{ filter: topicFilter, qos }],
                      },
                      5,
                    ),
                  ),
                );
              }),
            catch: toDeviceClientError,
          });

        return {
          clientId: resolvedClientId,
          publish,
          publishTyped: (topic, value, opts) =>
            Effect.gen(function* () {
              const bytes = yield* topic.encode(value);
              yield* publish({
                topic: opts?.concreteTopic ?? topic.topic,
                payload: bytes,
                qos: opts?.qos,
                retain: opts?.retain,
              });
            }),
          subscribe,
          subscribeTyped: (topic, qos = 1) =>
            Effect.gen(function* () {
              const typedQueue = yield* Queue.unbounded<Uint8Array>();
              let set = typedListeners.get(topic.topic);
              if (!set) {
                set = new Set();
                typedListeners.set(topic.topic, set);
              }
              set.add(typedQueue);
              yield* Effect.addFinalizer(() =>
                Effect.sync(() => {
                  const listenerSet = typedListeners.get(topic.topic);
                  listenerSet?.delete(typedQueue);
                  if (listenerSet && listenerSet.size === 0) {
                    typedListeners.delete(topic.topic);
                  }
                }),
              );
              yield* subscribe(topic.topic, qos);
              return Stream.fromQueue(typedQueue).pipe(
                Stream.mapEffect((bytes) => topic.decode(bytes)),
              );
            }),
          messages: Stream.fromQueue(inboundQueue),
          sink: Sink.forEach(
            (item: {
              readonly topic: string;
              readonly payload: Uint8Array | string | Record<string, unknown>;
              readonly qos?: 0 | 1;
              readonly retain?: boolean;
            }) => publish(item).pipe(Effect.orDie),
          ),
          disconnect,
        } satisfies DeviceClientHandle;
      });
  }),
);
