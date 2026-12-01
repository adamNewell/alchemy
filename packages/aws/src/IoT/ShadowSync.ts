import * as iotdata from "@distilled.cloud/aws/iot-data-plane";
import * as Binding from "alchemy/Binding";
import * as Output from "alchemy/Output";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Random from "effect/Random";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as AWSBindings from "../AWSBindings.ts";
import { AWSEnvironment } from "../Environment.ts";
import { partitionOf } from "../Partition.ts";
import { resolveLocalIotDeployEnv, withRuntimeIotEndpoint } from "./BindingHttp.ts";
import { DeviceClient, DeviceClientMqtt } from "./DeviceClient.ts";
import { resolveThingName } from "./internal.ts";
import type { Thing } from "./Thing.ts";

export class ShadowSyncError extends Data.TaggedError("AWS.IoT.ShadowSyncError")<{
  readonly message: string;
  readonly cause?: unknown;
}> {}

export type JsonRecord = Record<string, unknown>;

export interface ShadowSyncHandle<
  TDesired extends Record<string, unknown> = Record<string, unknown>,
  TReported extends Record<string, unknown> = Record<string, unknown>,
> {
  readonly thingName: string;
  readonly shadowName?: string;
  readonly get: () => Effect.Effect<JsonRecord | undefined>;
  readonly updateDesired: (
    desired: Partial<TDesired> | null,
    options?: { readonly version?: number },
  ) => Effect.Effect<JsonRecord, ShadowSyncError>;
  readonly updateReported: (
    reported: Partial<TReported> | null,
    options?: { readonly version?: number },
  ) => Effect.Effect<JsonRecord, ShadowSyncError>;
  readonly delta$: Stream.Stream<Record<string, unknown>>;
  readonly document$: Stream.Stream<JsonRecord>;
}

export interface ShadowSyncOptions {
  readonly shadowName?: string;
  /**
   * Bind MQTT permissions (`iot:DescribeEndpoint`, `iot:Connect`,
   * `iot:Subscribe`, `iot:Receive`) for `delta$` and `document$` streams.
   * Leave `false` (default) for HTTP-only shadow reads and updates.
   */
  readonly subscribeStreams?: boolean;
}

/** Typed desired/reported/delta Device Shadow client. */
export interface ShadowSync extends Binding.Service<
  ShadowSync,
  "AWS.IoT.ShadowSync",
  <
    TDesired extends Record<string, unknown> = Record<string, unknown>,
    TReported extends Record<string, unknown> = Record<string, unknown>,
  >(
    thing: Thing | string,
    shadowNameOrOptions?: string | ShadowSyncOptions,
  ) => Effect.Effect<ShadowSyncHandle<TDesired, TReported>, never, Scope.Scope>
> {}

export const ShadowSync = Binding.Service<ShadowSync>("AWS.IoT.ShadowSync");

const readPayloadJson = (
  payload: string | Uint8Array | Stream.Stream<Uint8Array, unknown, never> | undefined,
): Effect.Effect<JsonRecord | undefined> =>
  Effect.gen(function* () {
    if (!payload) return undefined;
    let text: string;
    if (typeof payload === "string") {
      text = payload;
    } else if (payload instanceof Uint8Array) {
      text = new TextDecoder().decode(payload);
    } else if (Stream.isStream(payload)) {
      text = yield* payload.pipe(
        Stream.decodeText(),
        Stream.mkString,
        Effect.orElseSucceed(() => ""),
      );
    } else {
      return undefined;
    }
    if (!text.trim()) return undefined;
    return yield* Effect.try(() => JSON.parse(text) as JsonRecord).pipe(
      Effect.orElseSucceed(() => undefined),
    );
  });

const parseShadowSyncOptions = (
  shadowNameOrOptions?: string | ShadowSyncOptions,
): { readonly shadowName?: string; readonly subscribeStreams: boolean } =>
  typeof shadowNameOrOptions === "string"
    ? { shadowName: shadowNameOrOptions, subscribeStreams: false }
    : {
        shadowName: shadowNameOrOptions?.shadowName,
        subscribeStreams: shadowNameOrOptions?.subscribeStreams ?? false,
      };

/**
 * {@link ShadowSync} implementation using `iot-data-plane` HTTP APIs for
 * reads/updates and lazy {@link DeviceClientMqtt} for `delta$` and `document$`.
 */
export const ShadowSyncMqtt = Layer.effect(
  ShadowSync,
  Effect.gen(function* () {
    const bind = yield* AWSBindings.Bind;
    const getShadowOp = yield* AWSBindings.withCredentials(iotdata.getThingShadow);
    const updateShadowOp = yield* AWSBindings.withCredentials(iotdata.updateThingShadow);
    const deviceClientFn = yield* DeviceClient;
    const awsEnvOpt = yield* Effect.serviceOption(AWSEnvironment);

    return (thing, shadowNameOrOptions) =>
      Effect.gen(function* () {
        const { shadowName, subscribeStreams } = parseShadowSyncOptions(shadowNameOrOptions);
        const thingName = yield* resolveThingName(thing);

        if (!globalThis.__ALCHEMY_RUNTIME__) {
          const { accountId, region } = Option.isSome(awsEnvOpt)
            ? yield* awsEnvOpt.value.pipe(Effect.orDie)
            : { accountId: "*", region: "us-east-1" };
          const partition = partitionOf(region);
          const env = yield* resolveLocalIotDeployEnv;
          const thingResource =
            typeof thing === "string"
              ? [
                  `arn:${partition}:iot:${region}:${accountId}:thing/${thingName}`,
                  `arn:${partition}:iot:${region}:${accountId}:thing/${thingName}/*`,
                ]
              : [thing.thingArn, Output.interpolate`${thing.thingArn}/*`];
          const shadowTopicPrefix = shadowName
            ? `$aws/things/${thingName}/shadow/name/${shadowName}`
            : `$aws/things/${thingName}/shadow`;
          const policyStatements: Array<{
            Effect: "Allow";
            Action: string[];
            Resource: any[];
          }> = [
            {
              Effect: "Allow",
              Action: ["iot:GetThingShadow", "iot:UpdateThingShadow"],
              Resource: thingResource,
            },
          ];
          if (subscribeStreams) {
            policyStatements.push(
              {
                Effect: "Allow",
                Action: ["iot:DescribeEndpoint"],
                Resource: ["*"],
              },
              {
                Effect: "Allow",
                Action: ["iot:Connect"],
                Resource: [
                  `arn:${partition}:iot:${region}:${accountId}:client/shadow-sync-${thingName}-*`,
                ],
              },
              {
                Effect: "Allow",
                Action: ["iot:Subscribe"],
                Resource: [
                  `arn:${partition}:iot:${region}:${accountId}:topicfilter/${shadowTopicPrefix}/update/delta`,
                  `arn:${partition}:iot:${region}:${accountId}:topicfilter/${shadowTopicPrefix}/update/documents`,
                ],
              },
              {
                Effect: "Allow",
                Action: ["iot:Receive"],
                Resource: [
                  `arn:${partition}:iot:${region}:${accountId}:topic/${shadowTopicPrefix}/update/delta`,
                  `arn:${partition}:iot:${region}:${accountId}:topic/${shadowTopicPrefix}/update/documents`,
                ],
              },
            );
          }
          yield* bind`AWS.IoT.ShadowSync(${thingName})`({
            policyStatements,
            ...(env ? { env } : {}),
          });
        }

        const prefix = shadowName
          ? `$aws/things/${thingName}/shadow/name/${shadowName}`
          : `$aws/things/${thingName}/shadow`;

        const makeMqttShadowStream = <A>(
          suffix: "/update/delta" | "/update/documents",
          extract: (parsed: JsonRecord) => A | undefined,
        ): Stream.Stream<A> =>
          Stream.unwrap(
            Effect.gen(function* () {
              const suffixHex = (yield* Random.nextIntBetween(0, 0xffffff)).toString(36);
              const watcherId = `shadow-sync-${thingName}-${suffixHex}`;
              const topic = `${prefix}${suffix}`;
              const client = yield* deviceClientFn(watcherId, {
                publishTopics: [],
                subscribeTopicFilters: [topic],
                receiveTopics: [topic],
              });
              yield* client.subscribe(topic, 1).pipe(Effect.orDie);
              return client.messages.pipe(
                Stream.filter((msg) => msg.topic === topic),
                Stream.mapEffect((msg) => readPayloadJson(msg.payload)),
                Stream.map((parsed) => (parsed ? extract(parsed) : undefined)),
                Stream.filter((val): val is A => val !== undefined),
              );
            }),
          );

        const updateState = (
          state: Record<string, unknown>,
          version?: number,
        ): Effect.Effect<JsonRecord, ShadowSyncError> =>
          Effect.gen(function* () {
            const res = yield* withRuntimeIotEndpoint(
              updateShadowOp({
                thingName,
                ...(shadowName ? { shadowName } : {}),
                payload: new TextEncoder().encode(JSON.stringify({ state, version })),
              }),
            ).pipe(Effect.mapError((e) => new ShadowSyncError({ message: String(e), cause: e })));
            const parsed = yield* readPayloadJson(res.payload);
            return parsed ?? {};
          });

        return {
          thingName,
          shadowName,
          get: () =>
            withRuntimeIotEndpoint(
              getShadowOp({
                thingName,
                ...(shadowName ? { shadowName } : {}),
              }),
            ).pipe(
              Effect.flatMap((res) => readPayloadJson(res.payload)),
              Effect.orElseSucceed(() => undefined),
            ),
          updateDesired: (desired, opts) => updateState({ desired }, opts?.version),
          updateReported: (reported, opts) => updateState({ reported }, opts?.version),
          delta$: makeMqttShadowStream(
            "/update/delta",
            (parsed) => (parsed.state as Record<string, unknown> | undefined) ?? parsed,
          ),
          document$: makeMqttShadowStream(
            "/update/documents",
            (parsed) => (parsed.current as JsonRecord | undefined) ?? undefined,
          ),
        };
      });
  }),
).pipe(Layer.provide(DeviceClientMqtt));
