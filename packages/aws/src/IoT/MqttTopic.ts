import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { mqttTopicMatches } from "./internal.ts";

export class MqttTopicError extends Data.TaggedError("AWS.IoT.MqttTopicError")<{
  readonly message: string;
  readonly cause?: unknown;
}> {}

/** Pairs an MQTT topic or filter with an Effect `Schema` for typed payloads. */
export interface MqttTopic<S extends Schema.Top> {
  readonly topic: string;
  readonly schema: S;
  readonly encode: (value: S["Type"]) => Effect.Effect<Uint8Array, MqttTopicError>;
  readonly decode: (payload: Uint8Array | string) => Effect.Effect<S["Type"], MqttTopicError>;
  readonly matches: (concreteTopic: string) => boolean;
}

/** Create a schema-typed {@link MqttTopic}. */
export function makeMqttTopic<S extends Schema.Top>(topic: string, schema: S): MqttTopic<S> {
  const decodeUnknown = Schema.decodeUnknownEffect(schema as unknown as Schema.Codec<S["Type"]>);
  const encodeUnknown = Schema.encodeUnknownEffect(schema as unknown as Schema.Codec<S["Type"]>);

  return {
    topic,
    schema,
    encode: (value) =>
      Effect.gen(function* () {
        const encoded = yield* encodeUnknown(value).pipe(
          Effect.mapError(
            (err) =>
              new MqttTopicError({
                message: `MqttTopic encode failed for ${topic}: ${String(err)}`,
                cause: err,
              }),
          ),
        );
        return new TextEncoder().encode(JSON.stringify(encoded));
      }),
    decode: (payload) =>
      Effect.gen(function* () {
        const text = typeof payload === "string" ? payload : new TextDecoder().decode(payload);
        const parsed = yield* Effect.try({
          try: () => JSON.parse(text) as unknown,
          catch: (err) =>
            new MqttTopicError({
              message: `MqttTopic JSON parse failed for ${topic}: ${String(err)}`,
              cause: err,
            }),
        });
        return yield* decodeUnknown(parsed).pipe(
          Effect.mapError(
            (err) =>
              new MqttTopicError({
                message: `MqttTopic decode failed for ${topic}: ${String(err)}`,
                cause: err,
              }),
          ),
        );
      }),
    matches: (concreteTopic) => mqttTopicMatches(topic, concreteTopic),
  };
}

export const MqttTopic = {
  make: makeMqttTopic,
};
