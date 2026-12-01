import * as iot from "@distilled.cloud/aws/iot";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Effect from "effect/Effect";
import type { Providers } from "../Providers.ts";

export interface LoggingOptionsProps {
  roleArn: string;
  defaultLogLevel?: "DEBUG" | "INFO" | "ERROR" | "WARN" | "DISABLED";
}

export interface LoggingOptions extends Resource<
  "AWS.IoT.LoggingOptions",
  LoggingOptionsProps,
  { roleArn: string; defaultLogLevel: "DEBUG" | "INFO" | "ERROR" | "WARN" | "DISABLED" },
  never,
  Providers
> {}

/** Account-level AWS IoT v2 Logging Options. @resource */
export const LoggingOptions = Resource<LoggingOptions>("AWS.IoT.LoggingOptions");

export const LoggingOptionsProvider = () =>
  Provider.effect(
    LoggingOptions,
    Effect.gen(function* () {
      const readCurrent = Effect.fn(function* () {
        const res = yield* iot
          .getV2LoggingOptions({})
          .pipe(Effect.catchTag("NotConfiguredException", () => Effect.undefined));
        if (!res?.roleArn) return undefined;
        return {
          roleArn: res.roleArn,
          defaultLogLevel: (res.defaultLogLevel ?? "INFO") as
            | "DEBUG"
            | "INFO"
            | "ERROR"
            | "WARN"
            | "DISABLED",
        };
      });

      return LoggingOptions.Provider.of({
        // Account singleton; AWS IoT has no list API.
        list: () => readCurrent().pipe(Effect.map((current) => (current ? [current] : []))),
        read: Effect.fn(function* () {
          return yield* readCurrent();
        }),
        reconcile: Effect.fn(function* ({ news, session }) {
          const level = news.defaultLogLevel ?? "INFO";
          yield* iot.setV2LoggingOptions({
            roleArn: news.roleArn,
            defaultLogLevel: level,
          });
          yield* session.note(level);
          return { roleArn: news.roleArn, defaultLogLevel: level };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* iot
            .setV2LoggingOptions({ roleArn: output.roleArn, defaultLogLevel: "DISABLED" })
            .pipe(
              Effect.catchIf(
                (e) => (e as { _tag?: string })._tag === "NotConfiguredException",
                () => Effect.void,
              ),
            );
        }),
      });
    }),
  );
