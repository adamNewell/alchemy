import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { AlchemyContext } from "alchemy/AlchemyContext";
import * as Binding from "alchemy/Binding";
import * as Output from "alchemy/Output";
import { CurrentRuntimeContext } from "alchemy/RuntimeContext";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as AWSBindings from "../AWSBindings.ts";
import * as Endpoint from "../Endpoint.ts";
import { AWSEnvironment } from "../Environment.ts";
import { partitionOf } from "../Partition.ts";
import type { Job } from "./Job.ts";
import type { Thing } from "./Thing.ts";

const readLiveDiscovery = (): { httpEndpoint?: string; wssPort?: number } | undefined => {
  try {
    const discPath =
      process.env.ALCHEMY_IOT_DISCOVERY_FILE ||
      path.join(os.homedir(), ".alchemy", "iot", "endpoints.json");
    if (!fs.existsSync(discPath)) return undefined;
    const parsed = JSON.parse(fs.readFileSync(discPath, "utf8")) as {
      pid?: number;
      httpEndpoint?: string;
      wssPort?: number;
    };
    if (parsed.pid) {
      process.kill(parsed.pid, 0);
    }
    return parsed;
  } catch {
    return undefined;
  }
};

export const resolveLiveIotHttpEndpoint = (): string | undefined => {
  if (process.env.ALCHEMY_IOT_HTTP_ENDPOINT) {
    return process.env.ALCHEMY_IOT_HTTP_ENDPOINT.replace(/\/+$/, "");
  }
  return readLiveDiscovery()?.httpEndpoint?.replace(/\/+$/, "");
};

export const resolveLiveIotWssEndpoint = (): string | undefined => {
  if (process.env.ALCHEMY_IOT_WSS_ENDPOINT) {
    return process.env.ALCHEMY_IOT_WSS_ENDPOINT;
  }
  const wssPort = readLiveDiscovery()?.wssPort;
  return wssPort ? `ws://127.0.0.1:${wssPort}/mqtt` : undefined;
};

/**
 * Shared scaffolding for AWS IoT HTTP bindings.
 *
 * NOT exported from `index.ts` — every near-identical `{Op}Http.ts` in this
 * service is a thin `Layer.effect(Cap, make…HttpBinding({ … }))` over one of
 * the builders below. Everything except the operation, the IAM action list,
 * and the identifier scope (account / thing / topic filter / client filter)
 * is boilerplate.
 */

const currentEnvironment = Effect.gen(function* () {
  const { accountId, region } = yield* AWSEnvironment.current as unknown as Effect.Effect<{
    accountId: string;
    region: string;
  }>;
  return { accountId, region };
});

const isContainerHost = (host: { readonly Type: string } | undefined): boolean =>
  host !== undefined && (host.Type.startsWith("AWS.Lambda.") || host.Type.startsWith("AWS.ECS."));

export const toHostEndpointForTarget = (
  endpoint: string,
  host: { readonly Type: string } | undefined,
): string => {
  if (!isContainerHost(host)) return endpoint;
  try {
    const u = new URL(endpoint);
    if (u.hostname === "127.0.0.1" || u.hostname === "localhost" || u.hostname === "0.0.0.0") {
      u.hostname = "host.docker.internal";
    }
    return u.toString().replace(/\/+$/, "");
  } catch {
    return endpoint;
  }
};

export const resolveLocalIotDeployEnv = Effect.gen(function* () {
  const ctx = yield* Effect.serviceOption(AlchemyContext);
  if (Option.isNone(ctx) || !ctx.value.dev) return undefined;
  const host = yield* Binding.Host;
  const httpEndpoint = resolveLiveIotHttpEndpoint();
  const wssEndpoint = resolveLiveIotWssEndpoint();
  if (!httpEndpoint && !wssEndpoint) return undefined;
  return {
    ...(httpEndpoint
      ? { ALCHEMY_IOT_HTTP_ENDPOINT: toHostEndpointForTarget(httpEndpoint, host) }
      : {}),
    ...(wssEndpoint
      ? { ALCHEMY_IOT_WSS_ENDPOINT: toHostEndpointForTarget(wssEndpoint, host) }
      : {}),
  };
});

export const withRuntimeIotEndpoint = <A, E>(eff: Effect.Effect<A, E>): Effect.Effect<A, E> =>
  Effect.gen(function* () {
    const runtime = yield* CurrentRuntimeContext;
    const ctxEndpoint = runtime
      ? yield* runtime.get<string>("ALCHEMY_IOT_HTTP_ENDPOINT")
      : undefined;
    const envEndpoint =
      ctxEndpoint ??
      (yield* Config.option(Config.String("ALCHEMY_IOT_HTTP_ENDPOINT")).pipe(
        Effect.map(Option.getOrUndefined),
        Effect.orElseSucceed(() => undefined),
      ));
    if (envEndpoint) {
      return yield* eff.pipe(Effect.provide(Endpoint.of(envEndpoint)));
    }
    const ctx = yield* Effect.serviceOption(AlchemyContext);
    if (Option.isSome(ctx) && ctx.value.dev) {
      const liveEndpoint = resolveLiveIotHttpEndpoint();
      if (liveEndpoint) {
        return yield* eff.pipe(Effect.provide(Endpoint.of(liveEndpoint)));
      }
    }
    return yield* eff;
  });

/**
 * Build the impl Effect for an account-level operation (`DescribeEndpoint`,
 * `ListThings`, `ListRetainedMessages`): the runtime callable passes the
 * caller's request through unchanged and the deploy-time half grants
 * `actions` on `*` (these IoT actions do not support resource-level
 * permissions).
 */
export const makeIotAccountHttpBinding = <I, A, E, R>(options: {
  /** Fully-qualified binding tag, e.g. `AWS.IoT.DescribeEndpoint`. */
  tag: string;
  /** The distilled operation, invoked with the caller's request as-is. */
  operation: Effect.Effect<(input: I) => Effect.Effect<A, E>, never, R>;
  /** IAM actions granted on `*`. */
  actions: readonly string[];
}) =>
  Effect.gen(function* () {
    const bind = yield* AWSBindings.Bind;
    const op = yield* AWSBindings.withCredentials(options.operation);

    return Effect.fn(function* () {
      if (!globalThis.__ALCHEMY_RUNTIME__) {
        const env = yield* resolveLocalIotDeployEnv;
        yield* bind`${options.tag}()`({
          policyStatements: [
            {
              Effect: "Allow",
              Action: [...options.actions],
              Resource: ["*"],
            },
          ],
          ...(env ? { env } : {}),
        });
      }
      return Effect.fn(options.tag)(function* (request?: I) {
        return yield* withRuntimeIotEndpoint(op((request ?? {}) as I));
      });
    });
  });

/**
 * Build the impl Effect for a thing-scoped operation (device shadows,
 * `DescribeThing`): the runtime callable injects the bound {@link Thing}'s
 * physical name as `thingName` and the deploy-time half grants `actions` on
 * the thing ARN.
 */
export const makeIotThingHttpBinding = <I extends { thingName: string }, A, E, R>(options: {
  /** Fully-qualified binding tag, e.g. `AWS.IoT.GetThingShadow`. */
  tag: string;
  /** The distilled operation; `thingName` is injected from the thing. */
  operation: Effect.Effect<(input: I) => Effect.Effect<A, E>, never, R>;
  /** IAM actions granted on the thing ARN. */
  actions: readonly string[];
}) =>
  Effect.gen(function* () {
    const bind = yield* AWSBindings.Bind;
    const op = yield* AWSBindings.withCredentials(options.operation);

    return Effect.fn(function* (thing: Thing) {
      const thingName = yield* thing.thingName;
      if (!globalThis.__ALCHEMY_RUNTIME__) {
        const env = yield* resolveLocalIotDeployEnv;
        yield* bind`${options.tag}(${thing})`({
          policyStatements: [
            {
              Effect: "Allow",
              Action: [...options.actions],
              // `thing/<name>` authorizes the classic shadow and the
              // registry; `thing/<name>/*` authorizes NAMED shadows,
              // whose IAM resource is `thing/<thingName>/<shadowName>`.
              Resource: [thing.thingArn, Output.interpolate`${thing.thingArn}/*`],
            },
          ],
          ...(env ? { env } : {}),
        });
      }
      return Effect.fn(`${options.tag}(${thing.LogicalId})`)(function* (
        request?: Omit<I, "thingName">,
      ) {
        return yield* withRuntimeIotEndpoint(
          op({
            ...request,
            thingName: yield* thingName,
          } as I),
        );
      });
    });
  });

/**
 * Build the impl Effect for a topic-scoped operation (`Publish`,
 * `GetRetainedMessage`): the binding takes an MQTT topic filter, the
 * deploy-time half grants `actions` on the matching topic ARN
 * (`arn:aws:iot:{region}:{account}:topic/{filter}`, or all topics when the
 * filter is omitted), and the runtime callable passes the caller's request
 * (which carries the concrete `topic`) through unchanged.
 */
export const makeIotTopicHttpBinding = <I, A, E, R>(options: {
  /** Fully-qualified binding tag, e.g. `AWS.IoT.Publish`. */
  tag: string;
  /** The distilled operation, invoked with the caller's request as-is. */
  operation: Effect.Effect<(input: I) => Effect.Effect<A, E>, never, R>;
  /** IAM actions granted on the topic-filter ARN. */
  actions: readonly string[];
}) =>
  Effect.gen(function* () {
    const bind = yield* AWSBindings.Bind;
    const op = yield* AWSBindings.withCredentials(options.operation);

    return Effect.fn(function* (topicFilter?: string) {
      if (!globalThis.__ALCHEMY_RUNTIME__) {
        const { accountId, region } = yield* currentEnvironment;
        const env = yield* resolveLocalIotDeployEnv;
        yield* bind`${options.tag}(${topicFilter ?? "*"})`({
          policyStatements: [
            {
              Effect: "Allow",
              Action: [...options.actions],
              Resource: [
                `arn:${partitionOf(region)}:iot:${region}:${accountId}:topic/${topicFilter ?? "*"}`,
              ],
            },
          ],
          ...(env ? { env } : {}),
        });
      }
      return Effect.fn(`${options.tag}(${topicFilter ?? "*"})`)(function* (request: I) {
        return yield* withRuntimeIotEndpoint(op(request));
      });
    });
  });

/**
 * Build the impl Effect for a client-scoped MQTT connection operation
 * (`GetConnection`, `DeleteConnection`, `ListSubscriptions`,
 * `SendDirectMessage`): the binding takes a client id filter, the
 * deploy-time half grants `actions` on the matching client ARN
 * (`arn:aws:iot:{region}:{account}:client/{filter}`, or all clients when the
 * filter is omitted), and the runtime callable passes the caller's request
 * (which carries the concrete `clientId`) through unchanged.
 */
export const makeIotClientHttpBinding = <I, A, E, R>(options: {
  /** Fully-qualified binding tag, e.g. `AWS.IoT.GetConnection`. */
  tag: string;
  /** The distilled operation, invoked with the caller's request as-is. */
  operation: Effect.Effect<(input: I) => Effect.Effect<A, E>, never, R>;
  /** IAM actions granted on the client-filter ARN. */
  actions: readonly string[];
}) =>
  Effect.gen(function* () {
    const bind = yield* AWSBindings.Bind;
    const op = yield* AWSBindings.withCredentials(options.operation);

    return Effect.fn(function* (clientIdFilter?: string) {
      if (!globalThis.__ALCHEMY_RUNTIME__) {
        const { accountId, region } = yield* currentEnvironment;
        const env = yield* resolveLocalIotDeployEnv;
        yield* bind`${options.tag}(${clientIdFilter ?? "*"})`({
          policyStatements: [
            {
              Effect: "Allow",
              Action: [...options.actions],
              Resource: [
                `arn:${partitionOf(region)}:iot:${region}:${accountId}:client/${clientIdFilter ?? "*"}`,
              ],
            },
          ],
          ...(env ? { env } : {}),
        });
      }
      return Effect.fn(`${options.tag}(${clientIdFilter ?? "*"})`)(function* (request: I) {
        return yield* withRuntimeIotEndpoint(op(request));
      });
    });
  });

/**
 * Shared HTTP binding for job-scoped operations (`CreateJob`, `CancelJob`,
 * `DescribeJob`, `ListJobExecutionsForJob`). Defaults to `*` when no `Job`
 * or job ID filter is passed.
 */
export const makeIotJobHttpBinding = <I, A, E, R>(options: {
  tag: string;
  operation: Effect.Effect<(input: I) => Effect.Effect<A, E>, never, R>;
  actions: readonly string[];
  extraResources?: (partition: string, region: string, accountId: string) => readonly string[];
}) =>
  Effect.gen(function* () {
    const bind = yield* AWSBindings.Bind;
    const op = yield* AWSBindings.withCredentials(options.operation);

    return Effect.fn(function* (jobOrFilter?: Job | string) {
      const filter =
        jobOrFilter === undefined
          ? "*"
          : typeof jobOrFilter === "string"
            ? jobOrFilter
            : yield* yield* jobOrFilter.jobId;
      if (!globalThis.__ALCHEMY_RUNTIME__) {
        const { accountId, region } = yield* currentEnvironment;
        const partition = partitionOf(region);
        const env = yield* resolveLocalIotDeployEnv;
        const extra = options.extraResources?.(partition, region, accountId) ?? [];
        yield* bind`${options.tag}(${filter})`({
          policyStatements: [
            {
              Effect: "Allow",
              Action: [...options.actions],
              Resource: [`arn:${partition}:iot:${region}:${accountId}:job/${filter}`, ...extra],
            },
          ],
          ...(env ? { env } : {}),
        });
      }
      return Effect.fn(`${options.tag}(${filter})`)(function* (request: I) {
        return yield* withRuntimeIotEndpoint(op(request));
      });
    });
  });

/**
 * Shared HTTP binding for thing-scoped operations (`DescribeJobExecution`,
 * `ListJobExecutionsForThing`, `GetPendingJobExecutions`, `StartNextPendingJobExecution`,
 * `UpdateJobExecution`, `StartCommandExecution`). Defaults to `*` when no `Thing`
 * or thingName filter is passed.
 */
export const makeIotThingFilterHttpBinding = <I, A, E, R>(options: {
  tag: string;
  operation: Effect.Effect<(input: I) => Effect.Effect<A, E>, never, R>;
  actions: readonly string[];
  extraResources?: (partition: string, region: string, accountId: string) => readonly string[];
}) =>
  Effect.gen(function* () {
    const bind = yield* AWSBindings.Bind;
    const op = yield* AWSBindings.withCredentials(options.operation);

    return Effect.fn(function* (thingOrFilter?: Thing | string) {
      const filter =
        thingOrFilter === undefined
          ? "*"
          : typeof thingOrFilter === "string"
            ? thingOrFilter
            : yield* yield* thingOrFilter.thingName;
      if (!globalThis.__ALCHEMY_RUNTIME__) {
        const { accountId, region } = yield* currentEnvironment;
        const partition = partitionOf(region);
        const env = yield* resolveLocalIotDeployEnv;
        const extra = options.extraResources?.(partition, region, accountId) ?? [];
        yield* bind`${options.tag}(${filter})`({
          policyStatements: [
            {
              Effect: "Allow",
              Action: [...options.actions],
              Resource: [`arn:${partition}:iot:${region}:${accountId}:thing/${filter}`, ...extra],
            },
          ],
          ...(env ? { env } : {}),
        });
      }
      return Effect.fn(`${options.tag}(${filter})`)(function* (request: I) {
        return yield* withRuntimeIotEndpoint(op(request));
      });
    });
  });
