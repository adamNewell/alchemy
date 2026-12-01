import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import type { TopicRule } from "./TopicRule.ts";
import {
  TopicRuleEventSource,
  type IoTMessage,
  type TopicRuleEventSourceProps,
} from "./TopicRuleEventSource.ts";

export interface TopicRuleErrorContext {
  readonly ruleName: string;
  readonly payload: IoTMessage;
  readonly error: unknown;
}

/**
 * Wires a {@link TopicRule} (or topic filter) through {@link TopicRuleEventSource}
 * with optional `onError` handling and `match` filtering.
 */
export const consumeTopicRule = <E, R>(
  ruleOrFilter: TopicRule | string,
  handler: (message: IoTMessage) => Effect.Effect<void, E, R>,
  options?: {
    readonly ruleName?: string;
    readonly sql?: string;
    readonly awsIotSqlVersion?: string;
    readonly match?: (message: IoTMessage) => boolean;
    readonly onError?: (ctx: TopicRuleErrorContext) => Effect.Effect<void, never, R>;
  },
): Effect.Effect<void, never, TopicRuleEventSource | R> =>
  Effect.gen(function* () {
    const isStringFilter = typeof ruleOrFilter === "string";
    const ruleName = isStringFilter
      ? (options?.ruleName ?? ruleOrFilter)
      : (options?.ruleName ?? ruleOrFilter.LogicalId);
    const topicFilter = isStringFilter ? ruleOrFilter : ruleOrFilter.LogicalId;
    const props: TopicRuleEventSourceProps = {
      ruleName: isStringFilter ? options?.ruleName : undefined,
      sql: options?.sql,
      awsIotSqlVersion: options?.awsIotSqlVersion,
      ...(isStringFilter ? {} : { existingRule: ruleOrFilter }),
      ...(options?.match ? { match: options.match } : {}),
    };

    const source = yield* TopicRuleEventSource;
    const context = yield* Effect.context<R>();
    yield* source(topicFilter, props, (stream) =>
      stream.pipe(
        Stream.runForEach((msg) =>
          handler(msg).pipe(
            Effect.catch((err) =>
              options?.onError
                ? options.onError({
                    ruleName,
                    payload: msg,
                    error: err,
                  })
                : Effect.void,
            ),
            Effect.provide(context),
          ),
        ),
      ),
    );
  });
