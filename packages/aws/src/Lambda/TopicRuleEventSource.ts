import * as Namespace from "alchemy/Namespace";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { sanitizeRuleName } from "../IoT/internal.ts";
import { TopicRule } from "../IoT/TopicRule.ts";
import {
  type IoTMessage,
  TopicRuleEventSource as IoTTopicRuleEventSource,
  type TopicRuleEventSourceProps,
  type TopicRuleEventSourceService,
} from "../IoT/TopicRuleEventSource.ts";
import * as Lambda from "./Function.ts";
import { Permission as LambdaPermission } from "./Permission.ts";

/**
 * IoT rule actions pass the SQL `SELECT` result directly as the Lambda event
 * (an object, or an array/primitive when `rawPayload: true`). Exclude
 * Records-based AWS events (SQS/S3/SNS/DynamoDB) and HTTP invocations
 * (`requestContext`) so one function can handle both IoT and HTTP events.
 */
export const isIoTMessage = (event: any, allowNonObject = false): event is IoTMessage => {
  if (event == null) return false;
  if (typeof event !== "object") return allowNonObject;
  if (Array.isArray(event)) return allowNonObject;
  return !("Records" in event) && !("requestContext" in event);
};

/**
 * Injects `'${ruleKey}' AS __alchemy_iot_rule` into a `SELECT ... FROM ...`
 * query to route messages when multiple rules target one Lambda.
 * Skips `SELECT VALUE` queries and SQL that already selects `__alchemy_iot_rule`.
 */
export const injectRuleTagIntoSql = (
  sql: string,
  ruleKey: string,
): { readonly sql: string; readonly tagged: boolean } => {
  if (/__alchemy_iot_rule\b/i.test(sql) || /^\s*SELECT\s+VALUE\b/i.test(sql)) {
    return { sql, tagged: false };
  }
  let inSingleQuote = false;
  let depth = 0;
  for (let i = 0; i < sql.length; i++) {
    const ch = sql[i]!;
    if (inSingleQuote) {
      if (ch === "'") {
        if (sql[i + 1] === "'") i++;
        else inSingleQuote = false;
      }
      continue;
    }
    if (ch === "'") {
      inSingleQuote = true;
      continue;
    }
    if (ch === "(") {
      depth++;
      continue;
    }
    if (ch === ")") {
      if (depth > 0) depth--;
      continue;
    }
    if (depth === 0 && /\sFROM\s/i.test(sql.slice(i, i + 6))) {
      const before = sql.slice(0, i).trimEnd();
      const after = sql.slice(i);
      return {
        sql: `${before}, '${ruleKey}' AS __alchemy_iot_rule${after}`,
        tagged: true,
      };
    }
  }
  return { sql, tagged: false };
};

/** @binding */
export const TopicRuleEventSource = Layer.effect(
  IoTTopicRuleEventSource,
  // @effect-diagnostics-next-line missingEffectContext:off
  Effect.gen(function* () {
    const host = yield* Lambda.eventSourceHost("AWS.Lambda.TopicRuleEventSource");
    const Rule = yield* TopicRule;
    const Permission = yield* LambdaPermission;

    return Effect.fn(function* <Req = never>(
      topicFilter: string,
      props: TopicRuleEventSourceProps,
      process: (stream: Stream.Stream<IoTMessage>) => Effect.Effect<void, never, Req>,
    ) {
      const ruleName = props.existingRule
        ? undefined
        : (props.ruleName ?? sanitizeRuleName(`${host.LogicalId}_${topicFilter}`));
      const ruleKey = props.existingRule ? props.existingRule.LogicalId : ruleName!;
      const awsIotSqlVersion = props.awsIotSqlVersion ?? "2016-03-23";
      const prepared = props.existingRule
        ? { sql: props.sql ?? "", tagged: false }
        : props.rawPayload
          ? { sql: props.sql ?? `SELECT * FROM '${topicFilter}'`, tagged: false }
          : props.sql !== undefined
            ? injectRuleTagIntoSql(props.sql, ruleKey)
            : {
                sql: `SELECT *, '${ruleKey}' AS __alchemy_iot_rule FROM '${topicFilter}'`,
                tagged: true,
              };

      // Deploy-time: create the IoT topic rule with a Lambda action targeting
      // this function, and grant iot.amazonaws.com permission to invoke it
      // (scoped to the rule ARN). Skipped once running inside the deployed
      // function, where the only work is registering the runtime handler.
      if (!globalThis.__ALCHEMY_RUNTIME__) {
        yield* Namespace.push(
          host.LogicalId,
          Effect.gen(function* () {
            if (props.existingRule) {
              yield* props.existingRule.bind`AWS.Lambda.TopicRuleEventSource(${host})`({
                actions: [{ lambda: { functionArn: Lambda.qualifiedArnOf(host) } }],
              });
              yield* Permission(`AWS.IoT.TopicRuleInvoke(${props.existingRule.LogicalId})`, {
                action: "lambda:InvokeFunction",
                functionName: Lambda.qualifiedNameOf(host),
                principal: "iot.amazonaws.com",
                sourceArn: props.existingRule.ruleArn,
              });
              return;
            }
            const rule = yield* Rule(`${host.LogicalId}-TopicRule-${ruleName}`, {
              ruleName: ruleName!,
              sql: prepared.sql,
              awsIotSqlVersion,
              actions: [{ lambda: { functionArn: Lambda.qualifiedArnOf(host) } }],
            });

            yield* Permission(`AWS.IoT.TopicRuleInvoke(${ruleName})`, {
              action: "lambda:InvokeFunction",
              functionName: Lambda.qualifiedNameOf(host),
              principal: "iot.amazonaws.com",
              sourceArn: rule.ruleArn,
            });
          }),
        );
      }

      yield* host.listen(
        Effect.gen(function* () {
          return (event: any) => {
            if (!isIoTMessage(event, props.rawPayload === true)) return;
            const ruleTag =
              event != null &&
              typeof event === "object" &&
              !Array.isArray(event) &&
              typeof event.__alchemy_iot_rule === "string"
                ? event.__alchemy_iot_rule
                : undefined;
            if (!props.existingRule && prepared.tagged) {
              if (ruleTag !== ruleKey) return;
            } else if (ruleTag !== undefined && ruleTag !== ruleKey) {
              return;
            }
            const cleanEvent =
              ruleTag !== undefined
                ? Object.fromEntries(
                    Object.entries(event).filter(([k]) => k !== "__alchemy_iot_rule"),
                  )
                : event;
            if (props.match !== undefined && !props.match(cleanEvent)) return;
            return process(Stream.fromArray([cleanEvent])).pipe(Effect.orDie);
          };
        }),
      );
    }) as TopicRuleEventSourceService;
  }),
);
