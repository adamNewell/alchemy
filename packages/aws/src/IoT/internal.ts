import * as iot from "@distilled.cloud/aws/iot";
import { createInternalTags, diffTags } from "alchemy/Tags";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import type { Thing } from "./Thing.ts";

/** Resolves a `Thing` resource or string into its physical `thingName`. */
export const resolveThingName = (thing: Thing | string): Effect.Effect<string> =>
  Effect.gen(function* () {
    return typeof thing === "string" ? thing : yield* yield* thing.thingName;
  });

/** Matches an MQTT topic against a filter (`+`, `#`, `$share/{group}/`, and §4.7.2 `$`-prefix rules). */
export const mqttTopicMatches = (filter: string, topic: string): boolean => {
  if (!filter || filter.includes("\0")) return false;
  let effectiveFilter = filter;
  if (filter.startsWith("$share/")) {
    const afterPrefix = filter.slice("$share/".length);
    const slashIdx = afterPrefix.indexOf("/");
    if (slashIdx <= 0 || slashIdx === afterPrefix.length - 1) return false;
    effectiveFilter = afterPrefix.slice(slashIdx + 1);
  }
  const filterSegs = effectiveFilter.split("/");
  const topicSegs = topic.split("/");

  // MQTT §4.7.2: wildcards at root (+ or #) must not match $-prefixed topics
  if (topic.startsWith("$") && (filterSegs[0] === "+" || filterSegs[0] === "#")) {
    return false;
  }

  let i = 0;
  for (; i < filterSegs.length; i++) {
    const fSeg = filterSegs[i]!;
    if (fSeg === "#") {
      return i === filterSegs.length - 1;
    }
    if (i >= topicSegs.length) {
      return false;
    }
    if (fSeg !== "+" && fSeg !== topicSegs[i]) {
      return false;
    }
  }
  return i === topicSegs.length;
};

/** Detaches all Things from a certificate before `DeleteCertificate` to avoid `DeleteConflictException`. */
export const detachAllCertificateThings = Effect.fn(function* (certificateArn: string) {
  const pages = yield* iot.listPrincipalThings.pages({ principal: certificateArn }).pipe(
    Stream.runCollect,
    Effect.catchTag("ResourceNotFoundException", () => Effect.succeed([])),
  );
  const thingNames = Array.from(pages).flatMap((p) => p.things ?? []);
  for (const thingName of thingNames) {
    yield* iot
      .detachThingPrincipal({ thingName, principal: certificateArn })
      .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
  }
});

/**
 * IoT rule names accept only `[a-zA-Z0-9_]`. Coerce any other character
 * (hyphens from generated physical names, colons, etc.) to an underscore so
 * a name derived from the stack/id/stage is always valid.
 */
export const sanitizeRuleName = (name: string): string => name.replace(/[^a-zA-Z0-9_]/g, "_");

/**
 * Reads the observed tag map for an IoT resource ARN. A missing resource
 * yields `{}` so callers treat it as "no tags observed".
 */
export const readIotTags = Effect.fn(function* (resourceArn: string) {
  const { tags } = yield* iot
    .listTagsForResource({ resourceArn })
    .pipe(
      Effect.catchTag("ResourceNotFoundException", () => Effect.succeed({ tags: [] as iot.Tag[] })),
    );
  const record: Record<string, string> = {};
  for (const tag of tags ?? []) {
    if (tag.Value !== undefined) record[tag.Key] = tag.Value;
  }
  return record;
});

/**
 * Reconciles the tags on an IoT resource to `{ ...user, ...internal }`,
 * diffing against the OBSERVED cloud tags (so adoption converges). Applies
 * only the delta: `tagResource` for upserts, `untagResource` for removals.
 */
export const syncIotTags = Effect.fn(function* (
  resourceArn: string,
  id: string,
  userTags: Record<string, string> | undefined,
) {
  const internalTags = yield* createInternalTags(id);
  const desired = { ...userTags, ...internalTags };
  const observed = yield* readIotTags(resourceArn);
  const { upsert, removed } = diffTags(observed, desired);
  if (upsert.length > 0) {
    yield* iot.tagResource({
      resourceArn,
      tags: upsert.map((t) => ({ Key: t.Key, Value: t.Value })),
    });
  }
  if (removed.length > 0) {
    yield* iot.untagResource({ resourceArn, tagKeys: removed });
  }
});
