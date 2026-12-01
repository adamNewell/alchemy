import * as iot from "@distilled.cloud/aws/iot";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import type { Providers } from "../Providers.ts";

export interface ThingPrincipalAttachmentProps {
  thingName: string;
  principal: string;
  thingPrincipalType?: "EXCLUSIVE_THING" | "NON_EXCLUSIVE_THING";
}

export interface ThingPrincipalAttachment extends Resource<
  "AWS.IoT.ThingPrincipalAttachment",
  ThingPrincipalAttachmentProps,
  {
    thingName: string;
    principal: string;
    thingPrincipalType: "EXCLUSIVE_THING" | "NON_EXCLUSIVE_THING";
  },
  never,
  Providers
> {}

/** Attaches a certificate or Cognito principal to an AWS IoT Thing. @resource */
export const ThingPrincipalAttachment = Resource<ThingPrincipalAttachment>(
  "AWS.IoT.ThingPrincipalAttachment",
);

export const ThingPrincipalAttachmentProvider = () =>
  Provider.effect(
    ThingPrincipalAttachment,
    Effect.gen(function* () {
      return ThingPrincipalAttachment.Provider.of({
        stables: ["thingName", "principal"],
        // AWS IoT has no global list API for thing-principal attachments across all things.
        list: () => Effect.succeed([]),
        read: Effect.fn(function* ({ olds, output }) {
          const thingName = output?.thingName ?? olds?.thingName;
          const principal = output?.principal ?? olds?.principal;
          if (!thingName || !principal) return undefined;
          const found = yield* iot.listThingPrincipals.pages({ thingName }).pipe(
            Stream.runCollect,
            Effect.map((chunk) =>
              Array.from(chunk).some((page) => (page.principals ?? []).includes(principal)),
            ),
            Effect.catchTag("ResourceNotFoundException", () => Effect.succeed(false)),
          );
          if (!found) return undefined;
          return {
            thingName,
            principal,
            thingPrincipalType:
              output?.thingPrincipalType ?? olds?.thingPrincipalType ?? "NON_EXCLUSIVE_THING",
          };
        }),
        diff: Effect.fn(function* ({ news, olds }) {
          if (!isResolved(news)) return undefined;
          if (
            news.thingName !== olds?.thingName ||
            news.principal !== olds?.principal ||
            news.thingPrincipalType !== olds?.thingPrincipalType
          ) {
            return { action: "replace" as const };
          }
          return undefined;
        }),
        reconcile: Effect.fn(function* ({ news, session }) {
          yield* iot.attachThingPrincipal({
            thingName: news.thingName,
            principal: news.principal,
            thingPrincipalType: news.thingPrincipalType,
          });
          yield* session.note(`${news.thingName}:${news.principal}`);
          return {
            thingName: news.thingName,
            principal: news.principal,
            thingPrincipalType: news.thingPrincipalType ?? "NON_EXCLUSIVE_THING",
          };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* iot
            .detachThingPrincipal({ thingName: output.thingName, principal: output.principal })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
        }),
      });
    }),
  );
