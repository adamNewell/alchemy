import * as iot from "@distilled.cloud/aws/iot";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import type { Providers } from "../Providers.ts";

export interface ThingGroupMembershipProps {
  /** Name of the thing to add to the thing group. */
  thingName?: string;
  /** ARN of the thing to add to the thing group. */
  thingArn?: string;
  /** Name of the thing group. */
  thingGroupName?: string;
  /** ARN of the thing group. */
  thingGroupArn?: string;
  /** Override dynamic thing group membership rules. */
  overrideDynamicGroups?: boolean;
}

export interface ThingGroupMembership extends Resource<
  "AWS.IoT.ThingGroupMembership",
  ThingGroupMembershipProps,
  {
    thingName?: string;
    thingArn?: string;
    thingGroupName?: string;
    thingGroupArn?: string;
  },
  never,
  Providers
> {}

/** Adds an AWS IoT Thing to a static Thing Group. @resource */
export const ThingGroupMembership = Resource<ThingGroupMembership>("AWS.IoT.ThingGroupMembership");

const extractThingName = (thingName?: string, thingArn?: string): string | undefined =>
  thingName ?? (thingArn ? thingArn.split(":thing/")[1] : undefined);

const extractGroupName = (thingGroupName?: string, thingGroupArn?: string): string | undefined =>
  thingGroupName ?? (thingGroupArn ? thingGroupArn.split(":thinggroup/")[1] : undefined);

export const ThingGroupMembershipProvider = () =>
  Provider.effect(
    ThingGroupMembership,
    Effect.gen(function* () {
      return ThingGroupMembership.Provider.of({
        stables: ["thingName", "thingArn", "thingGroupName", "thingGroupArn"],
        // AWS IoT has no global list API for thing-group memberships across all things/groups.
        list: () => Effect.succeed([]),
        read: Effect.fn(function* ({ olds, output }) {
          const thingName = extractThingName(
            output?.thingName ?? olds?.thingName,
            output?.thingArn ?? olds?.thingArn,
          );
          const groupName = extractGroupName(
            output?.thingGroupName ?? olds?.thingGroupName,
            output?.thingGroupArn ?? olds?.thingGroupArn,
          );
          const groupArn = output?.thingGroupArn ?? olds?.thingGroupArn;
          if (!thingName || (!groupName && !groupArn)) return undefined;
          const found = yield* iot.listThingGroupsForThing.pages({ thingName }).pipe(
            Stream.runCollect,
            Effect.map((chunk) =>
              Array.from(chunk).some((page) =>
                (page.thingGroups ?? []).some(
                  (g) =>
                    (groupName !== undefined && g.groupName === groupName) ||
                    (groupArn !== undefined && g.groupArn === groupArn),
                ),
              ),
            ),
            Effect.catchTag("ResourceNotFoundException", () => Effect.succeed(false)),
          );
          if (!found) return undefined;
          return {
            thingName: output?.thingName ?? olds?.thingName,
            thingArn: output?.thingArn ?? olds?.thingArn,
            thingGroupName: output?.thingGroupName ?? olds?.thingGroupName,
            thingGroupArn: output?.thingGroupArn ?? olds?.thingGroupArn,
          };
        }),
        diff: Effect.fn(function* ({ news, olds }) {
          if (!isResolved(news)) return undefined;
          if (
            news.thingName !== olds?.thingName ||
            news.thingArn !== olds?.thingArn ||
            news.thingGroupName !== olds?.thingGroupName ||
            news.thingGroupArn !== olds?.thingGroupArn ||
            news.overrideDynamicGroups !== olds?.overrideDynamicGroups
          ) {
            return { action: "replace" as const };
          }
          return undefined;
        }),
        reconcile: Effect.fn(function* ({ news, session }) {
          yield* iot.addThingToThingGroup({
            thingName: news.thingName,
            thingArn: news.thingArn,
            thingGroupName: news.thingGroupName,
            thingGroupArn: news.thingGroupArn,
            overrideDynamicGroups: news.overrideDynamicGroups,
          });
          const label = `${news.thingGroupName ?? news.thingGroupArn ?? ""}:${news.thingName ?? news.thingArn ?? ""}`;
          yield* session.note(label);
          return {
            thingName: news.thingName,
            thingArn: news.thingArn,
            thingGroupName: news.thingGroupName,
            thingGroupArn: news.thingGroupArn,
          };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* iot
            .removeThingFromThingGroup({
              thingName: output.thingName,
              thingArn: output.thingArn,
              thingGroupName: output.thingGroupName,
              thingGroupArn: output.thingGroupArn,
            })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
        }),
      });
    }),
  );
