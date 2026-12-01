import * as iot from "@distilled.cloud/aws/iot";
import { Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import { createPhysicalName } from "alchemy/PhysicalName";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { hasAlchemyTags } from "alchemy/Tags";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import type { Providers } from "../Providers.ts";
import { readIotTags, syncIotTags } from "./internal.ts";

export interface ThingGroupProps {
  /** Name of the thing group. Changing it replaces the thing group. */
  thingGroupName?: string;
  /** Name of the parent thing group. Changing it replaces the thing group. */
  parentGroupName?: string;
  /** String attributes to store on the thing group. */
  attributes?: Record<string, string>;
  /** User tags to attach to the thing group. */
  tags?: Record<string, string>;
}

export interface ThingGroupLookup {
  thingGroupName: string;
}

export interface ThingGroup extends Resource<
  "AWS.IoT.ThingGroup",
  ThingGroupProps,
  { thingGroupName: string; thingGroupArn: string; thingGroupId: string },
  never,
  Providers,
  ThingGroupLookup
> {}

/** An AWS IoT Thing Group. @resource */
export const ThingGroup = Resource<ThingGroup>("AWS.IoT.ThingGroup");

export const ThingGroupProvider = () =>
  Provider.effect(
    ThingGroup,
    Effect.gen(function* () {
      const createName = Effect.fn(function* (id: string, props: ThingGroupProps) {
        return props.thingGroupName ?? (yield* createPhysicalName({ id }));
      });

      return ThingGroup.Provider.of({
        stables: ["thingGroupName", "thingGroupArn", "thingGroupId"],
        lookup: Effect.fn(function* ({ thingGroupName }) {
          const found = yield* iot
            .describeThingGroup({ thingGroupName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.thingGroupArn) return undefined;
          return {
            thingGroupName: found.thingGroupName ?? thingGroupName,
            thingGroupArn: found.thingGroupArn,
            thingGroupId: found.thingGroupId!,
          };
        }),
        list: () =>
          iot.listThingGroups.pages({}).pipe(
            Stream.runCollect,
            Effect.map((chunk) =>
              Array.from(chunk).flatMap((page) =>
                (page.thingGroups ?? [])
                  .filter((g) => g.groupName != null && g.groupArn != null)
                  .map((g) => ({
                    thingGroupName: g.groupName!,
                    thingGroupArn: g.groupArn!,
                    thingGroupId: "",
                  })),
              ),
            ),
          ),
        read: Effect.fn(function* ({ id, olds, output }) {
          const thingGroupName =
            output?.thingGroupName ??
            (olds ? yield* createName(id, olds) : yield* createPhysicalName({ id }));
          const found = yield* iot
            .describeThingGroup({ thingGroupName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.thingGroupArn) return undefined;
          const attrs = {
            thingGroupName: found.thingGroupName ?? thingGroupName,
            thingGroupArn: found.thingGroupArn,
            thingGroupId: found.thingGroupId!,
          };
          const tags = yield* readIotTags(attrs.thingGroupArn);
          return (yield* hasAlchemyTags(id, tags)) ? attrs : Unowned(attrs);
        }),
        diff: Effect.fn(function* ({ id, news, olds }) {
          if (!isResolved(news)) return undefined;
          const oldName = olds ? yield* createName(id, olds) : undefined;
          const newName = yield* createName(id, news);
          if (oldName !== newName || news.parentGroupName !== olds?.parentGroupName) {
            return { action: "replace" as const };
          }
          return undefined;
        }),
        reconcile: Effect.fn(function* ({ id, news, output, session }) {
          const thingGroupName = output?.thingGroupName ?? (yield* createName(id, news));

          let live = yield* iot
            .describeThingGroup({ thingGroupName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));

          let thingGroupArn = live?.thingGroupArn;
          let thingGroupId = live?.thingGroupId;
          if (thingGroupArn === undefined) {
            const res = yield* iot
              .createThingGroup({
                thingGroupName,
                parentGroupName: news.parentGroupName,
                thingGroupProperties: news.attributes
                  ? { attributePayload: { attributes: news.attributes } }
                  : undefined,
              })
              .pipe(Effect.catchTag("ResourceAlreadyExistsException", () => Effect.undefined));
            if (res?.thingGroupArn) {
              thingGroupArn = res.thingGroupArn;
              thingGroupId = res.thingGroupId!;
            } else {
              live = yield* iot.describeThingGroup({ thingGroupName });
              thingGroupArn = live.thingGroupArn!;
              thingGroupId = live.thingGroupId!;
            }
          } else {
            yield* iot.updateThingGroup({
              thingGroupName,
              thingGroupProperties: news.attributes
                ? { attributePayload: { attributes: news.attributes, merge: false } }
                : {},
            });
          }

          yield* syncIotTags(thingGroupArn, id, news.tags);

          yield* session.note(thingGroupName);
          return {
            thingGroupName,
            thingGroupArn,
            thingGroupId: thingGroupId!,
          };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* iot.deleteThingGroup({ thingGroupName: output.thingGroupName }).pipe(
            Effect.catchIf(
              (e) => (e as { _tag?: string })._tag === "ResourceNotFoundException",
              () => Effect.void,
            ),
          );
        }),
      });
    }),
  );
