import * as AWS from "@alchemy.run/aws";
import { Thing, ThingGroup, ThingGroupMembership } from "@alchemy.run/aws/IoT";
import { describe, expect } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import * as iot from "@distilled.cloud/aws/iot";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

const { test } = Test.make({ providers: AWS.providers() });

const assertThingGroupGone = (thingGroupName: string) =>
  iot.describeThingGroup({ thingGroupName }).pipe(
    Effect.flatMap(() => Effect.fail(new Error(`thing group ${thingGroupName} still exists`))),
    Effect.catchTag("ResourceNotFoundException", () => Effect.void),
    Effect.retry({
      while: (e) => e instanceof Error,
      schedule: Schedule.max([Schedule.fixed("2 seconds"), Schedule.recurs(10)]),
    }),
  );

describe.sequential(
  "AWS.IoT.ThingGroup",
  { tags: ["provider:aws", "provider:aws:iot", "live"] },
  () => {
    test.provider(
      "creates a thing group with membership, updates attributes, and deletes cleanly",
      (stack) =>
        Effect.gen(function* () {
          yield* stack.destroy();

          const created = yield* stack.deploy(
            Effect.gen(function* () {
              const thing = yield* Thing("GroupSensor", {
                attributes: { location: "rack-1" },
              });
              const group = yield* ThingGroup("FleetGroup", {
                attributes: { tier: "alpha" },
              });
              yield* ThingGroupMembership("Membership", {
                thingName: thing.thingName,
                thingGroupName: group.thingGroupName,
              });
              return {
                thingName: thing.thingName,
                thingGroupName: group.thingGroupName,
              };
            }),
          );

          const desc = yield* iot.describeThingGroup({
            thingGroupName: created.thingGroupName,
          });
          expect(desc.thingGroupProperties?.attributePayload?.attributes?.tier).toEqual("alpha");

          const members = yield* iot.listThingsInThingGroup({
            thingGroupName: created.thingGroupName,
          });
          expect(members.things).toContain(created.thingName);

          // Update group attributes
          yield* stack.deploy(
            Effect.gen(function* () {
              const thing = yield* Thing("GroupSensor", {
                attributes: { location: "rack-1" },
              });
              const group = yield* ThingGroup("FleetGroup", {
                attributes: { tier: "beta" },
              });
              yield* ThingGroupMembership("Membership", {
                thingName: thing.thingName,
                thingGroupName: group.thingGroupName,
              });
            }),
          );
          const updated = yield* iot.describeThingGroup({
            thingGroupName: created.thingGroupName,
          });
          expect(updated.thingGroupProperties?.attributePayload?.attributes?.tier).toEqual("beta");

          yield* stack.destroy();
          yield* assertThingGroupGone(created.thingGroupName);
        }),
      { timeout: 180_000 },
    );
  },
);
