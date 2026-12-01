import * as AWS from "@alchemy.run/aws";
import {
  KeysAndCertificate,
  Policy,
  PolicyAttachment,
  Thing,
  ThingPrincipalAttachment,
} from "@alchemy.run/aws/IoT";
import { describe, expect } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import * as iot from "@distilled.cloud/aws/iot";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";

const { test } = Test.make({ providers: AWS.providers() });

const assertCertificateGone = (certificateId: string) =>
  iot.describeCertificate({ certificateId }).pipe(
    Effect.flatMap(() => Effect.fail(new Error(`certificate ${certificateId} still exists`))),
    Effect.catchTag("ResourceNotFoundException", () => Effect.void),
    Effect.retry({
      while: (e) => e instanceof Error,
      schedule: Schedule.max([Schedule.fixed("2 seconds"), Schedule.recurs(10)]),
    }),
  );

describe.sequential(
  "AWS.IoT.Certificate",
  { tags: ["provider:aws", "provider:aws:iot", "live"] },
  () => {
    test.provider(
      "creates KeysAndCertificate with Redacted privateKey, attaches Thing+Policy, and destroys cleanly",
      (stack) =>
        Effect.gen(function* () {
          yield* stack.destroy();

          const created = yield* stack.deploy(
            Effect.gen(function* () {
              const thing = yield* Thing("CertThing", {});
              const keys = yield* KeysAndCertificate("DeviceKeys", { setAsActive: true });
              const policy = yield* Policy("DevicePolicy", {
                policyDocument: {
                  Version: "2012-10-17",
                  Statement: [{ Effect: "Allow", Action: "iot:Connect", Resource: "*" }],
                },
              });
              yield* PolicyAttachment("AttachPolicy", {
                policyName: policy.policyName,
                target: keys.certificateArn,
              });
              yield* ThingPrincipalAttachment("AttachThing", {
                thingName: thing.thingName,
                principal: keys.certificateArn,
              });
              return {
                certificateId: keys.certificateId,
                certificateArn: keys.certificateArn,
                privateKey: keys.privateKey,
                thingName: thing.thingName,
              };
            }),
          );

          expect(Redacted.isRedacted(created.privateKey)).toBe(true);
          expect(Redacted.value(created.privateKey)).toContain("PRIVATE KEY");

          const desc = yield* iot.describeCertificate({ certificateId: created.certificateId });
          expect(desc.certificateDescription?.status).toEqual("ACTIVE");

          const attached = yield* iot.listPrincipalThings({ principal: created.certificateArn });
          expect(attached.things).toContain(created.thingName);

          // Toggle certificate to INACTIVE
          yield* stack.deploy(
            Effect.gen(function* () {
              const thing = yield* Thing("CertThing", {});
              const keys = yield* KeysAndCertificate("DeviceKeys", { setAsActive: false });
              const policy = yield* Policy("DevicePolicy", {
                policyDocument: {
                  Version: "2012-10-17",
                  Statement: [{ Effect: "Allow", Action: "iot:Connect", Resource: "*" }],
                },
              });
              yield* PolicyAttachment("AttachPolicy", {
                policyName: policy.policyName,
                target: keys.certificateArn,
              });
              yield* ThingPrincipalAttachment("AttachThing", {
                thingName: thing.thingName,
                principal: keys.certificateArn,
              });
            }),
          );

          const updated = yield* iot.describeCertificate({ certificateId: created.certificateId });
          expect(updated.certificateDescription?.status).toEqual("INACTIVE");

          yield* stack.destroy();
          yield* assertCertificateGone(created.certificateId);
        }),
      { timeout: 180_000 },
    );
  },
);
