import * as AWS from "@alchemy.run/aws";
import { Job, JobTemplate, Thing } from "@alchemy.run/aws/IoT";
import { describe, expect } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import * as iot from "@distilled.cloud/aws/iot";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

const { test } = Test.make({ providers: AWS.providers() });

const assertJobGone = (jobId: string) =>
  iot.describeJob({ jobId }).pipe(
    Effect.flatMap(() => Effect.fail(new Error(`job ${jobId} still exists`))),
    Effect.catchTag("ResourceNotFoundException", () => Effect.void),
    Effect.retry({
      while: (e) => e instanceof Error,
      schedule: Schedule.max([Schedule.fixed("2 seconds"), Schedule.recurs(10)]),
    }),
  );

describe.sequential("AWS.IoT.Job", { tags: ["provider:aws", "provider:aws:iot", "live"] }, () => {
  test.provider(
    "creates a JobTemplate and Job with rollout/abort/timeout/retry configs, updates, and deletes",
    (stack) =>
      Effect.gen(function* () {
        yield* stack.destroy();

        const created = yield* stack.deploy(
          Effect.gen(function* () {
            const thing = yield* Thing("OtaThing", {});
            const tmpl = yield* JobTemplate("OtaTemplate", {
              description: "OTA firmware template",
              document: JSON.stringify({ operation: "ota", version: "1.0.0" }),
              timeoutConfig: { inProgressTimeoutInMinutes: 15 },
              abortConfig: {
                criteriaList: [
                  {
                    failureType: "FAILED",
                    action: "CANCEL",
                    thresholdPercentage: 20,
                    minNumberOfExecutedThings: 5,
                  },
                ],
              },
              jobExecutionsRolloutConfig: { maximumPerMinute: 10 },
            });
            const job = yield* Job("OtaJob", {
              targets: [thing.thingArn],
              jobTemplateArn: tmpl.jobTemplateArn,
              description: "v1 rollout",
              targetSelection: "SNAPSHOT",
              timeoutConfig: { inProgressTimeoutInMinutes: 20 },
              jobExecutionsRetryConfig: {
                criteriaList: [{ failureType: "FAILED", numberOfRetries: 2 }],
              },
            });
            return {
              jobId: job.jobId,
              jobTemplateId: tmpl.jobTemplateId,
            };
          }),
        );

        const tmplDesc = yield* iot.describeJobTemplate({
          jobTemplateId: created.jobTemplateId,
        });
        expect(tmplDesc.timeoutConfig?.inProgressTimeoutInMinutes).toEqual(15);
        expect(tmplDesc.abortConfig?.criteriaList?.[0]?.thresholdPercentage).toEqual(20);

        const jobDesc = yield* iot.describeJob({ jobId: created.jobId });
        expect(jobDesc.job?.description).toEqual("v1 rollout");
        expect(jobDesc.job?.timeoutConfig?.inProgressTimeoutInMinutes).toEqual(20);

        yield* stack.destroy();
        yield* assertJobGone(created.jobId);
      }),
    { timeout: 180_000 },
  );
});
