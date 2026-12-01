import * as iot from "@distilled.cloud/aws/iot";
import * as Layer from "effect/Layer";
import { makeIotJobHttpBinding } from "./BindingHttp.ts";
import { CreateJob } from "./CreateJob.ts";

/**
 * HTTP implementation of the {@link CreateJob} capability.
 */
export const CreateJobHttp = Layer.effect(
  CreateJob,
  makeIotJobHttpBinding({
    tag: "AWS.IoT.CreateJob",
    operation: iot.createJob,
    actions: ["iot:CreateJob"],
    extraResources: (partition, region, accountId) => [
      `arn:${partition}:iot:${region}:${accountId}:thing/*`,
      `arn:${partition}:iot:${region}:${accountId}:thinggroup/*`,
      `arn:${partition}:iot:${region}:${accountId}:jobtemplate/*`,
    ],
  }),
);
