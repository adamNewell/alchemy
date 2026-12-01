import * as iotjobs from "@distilled.cloud/aws/iot-jobs-data-plane";
import * as Layer from "effect/Layer";
import { makeIotThingFilterHttpBinding } from "./BindingHttp.ts";
import { UpdateJobExecution } from "./UpdateJobExecution.ts";

/**
 * HTTP implementation of the {@link UpdateJobExecution} capability.
 */
export const UpdateJobExecutionHttp = Layer.effect(
  UpdateJobExecution,
  makeIotThingFilterHttpBinding({
    tag: "AWS.IoT.UpdateJobExecution",
    operation: iotjobs.updateJobExecution,
    actions: ["iot:UpdateJobExecution"],
    extraResources: (partition, region, accountId) => [
      `arn:${partition}:iot:${region}:${accountId}:job/*`,
    ],
  }),
);
