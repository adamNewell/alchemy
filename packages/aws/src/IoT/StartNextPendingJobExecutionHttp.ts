import * as iotjobs from "@distilled.cloud/aws/iot-jobs-data-plane";
import * as Layer from "effect/Layer";
import { makeIotThingFilterHttpBinding } from "./BindingHttp.ts";
import { StartNextPendingJobExecution } from "./StartNextPendingJobExecution.ts";

/**
 * HTTP implementation of the {@link StartNextPendingJobExecution} capability.
 */
export const StartNextPendingJobExecutionHttp = Layer.effect(
  StartNextPendingJobExecution,
  makeIotThingFilterHttpBinding({
    tag: "AWS.IoT.StartNextPendingJobExecution",
    operation: iotjobs.startNextPendingJobExecution,
    actions: ["iot:StartNextPendingJobExecution"],
  }),
);
