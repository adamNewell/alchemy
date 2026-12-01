import * as iotjobs from "@distilled.cloud/aws/iot-jobs-data-plane";
import * as Layer from "effect/Layer";
import { makeIotThingFilterHttpBinding } from "./BindingHttp.ts";
import { GetPendingJobExecutions } from "./GetPendingJobExecutions.ts";

/**
 * HTTP implementation of the {@link GetPendingJobExecutions} capability.
 */
export const GetPendingJobExecutionsHttp = Layer.effect(
  GetPendingJobExecutions,
  makeIotThingFilterHttpBinding({
    tag: "AWS.IoT.GetPendingJobExecutions",
    operation: iotjobs.getPendingJobExecutions,
    actions: ["iot:GetPendingJobExecutions"],
  }),
);
