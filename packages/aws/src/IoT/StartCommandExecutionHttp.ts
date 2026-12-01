import * as iotjobs from "@distilled.cloud/aws/iot-jobs-data-plane";
import * as Layer from "effect/Layer";
import { makeIotThingFilterHttpBinding } from "./BindingHttp.ts";
import { StartCommandExecution } from "./StartCommandExecution.ts";

/**
 * HTTP implementation of the {@link StartCommandExecution} capability.
 */
export const StartCommandExecutionHttp = Layer.effect(
  StartCommandExecution,
  makeIotThingFilterHttpBinding({
    tag: "AWS.IoT.StartCommandExecution",
    operation: iotjobs.startCommandExecution,
    actions: ["iot:StartCommandExecution"],
    extraResources: (partition, region, accountId) => [
      `arn:${partition}:iot:${region}:${accountId}:command/*`,
    ],
  }),
);
