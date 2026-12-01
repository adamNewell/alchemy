import type * as iotjobs from "@distilled.cloud/aws/iot-jobs-data-plane";
import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { Thing } from "./Thing.ts";

export interface StartCommandExecutionRequest extends iotjobs.StartCommandExecutionRequest {}

/**
 * Runtime binding for the IoT Jobs Data-Plane `StartCommandExecution` operation
 * (IAM action `iot:StartCommandExecution` on thing & command resources).
 *
 * Provide the {@link StartCommandExecutionHttp} layer on the host Function.
 *
 * @binding
 */
export interface StartCommandExecution extends Binding.Service<
  StartCommandExecution,
  "AWS.IoT.StartCommandExecution",
  (
    thingOrFilter?: Thing | string,
  ) => Effect.Effect<
    (
      request: StartCommandExecutionRequest,
    ) => Effect.Effect<iotjobs.StartCommandExecutionResponse, iotjobs.StartCommandExecutionError>
  >
> {}

export const StartCommandExecution = Binding.Service<StartCommandExecution>(
  "AWS.IoT.StartCommandExecution",
);
