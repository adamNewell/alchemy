import type * as iotjobs from "@distilled.cloud/aws/iot-jobs-data-plane";
import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { Thing } from "./Thing.ts";

export interface StartNextPendingJobExecutionRequest
  extends iotjobs.StartNextPendingJobExecutionRequest {}

/**
 * Runtime binding for the IoT Jobs Data-Plane `StartNextPendingJobExecution` operation
 * (IAM action `iot:StartNextPendingJobExecution`).
 *
 * Provide the {@link StartNextPendingJobExecutionHttp} layer on the host Function.
 *
 * @binding
 */
export interface StartNextPendingJobExecution extends Binding.Service<
  StartNextPendingJobExecution,
  "AWS.IoT.StartNextPendingJobExecution",
  (
    thingOrFilter?: Thing | string,
  ) => Effect.Effect<
    (
      request: StartNextPendingJobExecutionRequest,
    ) => Effect.Effect<
      iotjobs.StartNextPendingJobExecutionResponse,
      iotjobs.StartNextPendingJobExecutionError
    >
  >
> {}

export const StartNextPendingJobExecution = Binding.Service<StartNextPendingJobExecution>(
  "AWS.IoT.StartNextPendingJobExecution",
);
