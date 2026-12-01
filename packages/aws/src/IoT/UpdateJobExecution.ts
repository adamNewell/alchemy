import type * as iotjobs from "@distilled.cloud/aws/iot-jobs-data-plane";
import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { Thing } from "./Thing.ts";

export interface UpdateJobExecutionRequest extends iotjobs.UpdateJobExecutionRequest {}

/**
 * Runtime binding for the IoT Jobs Data-Plane `UpdateJobExecution` operation
 * (IAM action `iot:UpdateJobExecution`).
 *
 * Provide the {@link UpdateJobExecutionHttp} layer on the host Function.
 *
 * @binding
 */
export interface UpdateJobExecution extends Binding.Service<
  UpdateJobExecution,
  "AWS.IoT.UpdateJobExecution",
  (
    thingOrFilter?: Thing | string,
  ) => Effect.Effect<
    (
      request: UpdateJobExecutionRequest,
    ) => Effect.Effect<iotjobs.UpdateJobExecutionResponse, iotjobs.UpdateJobExecutionError>
  >
> {}

export const UpdateJobExecution = Binding.Service<UpdateJobExecution>("AWS.IoT.UpdateJobExecution");
