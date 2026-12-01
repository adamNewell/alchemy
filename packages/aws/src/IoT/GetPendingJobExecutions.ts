import type * as iotjobs from "@distilled.cloud/aws/iot-jobs-data-plane";
import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { Thing } from "./Thing.ts";

export interface GetPendingJobExecutionsRequest extends iotjobs.GetPendingJobExecutionsRequest {}

/**
 * Runtime binding for the IoT Jobs Data-Plane `GetPendingJobExecutions` operation
 * (IAM action `iot:GetPendingJobExecutions`).
 *
 * Provide the {@link GetPendingJobExecutionsHttp} layer on the host Function.
 *
 * @binding
 */
export interface GetPendingJobExecutions extends Binding.Service<
  GetPendingJobExecutions,
  "AWS.IoT.GetPendingJobExecutions",
  (
    thingOrFilter?: Thing | string,
  ) => Effect.Effect<
    (
      request: GetPendingJobExecutionsRequest,
    ) => Effect.Effect<
      iotjobs.GetPendingJobExecutionsResponse,
      iotjobs.GetPendingJobExecutionsError
    >
  >
> {}

export const GetPendingJobExecutions = Binding.Service<GetPendingJobExecutions>(
  "AWS.IoT.GetPendingJobExecutions",
);
