import type * as iot from "@distilled.cloud/aws/iot";
import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { Job } from "./Job.ts";

export interface CancelJobRequest extends iot.CancelJobRequest {}

/**
 * Runtime binding for the AWS IoT `CancelJob` operation (IAM action `iot:CancelJob`).
 *
 * Provide the {@link CancelJobHttp} layer on the host Function.
 *
 * @binding
 */
export interface CancelJob extends Binding.Service<
  CancelJob,
  "AWS.IoT.CancelJob",
  (
    jobOrFilter?: Job | string,
  ) => Effect.Effect<
    (request: CancelJobRequest) => Effect.Effect<iot.CancelJobResponse, iot.CancelJobError>
  >
> {}

export const CancelJob = Binding.Service<CancelJob>("AWS.IoT.CancelJob");
