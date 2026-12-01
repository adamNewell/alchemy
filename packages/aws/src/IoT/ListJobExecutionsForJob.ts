import type * as iot from "@distilled.cloud/aws/iot";
import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { Job } from "./Job.ts";

export interface ListJobExecutionsForJobRequest extends iot.ListJobExecutionsForJobRequest {}

/**
 * Runtime binding for the AWS IoT `ListJobExecutionsForJob` operation (IAM action `iot:ListJobExecutionsForJob`).
 *
 * Provide the {@link ListJobExecutionsForJobHttp} layer on the host Function.
 *
 * @binding
 */
export interface ListJobExecutionsForJob extends Binding.Service<
  ListJobExecutionsForJob,
  "AWS.IoT.ListJobExecutionsForJob",
  (
    jobOrFilter?: Job | string,
  ) => Effect.Effect<
    (
      request: ListJobExecutionsForJobRequest,
    ) => Effect.Effect<iot.ListJobExecutionsForJobResponse, iot.ListJobExecutionsForJobError>
  >
> {}

export const ListJobExecutionsForJob = Binding.Service<ListJobExecutionsForJob>(
  "AWS.IoT.ListJobExecutionsForJob",
);
