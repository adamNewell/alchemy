import type * as iot from "@distilled.cloud/aws/iot";
import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { Job } from "./Job.ts";

export interface CreateJobRequest extends iot.CreateJobRequest {}

/**
 * Runtime binding for the AWS IoT `CreateJob` operation (IAM actions
 * `iot:CreateJob` on job/thing/thinggroup/jobtemplate resources).
 *
 * Provide the {@link CreateJobHttp} layer on the host Function.
 *
 * @binding
 */
export interface CreateJob extends Binding.Service<
  CreateJob,
  "AWS.IoT.CreateJob",
  (
    jobOrFilter?: Job | string,
  ) => Effect.Effect<
    (request: CreateJobRequest) => Effect.Effect<iot.CreateJobResponse, iot.CreateJobError>
  >
> {}

export const CreateJob = Binding.Service<CreateJob>("AWS.IoT.CreateJob");
