import type * as iot from "@distilled.cloud/aws/iot";
import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { Job } from "./Job.ts";

export interface DescribeJobRequest extends iot.DescribeJobRequest {}

/**
 * Runtime binding for the AWS IoT `DescribeJob` operation (IAM action `iot:DescribeJob`).
 *
 * Provide the {@link DescribeJobHttp} layer on the host Function.
 *
 * @binding
 */
export interface DescribeJob extends Binding.Service<
  DescribeJob,
  "AWS.IoT.DescribeJob",
  (
    jobOrFilter?: Job | string,
  ) => Effect.Effect<
    (request: DescribeJobRequest) => Effect.Effect<iot.DescribeJobResponse, iot.DescribeJobError>
  >
> {}

export const DescribeJob = Binding.Service<DescribeJob>("AWS.IoT.DescribeJob");
