import type * as iot from "@distilled.cloud/aws/iot";
import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { Thing } from "./Thing.ts";

export interface DescribeJobExecutionRequest extends iot.DescribeJobExecutionRequest {}

/**
 * Runtime binding for the AWS IoT `DescribeJobExecution` operation (IAM action `iot:DescribeJobExecution`).
 *
 * Provide the {@link DescribeJobExecutionHttp} layer on the host Function.
 *
 * @binding
 */
export interface DescribeJobExecution extends Binding.Service<
  DescribeJobExecution,
  "AWS.IoT.DescribeJobExecution",
  (
    thingOrFilter?: Thing | string,
  ) => Effect.Effect<
    (
      request: DescribeJobExecutionRequest,
    ) => Effect.Effect<iot.DescribeJobExecutionResponse, iot.DescribeJobExecutionError>
  >
> {}

export const DescribeJobExecution = Binding.Service<DescribeJobExecution>(
  "AWS.IoT.DescribeJobExecution",
);
