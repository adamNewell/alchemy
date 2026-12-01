import * as iot from "@distilled.cloud/aws/iot";
import * as Layer from "effect/Layer";
import { makeIotThingFilterHttpBinding } from "./BindingHttp.ts";
import { DescribeJobExecution } from "./DescribeJobExecution.ts";

/**
 * HTTP implementation of the {@link DescribeJobExecution} capability.
 */
export const DescribeJobExecutionHttp = Layer.effect(
  DescribeJobExecution,
  makeIotThingFilterHttpBinding({
    tag: "AWS.IoT.DescribeJobExecution",
    operation: iot.describeJobExecution,
    actions: ["iot:DescribeJobExecution"],
    extraResources: (partition, region, accountId) => [
      `arn:${partition}:iot:${region}:${accountId}:job/*`,
    ],
  }),
);
