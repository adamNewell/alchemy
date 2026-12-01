import * as iot from "@distilled.cloud/aws/iot";
import * as Layer from "effect/Layer";
import { makeIotJobHttpBinding } from "./BindingHttp.ts";
import { DescribeJob } from "./DescribeJob.ts";

/**
 * HTTP implementation of the {@link DescribeJob} capability.
 */
export const DescribeJobHttp = Layer.effect(
  DescribeJob,
  makeIotJobHttpBinding({
    tag: "AWS.IoT.DescribeJob",
    operation: iot.describeJob,
    actions: ["iot:DescribeJob"],
  }),
);
