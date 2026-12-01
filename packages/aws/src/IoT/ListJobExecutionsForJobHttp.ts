import * as iot from "@distilled.cloud/aws/iot";
import * as Layer from "effect/Layer";
import { makeIotJobHttpBinding } from "./BindingHttp.ts";
import { ListJobExecutionsForJob } from "./ListJobExecutionsForJob.ts";

/**
 * HTTP implementation of the {@link ListJobExecutionsForJob} capability.
 */
export const ListJobExecutionsForJobHttp = Layer.effect(
  ListJobExecutionsForJob,
  makeIotJobHttpBinding({
    tag: "AWS.IoT.ListJobExecutionsForJob",
    operation: iot.listJobExecutionsForJob,
    actions: ["iot:ListJobExecutionsForJob"],
  }),
);
