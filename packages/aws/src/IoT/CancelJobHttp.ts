import * as iot from "@distilled.cloud/aws/iot";
import * as Layer from "effect/Layer";
import { makeIotJobHttpBinding } from "./BindingHttp.ts";
import { CancelJob } from "./CancelJob.ts";

/**
 * HTTP implementation of the {@link CancelJob} capability.
 */
export const CancelJobHttp = Layer.effect(
  CancelJob,
  makeIotJobHttpBinding({
    tag: "AWS.IoT.CancelJob",
    operation: iot.cancelJob,
    actions: ["iot:CancelJob"],
  }),
);
