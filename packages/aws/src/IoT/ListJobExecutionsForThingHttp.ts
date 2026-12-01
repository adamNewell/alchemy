import * as iot from "@distilled.cloud/aws/iot";
import * as Layer from "effect/Layer";
import { makeIotThingFilterHttpBinding } from "./BindingHttp.ts";
import { ListJobExecutionsForThing } from "./ListJobExecutionsForThing.ts";

/**
 * HTTP implementation of the {@link ListJobExecutionsForThing} capability.
 */
export const ListJobExecutionsForThingHttp = Layer.effect(
  ListJobExecutionsForThing,
  makeIotThingFilterHttpBinding({
    tag: "AWS.IoT.ListJobExecutionsForThing",
    operation: iot.listJobExecutionsForThing,
    actions: ["iot:ListJobExecutionsForThing"],
  }),
);
