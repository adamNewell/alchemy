import type * as iot from "@distilled.cloud/aws/iot";
import * as Binding from "alchemy/Binding";
import type * as Effect from "effect/Effect";
import type { Thing } from "./Thing.ts";

export interface ListJobExecutionsForThingRequest extends iot.ListJobExecutionsForThingRequest {}

/**
 * Runtime binding for the AWS IoT `ListJobExecutionsForThing` operation (IAM action `iot:ListJobExecutionsForThing`).
 *
 * Provide the {@link ListJobExecutionsForThingHttp} layer on the host Function.
 *
 * @binding
 */
export interface ListJobExecutionsForThing extends Binding.Service<
  ListJobExecutionsForThing,
  "AWS.IoT.ListJobExecutionsForThing",
  (
    thingOrFilter?: Thing | string,
  ) => Effect.Effect<
    (
      request: ListJobExecutionsForThingRequest,
    ) => Effect.Effect<iot.ListJobExecutionsForThingResponse, iot.ListJobExecutionsForThingError>
  >
> {}

export const ListJobExecutionsForThing = Binding.Service<ListJobExecutionsForThing>(
  "AWS.IoT.ListJobExecutionsForThing",
);
