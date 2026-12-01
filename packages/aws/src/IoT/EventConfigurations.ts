import * as iot from "@distilled.cloud/aws/iot";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Effect from "effect/Effect";
import type { Providers } from "../Providers.ts";

export interface EventConfigurationsProps {
  eventConfigurations: Record<string, { Enabled?: boolean }>;
}

export interface EventConfigurations extends Resource<
  "AWS.IoT.EventConfigurations",
  EventConfigurationsProps,
  { eventConfigurations: Record<string, { Enabled?: boolean }> },
  never,
  Providers
> {}

/** Account-level AWS IoT Event Configurations (presence & lifecycle event opt-in). @resource */
export const EventConfigurations = Resource<EventConfigurations>("AWS.IoT.EventConfigurations");

export const EventConfigurationsProvider = () =>
  Provider.effect(
    EventConfigurations,
    Effect.gen(function* () {
      const readCurrent = Effect.fn(function* () {
        const res = yield* iot.describeEventConfigurations({});
        return {
          eventConfigurations: (res.eventConfigurations ?? {}) as Record<
            string,
            { Enabled?: boolean }
          >,
        };
      });

      return EventConfigurations.Provider.of({
        // Account singleton; AWS IoT has no list API.
        list: () => readCurrent().pipe(Effect.map((current) => [current])),
        read: Effect.fn(function* () {
          return yield* readCurrent();
        }),
        reconcile: Effect.fn(function* ({ news, session }) {
          yield* iot.updateEventConfigurations({ eventConfigurations: news.eventConfigurations });
          yield* session.note("event-configurations");
          return { eventConfigurations: news.eventConfigurations };
        }),
        delete: Effect.fn(function* () {
          // Account singleton; reset to empty config on delete.
          yield* iot.updateEventConfigurations({ eventConfigurations: {} });
        }),
      });
    }),
  );
