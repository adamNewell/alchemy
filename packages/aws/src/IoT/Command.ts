import * as iot from "@distilled.cloud/aws/iot";
import { Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import { createPhysicalName } from "alchemy/PhysicalName";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { hasAlchemyTags } from "alchemy/Tags";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import type { Providers } from "../Providers.ts";
import { readIotTags, syncIotTags } from "./internal.ts";

export interface CommandProps {
  /** Identifier of the command. Changing it replaces the command. */
  commandId?: string;
  /** Display name for the command. */
  displayName?: string;
  /** Description of the command. */
  description?: string;
  /** Namespace of the command. Changing it replaces the command. */
  namespace?: "AWS-IoT" | "AWS-IoT-FleetWise";
  /** Static payload for the command. */
  payload?: { content?: Uint8Array; contentType?: string };
  /** Payload template for the command. */
  payloadTemplate?: string;
  /** User tags to attach to the command. */
  tags?: Record<string, string>;
}

export interface CommandLookup {
  commandId: string;
}

export interface Command extends Resource<
  "AWS.IoT.Command",
  CommandProps,
  { commandId: string; commandArn: string },
  never,
  Providers,
  CommandLookup
> {}

/** An AWS IoT Device Management Command. @resource */
export const Command = Resource<Command>("AWS.IoT.Command");

export const CommandProvider = () =>
  Provider.effect(
    Command,
    Effect.gen(function* () {
      const createId = Effect.fn(function* (id: string, props: CommandProps) {
        return props.commandId ?? (yield* createPhysicalName({ id }));
      });

      return Command.Provider.of({
        stables: ["commandId", "commandArn"],
        lookup: Effect.fn(function* ({ commandId }) {
          const found = yield* iot
            .getCommand({ commandId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.commandArn) return undefined;
          return { commandId: found.commandId ?? commandId, commandArn: found.commandArn };
        }),
        list: () =>
          iot.listCommands.pages({}).pipe(
            Stream.runCollect,
            Effect.map((chunk) =>
              Array.from(chunk).flatMap((page) =>
                (page.commands ?? [])
                  .filter((c) => c.commandId != null && c.commandArn != null)
                  .map((c) => ({
                    commandId: c.commandId!,
                    commandArn: c.commandArn!,
                  })),
              ),
            ),
          ),
        read: Effect.fn(function* ({ id, olds, output }) {
          const commandId =
            output?.commandId ??
            (olds ? yield* createId(id, olds) : yield* createPhysicalName({ id }));
          const found = yield* iot
            .getCommand({ commandId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.commandArn) return undefined;
          const attrs = { commandId: found.commandId ?? commandId, commandArn: found.commandArn };
          const tags = yield* readIotTags(attrs.commandArn);
          return (yield* hasAlchemyTags(id, tags)) ? attrs : Unowned(attrs);
        }),
        diff: Effect.fn(function* ({ id, news, olds }) {
          if (!isResolved(news)) return undefined;
          const oldId = olds ? yield* createId(id, olds) : undefined;
          const newId = yield* createId(id, news);
          if (oldId !== newId || news.namespace !== olds?.namespace) {
            return { action: "replace" as const };
          }
          return undefined;
        }),
        reconcile: Effect.fn(function* ({ id, news, output, session }) {
          const commandId = output?.commandId ?? (yield* createId(id, news));

          let live = yield* iot
            .getCommand({ commandId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));

          let commandArn = live?.commandArn;
          if (commandArn === undefined) {
            const res = yield* iot
              .createCommand({
                commandId,
                displayName: news.displayName,
                description: news.description,
                namespace: news.namespace,
                payload: news.payload,
                payloadTemplate: news.payloadTemplate,
              })
              .pipe(Effect.catchTag("ConflictException", () => Effect.undefined));
            if (res?.commandArn) {
              commandArn = res.commandArn;
            } else {
              live = yield* iot.getCommand({ commandId });
              commandArn = live.commandArn!;
            }
          } else {
            yield* iot.updateCommand({
              commandId,
              displayName: news.displayName,
              description: news.description,
            });
          }

          yield* syncIotTags(commandArn, id, news.tags);

          yield* session.note(commandId);
          return { commandId, commandArn };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* iot.deleteCommand({ commandId: output.commandId }).pipe(
            Effect.catchIf(
              (e) => (e as { _tag?: string })._tag === "ResourceNotFoundException",
              () => Effect.void,
            ),
          );
        }),
      });
    }),
  );
