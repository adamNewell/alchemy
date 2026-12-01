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

export interface ProvisioningTemplateProps {
  /** Name of the provisioning template. Changing it replaces the template. */
  templateName?: string;
  /** JSON-formatted provisioning template body. */
  templateBody: string;
  /** ARN of the IAM role used to provision resources. */
  provisioningRoleArn: string;
  /** Whether the template is enabled. @default true */
  enabled?: boolean;
  /** Optional Lambda pre-provisioning hook. */
  preProvisioningHook?: { targetArn: string; payloadVersion?: string };
  /** Type of provisioning template (`FLEET_PROVISIONING` or `JITP`). Changing it replaces the template. */
  type?: "FLEET_PROVISIONING" | "JITP";
  /** User tags to attach to the provisioning template. */
  tags?: Record<string, string>;
}

export interface ProvisioningTemplateLookup {
  templateName: string;
}

export interface ProvisioningTemplate extends Resource<
  "AWS.IoT.ProvisioningTemplate",
  ProvisioningTemplateProps,
  { templateName: string; templateArn: string },
  never,
  Providers,
  ProvisioningTemplateLookup
> {}

/** An AWS IoT Fleet Provisioning Template. @resource */
export const ProvisioningTemplate = Resource<ProvisioningTemplate>("AWS.IoT.ProvisioningTemplate");

export const ProvisioningTemplateProvider = () =>
  Provider.effect(
    ProvisioningTemplate,
    Effect.gen(function* () {
      const createName = Effect.fn(function* (id: string, props: ProvisioningTemplateProps) {
        return props.templateName ?? (yield* createPhysicalName({ id }));
      });

      return ProvisioningTemplate.Provider.of({
        stables: ["templateName", "templateArn"],
        lookup: Effect.fn(function* ({ templateName }) {
          const found = yield* iot
            .describeProvisioningTemplate({ templateName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.templateArn) return undefined;
          return {
            templateName: found.templateName ?? templateName,
            templateArn: found.templateArn,
          };
        }),
        list: () =>
          iot.listProvisioningTemplates.pages({}).pipe(
            Stream.runCollect,
            Effect.map((chunk) =>
              Array.from(chunk).flatMap((page) =>
                (page.templates ?? [])
                  .filter((t) => t.templateName != null && t.templateArn != null)
                  .map((t) => ({
                    templateName: t.templateName!,
                    templateArn: t.templateArn!,
                  })),
              ),
            ),
          ),
        read: Effect.fn(function* ({ id, olds, output }) {
          const templateName =
            output?.templateName ??
            (olds ? yield* createName(id, olds) : yield* createPhysicalName({ id }));
          const found = yield* iot
            .describeProvisioningTemplate({ templateName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.templateArn) return undefined;
          const attrs = {
            templateName: found.templateName ?? templateName,
            templateArn: found.templateArn,
          };
          const tags = yield* readIotTags(attrs.templateArn);
          return (yield* hasAlchemyTags(id, tags)) ? attrs : Unowned(attrs);
        }),
        diff: Effect.fn(function* ({ id, news, olds }) {
          if (!isResolved(news)) return undefined;
          const oldName = olds ? yield* createName(id, olds) : undefined;
          const newName = yield* createName(id, news);
          if (oldName !== newName || news.type !== olds?.type) {
            return { action: "replace" as const };
          }
          return undefined;
        }),
        reconcile: Effect.fn(function* ({ id, news, output, session }) {
          const templateName = output?.templateName ?? (yield* createName(id, news));

          let live = yield* iot
            .describeProvisioningTemplate({ templateName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));

          let templateArn = live?.templateArn;
          if (templateArn === undefined) {
            const res = yield* iot
              .createProvisioningTemplate({
                templateName,
                templateBody: news.templateBody,
                provisioningRoleArn: news.provisioningRoleArn,
                enabled: news.enabled ?? true,
                preProvisioningHook: news.preProvisioningHook,
                type: news.type,
              })
              .pipe(Effect.catchTag("ResourceAlreadyExistsException", () => Effect.undefined));
            if (res?.templateArn) {
              templateArn = res.templateArn;
            } else {
              live = yield* iot.describeProvisioningTemplate({ templateName });
              templateArn = live.templateArn!;
            }
          } else {
            if (live?.templateBody !== news.templateBody) {
              // AWS allows at most 5 versions per provisioning template; prune oldest non-default if full.
              const versions = yield* iot.listProvisioningTemplateVersions
                .pages({ templateName })
                .pipe(
                  Stream.runCollect,
                  Effect.map((chunk) => Array.from(chunk).flatMap((page) => page.versions ?? [])),
                );
              if (versions.length >= 5) {
                const nonDefault = versions
                  .filter((v) => !v.isDefaultVersion && v.versionId !== undefined)
                  .sort((a, b) => (a.versionId ?? 0) - (b.versionId ?? 0));
                for (let i = 0; i <= versions.length - 5 && i < nonDefault.length; i++) {
                  yield* iot
                    .deleteProvisioningTemplateVersion({
                      templateName,
                      versionId: nonDefault[i]!.versionId!,
                    })
                    .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
                }
              }
              yield* iot.createProvisioningTemplateVersion({
                templateName,
                templateBody: news.templateBody,
                setAsDefault: true,
              });
            }
            yield* iot.updateProvisioningTemplate({
              templateName,
              enabled: news.enabled ?? true,
              provisioningRoleArn: news.provisioningRoleArn,
              preProvisioningHook: news.preProvisioningHook,
            });
          }

          yield* syncIotTags(templateArn, id, news.tags);

          yield* session.note(templateName);
          return { templateName, templateArn };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* iot
            .deleteProvisioningTemplate({ templateName: output.templateName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
        }),
      });
    }),
  );
