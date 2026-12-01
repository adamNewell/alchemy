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

export interface JobTemplateProps {
  /** Unique identifier for the job template. Changing it replaces the template. */
  jobTemplateId?: string;
  /** The ARN of the job to use as the basis for the job template. Changing it replaces the template. */
  jobArn?: string;
  /** Description of the job template. Changing it replaces the template. */
  description: string;
  /** Inline JSON job document. Changing it replaces the template. */
  document?: string;
  /** S3 URL of the job document. Changing it replaces the template. */
  documentSource?: string;
  /** Pre-signed S3 URL configuration. Changing it replaces the template. */
  presignedUrlConfig?: iot.PresignedUrlConfig;
  /** Staged rollout configuration. Changing it replaces the template. */
  jobExecutionsRolloutConfig?: iot.JobExecutionsRolloutConfig;
  /** Criteria to abort a job. Changing it replaces the template. */
  abortConfig?: iot.AbortConfig;
  /** Time limit for each device to finish a job. Changing it replaces the template. */
  timeoutConfig?: iot.TimeoutConfig;
  /** Retry configuration for failed job executions. Changing it replaces the template. */
  jobExecutionsRetryConfig?: iot.JobExecutionsRetryConfig;
  /** Maintenance windows for jobs created from this template. Changing it replaces the template. */
  maintenanceWindows?: iot.MaintenanceWindow[];
  /** Package version ARNs for the job template destination. Changing it replaces the template. */
  destinationPackageVersions?: string[];
  /** User tags to attach to the job template. */
  tags?: Record<string, string>;
}

export interface JobTemplateLookup {
  jobTemplateId: string;
}

export interface JobTemplate extends Resource<
  "AWS.IoT.JobTemplate",
  JobTemplateProps,
  { jobTemplateId: string; jobTemplateArn: string },
  never,
  Providers,
  JobTemplateLookup
> {}

/** An AWS IoT Job Template. @resource */
export const JobTemplate = Resource<JobTemplate>("AWS.IoT.JobTemplate");

export const JobTemplateProvider = () =>
  Provider.effect(
    JobTemplate,
    Effect.gen(function* () {
      const createId = Effect.fn(function* (id: string, props: JobTemplateProps) {
        return props.jobTemplateId ?? (yield* createPhysicalName({ id }));
      });

      return JobTemplate.Provider.of({
        stables: ["jobTemplateId", "jobTemplateArn"],
        lookup: Effect.fn(function* ({ jobTemplateId }) {
          const found = yield* iot
            .describeJobTemplate({ jobTemplateId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.jobTemplateArn) return undefined;
          return {
            jobTemplateId: found.jobTemplateId ?? jobTemplateId,
            jobTemplateArn: found.jobTemplateArn,
          };
        }),
        list: () =>
          iot.listJobTemplates.pages({}).pipe(
            Stream.runCollect,
            Effect.map((chunk) =>
              Array.from(chunk).flatMap((page) =>
                (page.jobTemplates ?? [])
                  .filter((jt) => jt.jobTemplateId != null && jt.jobTemplateArn != null)
                  .map((jt) => ({
                    jobTemplateId: jt.jobTemplateId!,
                    jobTemplateArn: jt.jobTemplateArn!,
                  })),
              ),
            ),
          ),
        read: Effect.fn(function* ({ id, olds, output }) {
          const jobTemplateId =
            output?.jobTemplateId ??
            (olds ? yield* createId(id, olds) : yield* createPhysicalName({ id }));
          const found = yield* iot
            .describeJobTemplate({ jobTemplateId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.jobTemplateArn) return undefined;
          const attrs = {
            jobTemplateId: found.jobTemplateId ?? jobTemplateId,
            jobTemplateArn: found.jobTemplateArn,
          };
          const tags = yield* readIotTags(attrs.jobTemplateArn);
          return (yield* hasAlchemyTags(id, tags)) ? attrs : Unowned(attrs);
        }),
        diff: Effect.fn(function* ({ id, news, olds }) {
          if (!isResolved(news)) return undefined;
          const oldId = olds ? yield* createId(id, olds) : undefined;
          const newId = yield* createId(id, news);
          if (
            oldId !== newId ||
            news.jobArn !== olds?.jobArn ||
            news.document !== olds?.document ||
            news.documentSource !== olds?.documentSource ||
            news.description !== olds?.description ||
            JSON.stringify(news.presignedUrlConfig) !== JSON.stringify(olds?.presignedUrlConfig) ||
            JSON.stringify(news.jobExecutionsRolloutConfig) !==
              JSON.stringify(olds?.jobExecutionsRolloutConfig) ||
            JSON.stringify(news.abortConfig) !== JSON.stringify(olds?.abortConfig) ||
            JSON.stringify(news.timeoutConfig) !== JSON.stringify(olds?.timeoutConfig) ||
            JSON.stringify(news.jobExecutionsRetryConfig) !==
              JSON.stringify(olds?.jobExecutionsRetryConfig) ||
            JSON.stringify(news.maintenanceWindows) !== JSON.stringify(olds?.maintenanceWindows) ||
            JSON.stringify(news.destinationPackageVersions) !==
              JSON.stringify(olds?.destinationPackageVersions)
          ) {
            return { action: "replace" as const };
          }
          if (JSON.stringify(news.tags) !== JSON.stringify(olds?.tags)) {
            return { action: "update" as const };
          }
          return undefined;
        }),
        reconcile: Effect.fn(function* ({ id, news, output, session }) {
          const jobTemplateId = output?.jobTemplateId ?? (yield* createId(id, news));

          let live = yield* iot
            .describeJobTemplate({ jobTemplateId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));

          // JobTemplates are immutable; tolerate ConflictException on create.
          let jobTemplateArn = live?.jobTemplateArn;
          if (jobTemplateArn === undefined) {
            const res = yield* iot
              .createJobTemplate({
                jobTemplateId,
                jobArn: news.jobArn,
                description: news.description,
                document: news.document,
                documentSource: news.documentSource,
                presignedUrlConfig: news.presignedUrlConfig,
                jobExecutionsRolloutConfig: news.jobExecutionsRolloutConfig,
                abortConfig: news.abortConfig,
                timeoutConfig: news.timeoutConfig,
                jobExecutionsRetryConfig: news.jobExecutionsRetryConfig,
                maintenanceWindows: news.maintenanceWindows,
                destinationPackageVersions: news.destinationPackageVersions,
              })
              .pipe(Effect.catchTag("ConflictException", () => Effect.undefined));
            if (res?.jobTemplateArn) {
              jobTemplateArn = res.jobTemplateArn;
            } else {
              live = yield* iot.describeJobTemplate({ jobTemplateId });
              jobTemplateArn = live.jobTemplateArn!;
            }
          }

          yield* syncIotTags(jobTemplateArn, id, news.tags);

          yield* session.note(jobTemplateId);
          return { jobTemplateId, jobTemplateArn };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* iot
            .deleteJobTemplate({ jobTemplateId: output.jobTemplateId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
        }),
      });
    }),
  );
