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

export interface JobProps {
  /** Unique identifier for the job. Changing it replaces the job. */
  jobId?: string;
  /** Target things or thing groups (ARNs) for the job. Changing targets replaces the job. */
  targets: string[];
  /** Inline JSON job document. Changing it replaces the job. */
  document?: string;
  /** S3 URL of the job document. Changing it replaces the job. */
  documentSource?: string;
  /** ARN of a JobTemplate to inherit document/configs from. Changing it replaces the job. */
  jobTemplateArn?: string;
  /** Parameter substitutions for a job template document. Changing it replaces the job. */
  documentParameters?: Record<string, string>;
  /** Whether the job targets a snapshot or continuous fleet. Changing it replaces the job. */
  targetSelection?: "CONTINUOUS" | "SNAPSHOT";
  /** Description of the job. */
  description?: string;
  /** Staged rollout configuration. */
  jobExecutionsRolloutConfig?: iot.JobExecutionsRolloutConfig;
  /** Criteria to abort the job. */
  abortConfig?: iot.AbortConfig;
  /** Time limit for each device to finish the job. */
  timeoutConfig?: iot.TimeoutConfig;
  /** Pre-signed S3 URL configuration. */
  presignedUrlConfig?: iot.PresignedUrlConfig;
  /** Retry configuration for failed job executions. */
  jobExecutionsRetryConfig?: iot.JobExecutionsRetryConfig;
  /** Job scheduling configuration. Changing it replaces the job. */
  schedulingConfig?: iot.SchedulingConfig;
  /** Package version ARNs for the job destination. Changing it replaces the job. */
  destinationPackageVersions?: string[];
  /** Namespace for customer-managed jobs. */
  namespaceId?: string;
  /** User tags to attach to the job. */
  tags?: Record<string, string>;
}

export interface JobLookup {
  jobId: string;
}

export interface Job extends Resource<
  "AWS.IoT.Job",
  JobProps,
  { jobId: string; jobArn: string },
  never,
  Providers,
  JobLookup
> {}

/** An AWS IoT Job for remote fleet operations. @resource */
export const Job = Resource<Job>("AWS.IoT.Job");

export const JobProvider = () =>
  Provider.effect(
    Job,
    Effect.gen(function* () {
      const createId = Effect.fn(function* (id: string, props: JobProps) {
        return props.jobId ?? (yield* createPhysicalName({ id }));
      });

      return Job.Provider.of({
        stables: ["jobId", "jobArn"],
        lookup: Effect.fn(function* ({ jobId }) {
          const found = yield* iot
            .describeJob({ jobId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.job?.jobArn) return undefined;
          return { jobId: found.job.jobId ?? jobId, jobArn: found.job.jobArn };
        }),
        list: () =>
          iot.listJobs.pages({}).pipe(
            Stream.runCollect,
            Effect.map((chunk) =>
              Array.from(chunk).flatMap((page) =>
                (page.jobs ?? [])
                  .filter((j) => j.jobId != null && j.jobArn != null)
                  .map((j) => ({
                    jobId: j.jobId!,
                    jobArn: j.jobArn!,
                  })),
              ),
            ),
          ),
        read: Effect.fn(function* ({ id, olds, output }) {
          const jobId =
            output?.jobId ?? (olds ? yield* createId(id, olds) : yield* createPhysicalName({ id }));
          const found = yield* iot
            .describeJob({ jobId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.job?.jobArn) return undefined;
          const attrs = { jobId: found.job.jobId ?? jobId, jobArn: found.job.jobArn };
          const tags = yield* readIotTags(attrs.jobArn);
          return (yield* hasAlchemyTags(id, tags)) ? attrs : Unowned(attrs);
        }),
        diff: Effect.fn(function* ({ id, news, olds }) {
          if (!isResolved(news)) return undefined;
          const oldId = olds ? yield* createId(id, olds) : undefined;
          const newId = yield* createId(id, news);
          if (
            oldId !== newId ||
            news.document !== olds?.document ||
            news.documentSource !== olds?.documentSource ||
            news.jobTemplateArn !== olds?.jobTemplateArn ||
            news.targetSelection !== olds?.targetSelection ||
            JSON.stringify(news.targets) !== JSON.stringify(olds?.targets) ||
            JSON.stringify(news.documentParameters) !== JSON.stringify(olds?.documentParameters) ||
            JSON.stringify(news.schedulingConfig) !== JSON.stringify(olds?.schedulingConfig) ||
            JSON.stringify(news.destinationPackageVersions) !==
              JSON.stringify(olds?.destinationPackageVersions)
          ) {
            return { action: "replace" as const };
          }
          if (
            news.description !== olds?.description ||
            news.namespaceId !== olds?.namespaceId ||
            JSON.stringify(news.presignedUrlConfig) !== JSON.stringify(olds?.presignedUrlConfig) ||
            JSON.stringify(news.jobExecutionsRolloutConfig) !==
              JSON.stringify(olds?.jobExecutionsRolloutConfig) ||
            JSON.stringify(news.abortConfig) !== JSON.stringify(olds?.abortConfig) ||
            JSON.stringify(news.timeoutConfig) !== JSON.stringify(olds?.timeoutConfig) ||
            JSON.stringify(news.jobExecutionsRetryConfig) !==
              JSON.stringify(olds?.jobExecutionsRetryConfig) ||
            JSON.stringify(news.tags) !== JSON.stringify(olds?.tags)
          ) {
            return { action: "update" as const };
          }
          return undefined;
        }),
        reconcile: Effect.fn(function* ({ id, news, output, session }) {
          const jobId = output?.jobId ?? (yield* createId(id, news));

          const live = yield* iot
            .describeJob({ jobId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));

          let jobArn = live?.job?.jobArn;
          if (jobArn === undefined) {
            const res = yield* iot.createJob({
              jobId,
              targets: news.targets,
              document: news.document,
              documentSource: news.documentSource,
              jobTemplateArn: news.jobTemplateArn,
              documentParameters: news.documentParameters,
              targetSelection: news.targetSelection,
              description: news.description,
              presignedUrlConfig: news.presignedUrlConfig,
              jobExecutionsRolloutConfig: news.jobExecutionsRolloutConfig,
              abortConfig: news.abortConfig,
              timeoutConfig: news.timeoutConfig,
              jobExecutionsRetryConfig: news.jobExecutionsRetryConfig,
              schedulingConfig: news.schedulingConfig,
              destinationPackageVersions: news.destinationPackageVersions,
              namespaceId: news.namespaceId,
            });
            jobArn = res.jobArn!;
          } else {
            yield* iot.updateJob({
              jobId,
              description: news.description,
              presignedUrlConfig: news.presignedUrlConfig,
              jobExecutionsRolloutConfig: news.jobExecutionsRolloutConfig,
              abortConfig: news.abortConfig,
              timeoutConfig: news.timeoutConfig,
              jobExecutionsRetryConfig: news.jobExecutionsRetryConfig,
              namespaceId: news.namespaceId,
            });
          }

          yield* syncIotTags(jobArn, id, news.tags);

          yield* session.note(jobId);
          return { jobId, jobArn };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* iot
            .deleteJob({ jobId: output.jobId, force: true })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
        }),
      });
    }),
  );
