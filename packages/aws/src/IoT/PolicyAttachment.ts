import * as iot from "@distilled.cloud/aws/iot";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import type { Providers } from "../Providers.ts";

export interface PolicyAttachmentProps {
  policyName: string;
  target: string;
}

export interface PolicyAttachment extends Resource<
  "AWS.IoT.PolicyAttachment",
  PolicyAttachmentProps,
  { policyName: string; target: string },
  never,
  Providers
> {}

/** Attaches an AWS IoT Policy to a certificate or Cognito identity target. @resource */
export const PolicyAttachment = Resource<PolicyAttachment>("AWS.IoT.PolicyAttachment");

export const PolicyAttachmentProvider = () =>
  Provider.effect(
    PolicyAttachment,
    Effect.gen(function* () {
      return PolicyAttachment.Provider.of({
        stables: ["policyName", "target"],
        // AWS IoT has no global list API for policy attachments across all policies/targets.
        list: () => Effect.succeed([]),
        read: Effect.fn(function* ({ olds, output }) {
          const policyName = output?.policyName ?? olds?.policyName;
          const target = output?.target ?? olds?.target;
          if (!policyName || !target) return undefined;
          const found = yield* iot.listTargetsForPolicy.pages({ policyName }).pipe(
            Stream.runCollect,
            Effect.map((chunk) =>
              Array.from(chunk).some((page) => (page.targets ?? []).includes(target)),
            ),
            Effect.catchTag("ResourceNotFoundException", () => Effect.succeed(false)),
          );
          return found ? { policyName, target } : undefined;
        }),
        diff: Effect.fn(function* ({ news, olds }) {
          if (!isResolved(news)) return undefined;
          if (news.policyName !== olds?.policyName || news.target !== olds?.target) {
            return { action: "replace" as const };
          }
          return undefined;
        }),
        reconcile: Effect.fn(function* ({ news, session }) {
          yield* iot.attachPolicy({ policyName: news.policyName, target: news.target });
          yield* session.note(`${news.policyName}:${news.target}`);
          return { policyName: news.policyName, target: news.target };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* iot.detachPolicy({ policyName: output.policyName, target: output.target }).pipe(
            Effect.catchIf(
              (e) => (e as { _tag?: string })._tag === "ResourceNotFoundException",
              () => Effect.void,
            ),
          );
        }),
      });
    }),
  );
