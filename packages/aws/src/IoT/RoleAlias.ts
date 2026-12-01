import * as iot from "@distilled.cloud/aws/iot";
import { Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import { createPhysicalName } from "alchemy/PhysicalName";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { hasAlchemyTags } from "alchemy/Tags";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import { AWSEnvironment } from "../Environment.ts";
import { partitionOf } from "../Partition.ts";
import type { Providers } from "../Providers.ts";
import { readIotTags, syncIotTags } from "./internal.ts";

export const IOT_CREDENTIALS_SERVICE_PRINCIPAL = "credentials.iot.amazonaws.com" as const;

/**
 * Standard IAM trust policy document required on the target IAM Role passed to
 * {@link RoleAliasProps.roleArn} so AWS IoT Credentials Provider can call `sts:AssumeRole`.
 */
export const roleAliasAssumeRoleTrustPolicy = () => ({
  Version: "2012-10-17" as const,
  Statement: [
    {
      Effect: "Allow" as const,
      Principal: { Service: IOT_CREDENTIALS_SERVICE_PRINCIPAL },
      Action: ["sts:AssumeRole"],
    },
  ],
});

/**
 * IoT Policy statement required on a device certificate's {@link Policy} to
 * exchange that certificate for temporary STS credentials via this {@link RoleAlias}.
 */
export const roleAliasIotPolicyStatement = (roleAliasArn: string) => ({
  Effect: "Allow" as const,
  Action: "iot:AssumeRoleWithCertificate",
  Resource: roleAliasArn,
});

export interface RoleAliasProps {
  /** Name of the role alias. Changing it replaces the role alias. */
  roleAlias?: string;
  /**
   * ARN of the IAM role to assume.
   *
   * The role's trust policy must allow `sts:AssumeRole` for
   * `credentials.iot.amazonaws.com` (see {@link roleAliasAssumeRoleTrustPolicy}),
   * and the caller's IoT policy must grant `iot:AssumeRoleWithCertificate` on
   * the RoleAlias ARN (see {@link roleAliasIotPolicyStatement}).
   */
  roleArn: string;
  /** Duration in seconds for temporary credentials. */
  credentialDurationSeconds?: number;
  /** User tags to attach to the role alias. */
  tags?: Record<string, string>;
}

export interface RoleAliasLookup {
  roleAlias: string;
}

export interface RoleAlias extends Resource<
  "AWS.IoT.RoleAlias",
  RoleAliasProps,
  { roleAlias: string; roleAliasArn: string },
  never,
  Providers,
  RoleAliasLookup
> {}

/** An AWS IoT Role Alias for X.509 certificate-to-IAM credential exchange. @resource */
export const RoleAlias = Resource<RoleAlias>("AWS.IoT.RoleAlias");

export const RoleAliasProvider = () =>
  Provider.effect(
    RoleAlias,
    Effect.gen(function* () {
      const createName = Effect.fn(function* (id: string, props: RoleAliasProps) {
        return props.roleAlias ?? (yield* createPhysicalName({ id }));
      });

      const roleAliasArnOf = (accountId: string, region: string, roleAlias: string) =>
        `arn:${partitionOf(region)}:iot:${region}:${accountId}:rolealias/${roleAlias}`;

      return RoleAlias.Provider.of({
        stables: ["roleAlias", "roleAliasArn"],
        lookup: Effect.fn(function* ({ roleAlias }) {
          const found = yield* iot
            .describeRoleAlias({ roleAlias })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.roleAliasDescription?.roleAliasArn) return undefined;
          return {
            roleAlias: found.roleAliasDescription.roleAlias ?? roleAlias,
            roleAliasArn: found.roleAliasDescription.roleAliasArn,
          };
        }),
        list: () =>
          Effect.gen(function* () {
            const { accountId, region } = yield* AWSEnvironment.current;
            return yield* iot.listRoleAliases.pages({}).pipe(
              Stream.runCollect,
              Effect.map((chunk) =>
                Array.from(chunk).flatMap((page) =>
                  (page.roleAliases ?? []).map((alias) => ({
                    roleAlias: alias,
                    roleAliasArn: roleAliasArnOf(accountId, region, alias),
                  })),
                ),
              ),
            );
          }),
        read: Effect.fn(function* ({ id, olds, output }) {
          const roleAlias =
            output?.roleAlias ??
            (olds ? yield* createName(id, olds) : yield* createPhysicalName({ id }));
          const found = yield* iot
            .describeRoleAlias({ roleAlias })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.roleAliasDescription?.roleAliasArn) return undefined;
          const attrs = {
            roleAlias: found.roleAliasDescription.roleAlias ?? roleAlias,
            roleAliasArn: found.roleAliasDescription.roleAliasArn,
          };
          const tags = yield* readIotTags(attrs.roleAliasArn);
          return (yield* hasAlchemyTags(id, tags)) ? attrs : Unowned(attrs);
        }),
        diff: Effect.fn(function* ({ id, news, olds }) {
          if (!isResolved(news)) return undefined;
          const oldName = olds ? yield* createName(id, olds) : undefined;
          const newName = yield* createName(id, news);
          if (oldName !== newName) return { action: "replace" as const };
          return undefined;
        }),
        reconcile: Effect.fn(function* ({ id, news, output, session }) {
          const roleAlias = output?.roleAlias ?? (yield* createName(id, news));

          let live = yield* iot
            .describeRoleAlias({ roleAlias })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));

          let roleAliasArn = live?.roleAliasDescription?.roleAliasArn;
          if (roleAliasArn === undefined) {
            const res = yield* iot
              .createRoleAlias({
                roleAlias,
                roleArn: news.roleArn,
                credentialDurationSeconds: news.credentialDurationSeconds,
              })
              .pipe(Effect.catchTag("ResourceAlreadyExistsException", () => Effect.undefined));
            if (res?.roleAliasArn) {
              roleAliasArn = res.roleAliasArn;
            } else {
              live = yield* iot.describeRoleAlias({ roleAlias });
              roleAliasArn = live.roleAliasDescription!.roleAliasArn!;
            }
          } else {
            yield* iot.updateRoleAlias({
              roleAlias,
              roleArn: news.roleArn,
              credentialDurationSeconds: news.credentialDurationSeconds,
            });
          }

          yield* syncIotTags(roleAliasArn, id, news.tags);

          yield* session.note(roleAlias);
          return { roleAlias, roleAliasArn };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* iot
            .deleteRoleAlias({ roleAlias: output.roleAlias })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
        }),
      });
    }),
  );
