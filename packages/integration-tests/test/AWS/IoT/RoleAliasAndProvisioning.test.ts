import * as AWS from "@alchemy.run/aws";
import { Role } from "@alchemy.run/aws/IAM";
import {
  Command,
  ProvisioningTemplate,
  RoleAlias,
  roleAliasAssumeRoleTrustPolicy,
} from "@alchemy.run/aws/IoT";
import { describe, expect } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import * as iot from "@distilled.cloud/aws/iot";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

const { test } = Test.make({ providers: AWS.providers() });

const assertRoleAliasGone = (roleAlias: string) =>
  iot.describeRoleAlias({ roleAlias }).pipe(
    Effect.flatMap(() => Effect.fail(new Error(`roleAlias ${roleAlias} still exists`))),
    Effect.catchTag("ResourceNotFoundException", () => Effect.void),
    Effect.retry({
      while: (e) => e instanceof Error,
      schedule: Schedule.max([Schedule.fixed("2 seconds"), Schedule.recurs(10)]),
    }),
  );

describe.sequential(
  "AWS.IoT.RoleAliasAndProvisioning",
  { tags: ["provider:aws", "provider:aws:iot", "provider:aws:iam", "live"] },
  () => {
    test.provider(
      "creates RoleAlias, ProvisioningTemplate (with version rotation), and Command, updates, and deletes",
      (stack) =>
        Effect.gen(function* () {
          yield* stack.destroy();

          const makeTplBody = (desc: string) =>
            JSON.stringify({
              Parameters: { SerialNumber: { Type: "String" } },
              Resources: {
                thing: {
                  Type: "AWS::IoT::Thing",
                  Properties: {
                    ThingName: { Ref: "SerialNumber" },
                    AttributePayload: { version: desc },
                  },
                },
              },
            });

          const created = yield* stack.deploy(
            Effect.gen(function* () {
              const role = yield* Role("IotCredentialsRole", {
                assumeRolePolicyDocument: roleAliasAssumeRoleTrustPolicy(),
              });
              const alias = yield* RoleAlias("DeviceRoleAlias", {
                roleArn: role.roleArn,
                credentialDurationSeconds: 900,
              });
              const tpl = yield* ProvisioningTemplate("FleetTemplate", {
                templateBody: makeTplBody("v1"),
                provisioningRoleArn: role.roleArn,
                enabled: true,
                type: "FLEET_PROVISIONING",
              });
              const cmd = yield* Command("RebootCommand", {
                displayName: "Reboot",
                description: "Reboot gateway",
                namespace: "AWS-IoT",
                payload: {
                  content: new TextEncoder().encode(JSON.stringify({ action: "reboot" })),
                  contentType: "application/json",
                },
              });
              return {
                roleAlias: alias.roleAlias,
                templateName: tpl.templateName,
                commandId: cmd.commandId,
              };
            }),
          );

          const aliasDesc = yield* iot.describeRoleAlias({ roleAlias: created.roleAlias });
          expect(aliasDesc.roleAliasDescription?.credentialDurationSeconds).toEqual(900);

          const tplDesc = yield* iot.describeProvisioningTemplate({
            templateName: created.templateName,
          });
          expect(tplDesc.templateBody).toContain("v1");

          const cmdDesc = yield* iot.getCommand({ commandId: created.commandId });
          expect(cmdDesc.displayName).toEqual("Reboot");

          // Update RoleAlias duration & ProvisioningTemplate body
          yield* stack.deploy(
            Effect.gen(function* () {
              const role = yield* Role("IotCredentialsRole", {
                assumeRolePolicyDocument: roleAliasAssumeRoleTrustPolicy(),
              });
              yield* RoleAlias("DeviceRoleAlias", {
                roleArn: role.roleArn,
                credentialDurationSeconds: 1800,
              });
              yield* ProvisioningTemplate("FleetTemplate", {
                templateBody: makeTplBody("v2"),
                provisioningRoleArn: role.roleArn,
                enabled: true,
                type: "FLEET_PROVISIONING",
              });
              yield* Command("RebootCommand", {
                displayName: "Reboot v2",
                description: "Reboot gateway",
                namespace: "AWS-IoT",
              });
            }),
          );

          const updatedAlias = yield* iot.describeRoleAlias({ roleAlias: created.roleAlias });
          expect(updatedAlias.roleAliasDescription?.credentialDurationSeconds).toEqual(1800);

          yield* stack.destroy();
          yield* assertRoleAliasGone(created.roleAlias);
        }),
      { timeout: 180_000 },
    );
  },
);
