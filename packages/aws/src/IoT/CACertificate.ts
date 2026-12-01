import * as iot from "@distilled.cloud/aws/iot";
import { Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import { hasAlchemyTags } from "alchemy/Tags";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import type { Providers } from "../Providers.ts";
import { readIotTags, syncIotTags } from "./internal.ts";

export interface CACertificateProps {
  /** PEM-encoded CA certificate. Changing it replaces the CA certificate. */
  caCertificate: string;
  /** PEM-encoded verification certificate proving possession of the CA private key. */
  verificationCertificate?: string;
  /** Whether to activate the CA immediately. @default true */
  setAsActive?: boolean;
  /** Whether devices presenting certs signed by this CA auto-register on connect. @default true */
  allowAutoRegistration?: boolean;
  /** JITP registration template configuration. */
  registrationConfig?: {
    templateBody?: string;
    roleArn?: string;
    templateName?: string;
  };
  /** User tags to attach to the CA certificate. */
  tags?: Record<string, string>;
}

export interface CACertificateLookup {
  certificateId: string;
}

export interface CACertificate extends Resource<
  "AWS.IoT.CACertificate",
  CACertificateProps,
  { certificateId: string; certificateArn: string },
  never,
  Providers,
  CACertificateLookup
> {}

/** An AWS IoT registered CA Certificate (for BYOCA JITP/JITR). @resource */
export const CACertificate = Resource<CACertificate>("AWS.IoT.CACertificate");

export const CACertificateProvider = () =>
  Provider.effect(
    CACertificate,
    Effect.gen(function* () {
      return CACertificate.Provider.of({
        stables: ["certificateId", "certificateArn"],
        lookup: Effect.fn(function* ({ certificateId }) {
          const found = yield* iot
            .describeCACertificate({ certificateId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.certificateDescription?.certificateArn) return undefined;
          return { certificateId, certificateArn: found.certificateDescription.certificateArn };
        }),
        list: () =>
          iot.listCACertificates.pages({}).pipe(
            Stream.runCollect,
            Effect.map((chunk) =>
              Array.from(chunk).flatMap((page) =>
                (page.certificates ?? [])
                  .filter((c) => c.certificateId != null && c.certificateArn != null)
                  .map((c) => ({
                    certificateId: c.certificateId!,
                    certificateArn: c.certificateArn!,
                  })),
              ),
            ),
          ),
        read: Effect.fn(function* ({ id, output }) {
          if (!output?.certificateId) return undefined;
          const found = yield* iot
            .describeCACertificate({ certificateId: output.certificateId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.certificateDescription?.certificateArn) return undefined;
          const attrs = {
            certificateId: found.certificateDescription.certificateId ?? output.certificateId,
            certificateArn: found.certificateDescription.certificateArn,
          };
          const tags = yield* readIotTags(attrs.certificateArn);
          return (yield* hasAlchemyTags(id, tags)) ? attrs : Unowned(attrs);
        }),
        diff: Effect.fn(function* ({ news, olds }) {
          if (!isResolved(news)) return undefined;
          if (news.caCertificate !== olds?.caCertificate) {
            return { action: "replace" as const };
          }
          return undefined;
        }),
        reconcile: Effect.fn(function* ({ id, news, output, session }) {
          const live = output?.certificateId
            ? yield* iot
                .describeCACertificate({ certificateId: output.certificateId })
                .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined))
            : undefined;

          let certificateId = live?.certificateDescription?.certificateId;
          let certificateArn = live?.certificateDescription?.certificateArn;

          if (certificateId === undefined || certificateArn === undefined) {
            const res = yield* iot.registerCACertificate({
              caCertificate: news.caCertificate,
              verificationCertificate: news.verificationCertificate,
              setAsActive: news.setAsActive ?? true,
              allowAutoRegistration: news.allowAutoRegistration ?? true,
              registrationConfig: news.registrationConfig,
              certificateMode: news.verificationCertificate ? "DEFAULT" : "SNI_ONLY",
            });
            certificateId = res.certificateId!;
            certificateArn = res.certificateArn!;
          } else {
            yield* iot.updateCACertificate({
              certificateId,
              newStatus: (news.setAsActive ?? true) ? "ACTIVE" : "INACTIVE",
              newAutoRegistrationStatus:
                (news.allowAutoRegistration ?? true) ? "ENABLE" : "DISABLE",
              registrationConfig: news.registrationConfig,
            });
          }

          yield* syncIotTags(certificateArn, id, news.tags);

          yield* session.note(certificateId);
          return { certificateId, certificateArn };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* iot
            .updateCACertificate({ certificateId: output.certificateId, newStatus: "INACTIVE" })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
          yield* iot
            .deleteCACertificate({ certificateId: output.certificateId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
        }),
      });
    }),
  );
