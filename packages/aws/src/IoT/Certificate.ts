import * as iot from "@distilled.cloud/aws/iot";
import { Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import type { Providers } from "../Providers.ts";
import { detachAllCertificateThings } from "./internal.ts";

export interface CertificateProps {
  /**
   * PKCS#10 Certificate Signing Request (PEM). Mutually exclusive with `certificatePem`.
   * Changing it replaces the certificate.
   */
  certificateSigningRequest?: string;
  /**
   * PEM-encoded X.509 certificate to register without a CA (`RegisterCertificateWithoutCA`).
   * Mutually exclusive with `certificateSigningRequest`. Changing it replaces the certificate.
   */
  certificatePem?: string;
  /** Whether to activate the certificate upon creation. @default true */
  setAsActive?: boolean;
}

export interface CertificateLookup {
  certificateId: string;
}

export interface Certificate extends Resource<
  "AWS.IoT.Certificate",
  CertificateProps,
  {
    certificateId: string;
    certificateArn: string;
    certificatePem: string;
  },
  never,
  Providers,
  CertificateLookup
> {}

/** An AWS IoT X.509 certificate (signed from a CSR or registered without a CA). @resource */
export const Certificate = Resource<Certificate>("AWS.IoT.Certificate");

export const CertificateProvider = () =>
  Provider.effect(
    Certificate,
    Effect.gen(function* () {
      return Certificate.Provider.of({
        stables: ["certificateId", "certificateArn", "certificatePem"],
        lookup: Effect.fn(function* ({ certificateId }) {
          const found = yield* iot
            .describeCertificate({ certificateId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.certificateDescription?.certificateArn) return undefined;
          return {
            certificateId,
            certificateArn: found.certificateDescription.certificateArn,
            certificatePem: found.certificateDescription.certificatePem!,
          };
        }),
        list: () =>
          iot.listCertificates.pages({}).pipe(
            Stream.runCollect,
            Effect.map((chunk) =>
              Array.from(chunk).flatMap((page) =>
                (page.certificates ?? [])
                  .filter((c) => c.certificateId != null && c.certificateArn != null)
                  .map((c) => ({
                    certificateId: c.certificateId!,
                    certificateArn: c.certificateArn!,
                    certificatePem: "",
                  })),
              ),
            ),
          ),
        read: Effect.fn(function* ({ olds, output }) {
          if (!output?.certificateId) return undefined;
          const desc = yield* iot
            .describeCertificate({ certificateId: output.certificateId })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!desc?.certificateDescription?.certificateArn) return undefined;
          const attrs = {
            certificateId: desc.certificateDescription.certificateId ?? output.certificateId,
            certificateArn: desc.certificateDescription.certificateArn,
            certificatePem:
              desc.certificateDescription.certificatePem ?? output.certificatePem ?? "",
          };
          // Certificates do not support AWS tags; treat as Unowned without prior state.
          return olds === undefined ? Unowned(attrs) : attrs;
        }),
        diff: Effect.fn(function* ({ news, olds }) {
          if (!isResolved(news)) return undefined;
          if (
            news.certificateSigningRequest !== olds?.certificateSigningRequest ||
            news.certificatePem !== olds?.certificatePem
          ) {
            return { action: "replace" as const };
          }
          if ((news.setAsActive ?? true) !== (olds?.setAsActive ?? true)) {
            return { action: "update" as const };
          }
          return undefined;
        }),
        reconcile: Effect.fn(function* ({ news, output, session }) {
          const live = output?.certificateId
            ? yield* iot
                .describeCertificate({ certificateId: output.certificateId })
                .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined))
            : undefined;

          if (!live?.certificateDescription?.certificateId) {
            if (news.certificateSigningRequest) {
              const res = yield* iot.createCertificateFromCsr({
                certificateSigningRequest: news.certificateSigningRequest,
                setAsActive: news.setAsActive ?? true,
              });
              yield* session.note(res.certificateId!);
              return {
                certificateId: res.certificateId!,
                certificateArn: res.certificateArn!,
                certificatePem: res.certificatePem!,
              };
            }
            if (news.certificatePem) {
              const res = yield* iot.registerCertificateWithoutCA({
                certificatePem: news.certificatePem,
                status: (news.setAsActive ?? true) ? "ACTIVE" : "INACTIVE",
              });
              yield* session.note(res.certificateId!);
              return {
                certificateId: res.certificateId!,
                certificateArn: res.certificateArn!,
                certificatePem: news.certificatePem,
              };
            }
            return yield* Effect.die(
              new Error(
                "AWS.IoT.Certificate requires either certificateSigningRequest or certificatePem",
              ),
            );
          }

          yield* iot.updateCertificate({
            certificateId: live.certificateDescription.certificateId,
            newStatus: (news.setAsActive ?? true) ? "ACTIVE" : "INACTIVE",
          });
          yield* session.note(live.certificateDescription.certificateId);
          return {
            certificateId: live.certificateDescription.certificateId,
            certificateArn: live.certificateDescription.certificateArn!,
            certificatePem: live.certificateDescription.certificatePem ?? output!.certificatePem,
          };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* detachAllCertificateThings(output.certificateArn);
          yield* iot
            .updateCertificate({ certificateId: output.certificateId, newStatus: "INACTIVE" })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
          yield* iot
            .deleteCertificate({ certificateId: output.certificateId, forceDelete: true })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
        }),
      });
    }),
  );
