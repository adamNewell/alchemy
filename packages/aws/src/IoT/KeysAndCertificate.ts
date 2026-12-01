import * as iot from "@distilled.cloud/aws/iot";
import { Unowned } from "alchemy/AdoptPolicy";
import { isResolved } from "alchemy/Diff";
import * as Provider from "alchemy/Provider";
import { Resource } from "alchemy/Resource";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Stream from "effect/Stream";
import type { Providers } from "../Providers.ts";
import { detachAllCertificateThings } from "./internal.ts";

export interface KeysAndCertificateProps {
  /** Whether to activate the certificate upon creation. @default true */
  setAsActive?: boolean;
}

export interface KeysAndCertificate extends Resource<
  "AWS.IoT.KeysAndCertificate",
  KeysAndCertificateProps,
  {
    certificateId: string;
    certificateArn: string;
    certificatePem: string;
    publicKey: string;
    /** Private key returned once at creation, stored as a redacted secret in state. */
    privateKey: Redacted.Redacted<string>;
  },
  never,
  Providers
> {}

/**
 * An AWS IoT X.509 certificate and key pair.
 *
 * `privateKey` is wrapped in `Redacted.Redacted<string>` in state. When private
 * keys should stay off AWS and out of state, use {@link Certificate} with a CSR instead.
 *
 * @resource
 */
export const KeysAndCertificate = Resource<KeysAndCertificate>("AWS.IoT.KeysAndCertificate");

export const KeysAndCertificateProvider = () =>
  Provider.effect(
    KeysAndCertificate,
    Effect.gen(function* () {
      return KeysAndCertificate.Provider.of({
        stables: ["certificateId", "certificateArn", "certificatePem", "publicKey", "privateKey"],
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
                    publicKey: "",
                    privateKey: Redacted.make(""),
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
            ...output,
            certificateId: desc.certificateDescription.certificateId ?? output.certificateId,
            certificateArn: desc.certificateDescription.certificateArn,
            certificatePem: desc.certificateDescription.certificatePem ?? output.certificatePem,
          };
          return olds === undefined ? Unowned(attrs) : attrs;
        }),
        diff: Effect.fn(function* ({ news, olds }) {
          if (!isResolved(news)) return undefined;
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
            const res = yield* iot.createKeysAndCertificate({
              setAsActive: news.setAsActive ?? true,
            });
            yield* session.note(res.certificateId!);
            const rawPrivateKey = res.keyPair?.PrivateKey;
            return {
              certificateId: res.certificateId!,
              certificateArn: res.certificateArn!,
              certificatePem: res.certificatePem!,
              publicKey: res.keyPair?.PublicKey ?? "",
              privateKey: rawPrivateKey
                ? Redacted.isRedacted(rawPrivateKey)
                  ? rawPrivateKey
                  : Redacted.make(rawPrivateKey)
                : Redacted.make(""),
            };
          }
          yield* iot.updateCertificate({
            certificateId: live.certificateDescription.certificateId,
            newStatus: (news.setAsActive ?? true) ? "ACTIVE" : "INACTIVE",
          });
          yield* session.note(live.certificateDescription.certificateId);
          return output!;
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
