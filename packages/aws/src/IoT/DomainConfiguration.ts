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

export interface DomainConfigurationProps {
  /** Name of the domain configuration. Changing it replaces the configuration. */
  domainConfigurationName?: string;
  /** Custom domain name. Changing it replaces the configuration. */
  domainName?: string;
  /** ARNs of the ACM server certificates for the domain. Changing it replaces the configuration. */
  serverCertificateArns?: string[];
  /** Custom authorizer configuration for the domain. */
  authorizerConfig?: iot.AuthorizerConfig;
  /** Type of service delivered by the endpoint. Changing it replaces the configuration. */
  serviceType?: "DATA" | "CREDENTIAL_PROVIDER" | "JOBS";
  /** Status of the domain configuration. */
  domainConfigurationStatus?: "ENABLED" | "DISABLED";
  /** TLS configuration for the domain. */
  tlsConfig?: iot.TlsConfig;
  /** Authentication type for the domain. */
  authenticationType?: iot.AuthenticationType;
  /** Application protocol for the domain. */
  applicationProtocol?: iot.ApplicationProtocol;
  /** User tags to attach to the domain configuration. */
  tags?: Record<string, string>;
}

export interface DomainConfigurationLookup {
  domainConfigurationName: string;
}

export interface DomainConfiguration extends Resource<
  "AWS.IoT.DomainConfiguration",
  DomainConfigurationProps,
  { domainConfigurationName: string; domainConfigurationArn: string },
  never,
  Providers,
  DomainConfigurationLookup
> {}

/** An AWS IoT Custom Domain Configuration. @resource */
export const DomainConfiguration = Resource<DomainConfiguration>("AWS.IoT.DomainConfiguration");

export const DomainConfigurationProvider = () =>
  Provider.effect(
    DomainConfiguration,
    Effect.gen(function* () {
      const createName = Effect.fn(function* (id: string, props: DomainConfigurationProps) {
        return props.domainConfigurationName ?? (yield* createPhysicalName({ id }));
      });

      return DomainConfiguration.Provider.of({
        stables: ["domainConfigurationName", "domainConfigurationArn"],
        lookup: Effect.fn(function* ({ domainConfigurationName }) {
          const found = yield* iot
            .describeDomainConfiguration({ domainConfigurationName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.domainConfigurationArn) return undefined;
          return {
            domainConfigurationName: found.domainConfigurationName ?? domainConfigurationName,
            domainConfigurationArn: found.domainConfigurationArn,
          };
        }),
        list: () =>
          iot.listDomainConfigurations.pages({}).pipe(
            Stream.runCollect,
            Effect.map((chunk) =>
              Array.from(chunk).flatMap((page) =>
                (page.domainConfigurations ?? [])
                  .filter(
                    (d) => d.domainConfigurationName != null && d.domainConfigurationArn != null,
                  )
                  .map((d) => ({
                    domainConfigurationName: d.domainConfigurationName!,
                    domainConfigurationArn: d.domainConfigurationArn!,
                  })),
              ),
            ),
          ),
        read: Effect.fn(function* ({ id, olds, output }) {
          const domainConfigurationName =
            output?.domainConfigurationName ??
            (olds ? yield* createName(id, olds) : yield* createPhysicalName({ id }));
          const found = yield* iot
            .describeDomainConfiguration({ domainConfigurationName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.domainConfigurationArn) return undefined;
          const attrs = {
            domainConfigurationName: found.domainConfigurationName ?? domainConfigurationName,
            domainConfigurationArn: found.domainConfigurationArn,
          };
          const tags = yield* readIotTags(attrs.domainConfigurationArn);
          return (yield* hasAlchemyTags(id, tags)) ? attrs : Unowned(attrs);
        }),
        diff: Effect.fn(function* ({ id, news, olds }) {
          if (!isResolved(news)) return undefined;
          const oldName = olds ? yield* createName(id, olds) : undefined;
          const newName = yield* createName(id, news);
          if (
            oldName !== newName ||
            news.serviceType !== olds?.serviceType ||
            news.domainName !== olds?.domainName ||
            JSON.stringify(news.serverCertificateArns) !==
              JSON.stringify(olds?.serverCertificateArns)
          ) {
            return { action: "replace" as const };
          }
          return undefined;
        }),
        reconcile: Effect.fn(function* ({ id, news, output, session }) {
          const domainConfigurationName =
            output?.domainConfigurationName ?? (yield* createName(id, news));

          let live = yield* iot
            .describeDomainConfiguration({ domainConfigurationName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));

          let domainConfigurationArn = live?.domainConfigurationArn;
          if (domainConfigurationArn === undefined) {
            const res = yield* iot
              .createDomainConfiguration({
                domainConfigurationName,
                domainName: news.domainName,
                serverCertificateArns: news.serverCertificateArns,
                authorizerConfig: news.authorizerConfig,
                serviceType: news.serviceType,
                tlsConfig: news.tlsConfig,
                authenticationType: news.authenticationType,
                applicationProtocol: news.applicationProtocol,
              })
              .pipe(Effect.catchTag("ResourceAlreadyExistsException", () => Effect.undefined));
            if (res?.domainConfigurationArn) {
              domainConfigurationArn = res.domainConfigurationArn;
            } else {
              live = yield* iot.describeDomainConfiguration({ domainConfigurationName });
              domainConfigurationArn = live.domainConfigurationArn!;
            }
            if (news.domainConfigurationStatus === "DISABLED") {
              yield* iot.updateDomainConfiguration({
                domainConfigurationName,
                domainConfigurationStatus: "DISABLED",
              });
            }
          } else {
            yield* iot.updateDomainConfiguration({
              domainConfigurationName,
              authorizerConfig: news.authorizerConfig,
              domainConfigurationStatus: news.domainConfigurationStatus,
              tlsConfig: news.tlsConfig,
              authenticationType: news.authenticationType,
              applicationProtocol: news.applicationProtocol,
            });
          }

          yield* syncIotTags(domainConfigurationArn, id, news.tags);

          yield* session.note(domainConfigurationName);
          return { domainConfigurationName, domainConfigurationArn };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* iot
            .updateDomainConfiguration({
              domainConfigurationName: output.domainConfigurationName,
              domainConfigurationStatus: "DISABLED",
            })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
          yield* iot
            .deleteDomainConfiguration({ domainConfigurationName: output.domainConfigurationName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
        }),
      });
    }),
  );
