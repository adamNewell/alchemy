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

export interface AuthorizerProps {
  /** Name of the custom authorizer. Changing it replaces the authorizer. */
  authorizerName?: string;
  /** ARN of the AWS Lambda function that validates tokens. */
  authorizerFunctionArn: string;
  /** Key used to extract the token from the request. */
  tokenKeyName?: string;
  /** Public keys used to verify the token signature. */
  tokenSigningPublicKeys?: Record<string, string>;
  /** Status of the authorizer. @default "ACTIVE" */
  status?: "ACTIVE" | "INACTIVE";
  /** Whether IoT Core skips token signature verification. Changing it replaces the authorizer. */
  signingDisabled?: boolean;
  /** Whether to enable caching of HTTP authorizer responses. */
  enableCachingForHttp?: boolean;
  /** User tags to attach to the authorizer. */
  tags?: Record<string, string>;
}

export interface AuthorizerLookup {
  authorizerName: string;
}

export interface Authorizer extends Resource<
  "AWS.IoT.Authorizer",
  AuthorizerProps,
  { authorizerName: string; authorizerArn: string },
  never,
  Providers,
  AuthorizerLookup
> {}

/** An AWS IoT Custom Authorizer. @resource */
export const Authorizer = Resource<Authorizer>("AWS.IoT.Authorizer");

export const AuthorizerProvider = () =>
  Provider.effect(
    Authorizer,
    Effect.gen(function* () {
      const createName = Effect.fn(function* (id: string, props: AuthorizerProps) {
        return props.authorizerName ?? (yield* createPhysicalName({ id }));
      });

      return Authorizer.Provider.of({
        stables: ["authorizerName", "authorizerArn"],
        lookup: Effect.fn(function* ({ authorizerName }) {
          const found = yield* iot
            .describeAuthorizer({ authorizerName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.authorizerDescription?.authorizerArn) return undefined;
          return {
            authorizerName: found.authorizerDescription.authorizerName ?? authorizerName,
            authorizerArn: found.authorizerDescription.authorizerArn,
          };
        }),
        list: () =>
          iot.listAuthorizers.pages({}).pipe(
            Stream.runCollect,
            Effect.map((chunk) =>
              Array.from(chunk).flatMap((page) =>
                (page.authorizers ?? [])
                  .filter((a) => a.authorizerName != null && a.authorizerArn != null)
                  .map((a) => ({
                    authorizerName: a.authorizerName!,
                    authorizerArn: a.authorizerArn!,
                  })),
              ),
            ),
          ),
        read: Effect.fn(function* ({ id, olds, output }) {
          const authorizerName =
            output?.authorizerName ??
            (olds ? yield* createName(id, olds) : yield* createPhysicalName({ id }));
          const found = yield* iot
            .describeAuthorizer({ authorizerName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));
          if (!found?.authorizerDescription?.authorizerArn) return undefined;
          const attrs = {
            authorizerName: found.authorizerDescription.authorizerName ?? authorizerName,
            authorizerArn: found.authorizerDescription.authorizerArn,
          };
          const tags = yield* readIotTags(attrs.authorizerArn);
          return (yield* hasAlchemyTags(id, tags)) ? attrs : Unowned(attrs);
        }),
        diff: Effect.fn(function* ({ id, news, olds }) {
          if (!isResolved(news)) return undefined;
          const oldName = olds ? yield* createName(id, olds) : undefined;
          const newName = yield* createName(id, news);
          if (
            oldName !== newName ||
            (news.signingDisabled ?? false) !== (olds?.signingDisabled ?? false)
          ) {
            return { action: "replace" as const };
          }
          return undefined;
        }),
        reconcile: Effect.fn(function* ({ id, news, output, session }) {
          const authorizerName = output?.authorizerName ?? (yield* createName(id, news));

          let live = yield* iot
            .describeAuthorizer({ authorizerName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.undefined));

          let authorizerArn = live?.authorizerDescription?.authorizerArn;
          if (authorizerArn === undefined) {
            const res = yield* iot
              .createAuthorizer({
                authorizerName,
                authorizerFunctionArn: news.authorizerFunctionArn,
                tokenKeyName: news.tokenKeyName,
                tokenSigningPublicKeys: news.tokenSigningPublicKeys,
                status: news.status ?? "ACTIVE",
                signingDisabled: news.signingDisabled,
                enableCachingForHttp: news.enableCachingForHttp,
              })
              .pipe(Effect.catchTag("ResourceAlreadyExistsException", () => Effect.undefined));
            if (res?.authorizerArn) {
              authorizerArn = res.authorizerArn;
            } else {
              live = yield* iot.describeAuthorizer({ authorizerName });
              authorizerArn = live.authorizerDescription!.authorizerArn!;
            }
          } else {
            yield* iot.updateAuthorizer({
              authorizerName,
              authorizerFunctionArn: news.authorizerFunctionArn,
              tokenKeyName: news.tokenKeyName,
              tokenSigningPublicKeys: news.tokenSigningPublicKeys,
              status: news.status ?? "ACTIVE",
              enableCachingForHttp: news.enableCachingForHttp,
            });
          }

          yield* syncIotTags(authorizerArn, id, news.tags);

          yield* session.note(authorizerName);
          return { authorizerName, authorizerArn };
        }),
        delete: Effect.fn(function* ({ output }) {
          if (!output) return;
          yield* iot
            .updateAuthorizer({ authorizerName: output.authorizerName, status: "INACTIVE" })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
          yield* iot
            .deleteAuthorizer({ authorizerName: output.authorizerName })
            .pipe(Effect.catchTag("ResourceNotFoundException", () => Effect.void));
        }),
      });
    }),
  );
