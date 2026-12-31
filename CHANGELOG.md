# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](http://keepachangelog.com/en/1.1.0/),

## [Unreleased]

**Added**

- `TxnConflictException.getReason()` reports why the server aborted a transaction, as a
  `TxnConflictException.AbortReason`: `CONFLICT`, `PREDICATE_MOVE`, `STALE_STARTTS`, or `UNKNOWN`.
  The category is parsed from the front of the gRPC status description, which Dgraph servers with
  [dgraph-io/dgraph#9747](https://github.com/dgraph-io/dgraph/pull/9747) send. Older servers, and
  causes the server leaves uncategorized, report `UNKNOWN`. `getMessage()` and `isRetryable()` are
  unchanged. ([#290])

**Changed**

- `TxnConflictException.getReason()` reads the category from the structured error detail
  (`google.rpc.ErrorInfo`) that Dgraph servers with
  [dgraph-io/dgraph#9940](https://github.com/dgraph-io/dgraph/pull/9940) attach to an abort. Against
  a server that sends only the description prefix, the prefix is parsed as before. The values of
  `AbortReason` and the exception message are unchanged. ([#304])
- `com.google.api.grpc:proto-google-common-protos` is now a declared dependency. It was already on
  the classpath through `grpc-protobuf`, at the same version. ([#304])

## [25.1.0] - 2026-12-11

**Changed**

- `AsyncTransaction.close()` logs a failed abort instead of throwing it, so closing no longer masks
  the result of the work the transaction wrapped. Code that catches a close-time failure from an
  async transaction no longer sees one. `Transaction.close()` still throws; both javadocs record the
  difference. ([#294])
- `DgraphAsyncClient.withRetry` completes exceptionally with a bare `DgraphException` on every path,
  so `whenComplete`, `handle`, and `exceptionally` callbacks receive the `DgraphException` itself.
  Retry exhaustion previously handed those callbacks a `CompletionException` wrapping it, while a
  first-attempt failure handed them the exception directly. `join()` and `get()` are unaffected:
  both wrapped before and still wrap. `DgraphClient.withRetry` runs a separate synchronous retry
  loop and is unchanged. ([#294])

**Removed**

- chore: remove the `integrationTest` source set and task. Neither had ever run: the configured
  source directory `src/integration-test/java` does not exist, the task never called `useTestNG()`
  so it would have run none of this project's TestNG tests, its dependency configurations extended
  `testCompile`/`testRuntime` (removed in Gradle 7, and this project builds with Gradle 8), and
  nothing wired it into `check` or CI. Splitting the cluster-dependent tests out of `src/test`
  remains worth doing, and needs scaffolding that works. ([#296])

**Fixed**

- fix: `DgraphAsyncClient` no longer blocks a `ForkJoinPool.commonPool()` thread for the full
  duration of each gRPC call, which could starve the JVM-wide common pool under load.
  `CompletableFutures.runWithRetries` now composes on the gRPC future instead of calling a blocking
  `.get()`, and `jwt` writes are guarded by the write lock. ([#294])
- fix: futures returned by `DgraphAsyncClient` complete on the executor given to the constructor,
  including the JWT-refresh retry and `withRetry`'s backoff, which previously completed on a gRPC
  channel thread and on the common pool respectively. The one exception is a rejection by that
  executor, which completes the future on whichever thread observed the rejection. ([#294])
- fix: a `RejectedExecutionException` from the callback executor no longer leaves the returned
  future permanently incomplete. `withRetry` now relays the rejection instead of hanging, and every
  rejection surfaces as a `DgraphException` like any other failure. ([#294])
- fix: a JWT refresh attempted with no refresh token now fails with `AuthException` carrying
  `UNAUTHENTICATED`, completing the typed exception hierarchy. It previously threw a bare
  `java.lang.Exception`, which `Exceptions.translate` flattened into a generic `DgraphException`
  reporting `INTERNAL`. Code catching `DgraphException` is unaffected; code that distinguishes
  `AuthException` now sees this case. ([#297])
- fix: send exactly one `accessJwt` header per request. `anyClient()` attached the token and every
  call site attached it again, so each request carried a duplicate, and a request retried after a
  JWT refresh carried both the new token and the expired one. It kept working only because Dgraph
  reads the first value; grpc-java's own `Metadata.get` would have read the expired one. Login
  requests no longer present the token they replace. ([#295])

**Deprecated**

- `DgraphAsyncClient(DgraphGrpc.DgraphStub...)` is deprecated in favor of
  `DgraphAsyncClient(Executor, DgraphGrpc.DgraphStub...)`. It still defaults to
  `ForkJoinPool.commonPool()`, which is unsuitable for I/O continuations: it is a JVM-wide singleton
  sized `availableProcessors() - 1`, cannot be tuned per library, and runs unnamed daemon threads
  that hide contention in a thread dump. Compiling against it warns; nothing breaks. ([#294])

## [25.0.0] - 2026-04-01

**Added**

- feat: add RunDQL API for running DQL queries and mutations directly
- feat: add allocateUIDs, allocateTimestamps, and allocateNamespaces methods
- feat: add namespace management (createNamespace, dropNamespace, listNamespaces)
- feat: add convenience methods (dropAll, dropData, dropPredicate, dropType, setSchema)
- feat: updated proto definitions to Dgraph v25 (8 new RPCs)
- feat: typed exception hierarchy with specific error conditions (`ConnectionException`,
  `AlphaException`, `AlphaNotReadyException`, `AlphaShutdownException`, `AlphaOverloadedException`,
  `DeadlineExceededException`, `ResourceExhaustedException`, `QueryException`,
  `DisallowedOperationException`, `AuthException`)
- feat: `isRetryable()` method on all `DgraphException` subclasses
- feat: `Exceptions` utility class (`ExceptionUtil` retained as deprecated alias)
- feat: `withRetry()` on `DgraphClient` and `DgraphAsyncClient` for managed transaction retry with
  exponential backoff. Configurable via `RetryPolicy`.
- feat: add CD workflow to publish releases to Maven Central ([#287])

**Changed**

- Updated copyright from Hypermode Inc. to Istari Digital, Inc.
- Updated GitHub organization references from hypermodeinc to dgraph-io
- `DgraphException` now extends `StatusRuntimeException` instead of `RuntimeException`. Existing
  `catch (StatusRuntimeException e)` and `catch (RuntimeException e)` blocks still catch all Dgraph
  exceptions. Only breaks code that does exact class checks like
  `e.getClass() == RuntimeException.class`.
- `TxnException` now extends `DgraphException` instead of `RuntimeException`. A
  `catch (DgraphException e)` block now also catches `TxnConflictException`, `TxnFinishedException`,
  and `TxnReadOnlyException`. Place specific catches before `catch (DgraphException e)` if you
  handle them differently.
- gRPC errors are now translated to typed `DgraphException` subclasses instead of being thrown as
  raw `StatusRuntimeException`. The original `Status` and trailers are preserved.

**Fixed**

- fix: `checkVersion()`, `login()`, `loginIntoNamespace()`, and `shutdown()` now properly unwrap
  `CompletionException`, matching the behavior of all other sync methods
- fix: `isJwtExpired()` now handles `UNKNOWN` status code

**Deprecated**

- Deprecated clientStubFromSlashEndpoint and clientStubFromCloudEndpoint (now throw
  UnsupportedOperationException)
- Removed Dgraph Cloud section from documentation

## [24.2.0] - 2025-04-21

**Added**

- feat: add support for Dgraph connection strings (#268)

**Fixed**

- chore(deps): Update java minor and patch (#271) (#269) (#267) (#261) (#260)
- chore(deps): Update dependency com.google.protobuf:protobuf-gradle-plugin to v0.9.5 (#270)
- chore(deps): Update dependency org.testng:testng to v7 (#262)
- build(deps): bump com.google.code.gson:gson from 2.11.0 to 2.12.0 in
  /samples/concurrent-modification in the minor-and-patch group (#256)
- build(deps): bump the minor-and-patch group across 4 directories with 1 update (#257) (#255)
  (#254) (#253)

## [24.1.1] - 2024-12-13

**Added**

- add support for big float and fix tests (#246)
- Provide shaded jar with dgraph4j's dependencies (#239)

**Fixed**

- build(deps): bump the minor-and-patch group across 1 directory with 4 updates (#245) (#243) (#244)
  (#241) (#237)
- Upgrade to gradle 7.6.4 (#238)

## [24.0.0] - 2024-08-06

**Added**

- feat: Add Vector Support. ([#220])

**Fixed**

- fix: Issues with disconnects addressed with Netty, protoc and protobuf-java updates. ([#212])

**Security**

- chore: Bump com.google.protobuf:protoc from 3.2.0 to 4.27.2 ([#215])
- chore: Bump org.slf4j:slf4j-simple from 1.7.21 to 2.0.13 ([#214])
- chore: Bump the minor-and-patch group in /samples/concurrent-modification with 2 updates ([#208])
- chore: resolve cves ([#193])
- chore: Bump github/codeql-action from 2 to 3 ([#198])
- chore: Bump actions/setup-go from 3 to 5 ([#195])

**Testing**

- chore: added a test for best effort queries ([#182])

[#296]: https://github.com/dgraph-io/dgraph4j/pull/296
[#290]: https://github.com/dgraph-io/dgraph4j/pull/290
[#304]: https://github.com/dgraph-io/dgraph4j/pull/304
[#295]: https://github.com/dgraph-io/dgraph4j/pull/295
[#297]: https://github.com/dgraph-io/dgraph4j/pull/297
[#294]: https://github.com/dgraph-io/dgraph4j/pull/294
[#287]: https://github.com/dgraph-io/dgraph4j/pull/287
[#220]: https://github.com/hypermodeinc/dgraph4j/pull/220
[#215]: https://github.com/hypermodeinc/dgraph4j/pull/215
[#214]: https://github.com/hypermodeinc/dgraph4j/pull/214
[#212]: https://github.com/hypermodeinc/dgraph4j/pull/212
[#208]: https://github.com/hypermodeinc/dgraph4j/pull/208
[#198]: https://github.com/hypermodeinc/dgraph4j/pull/198
[#195]: https://github.com/hypermodeinc/dgraph4j/pull/195
[#193]: https://github.com/hypermodeinc/dgraph4j/pull/193
[#182]: https://github.com/hypermodeinc/dgraph4j/pull/182

## [21.12.0] - 2021-12-24

- Version bump. No changes from v21.03.2.

## [21.03.2] - 2021-12-24

**Added**

- feat: Add timeout parameters to transaction requests. ([#172])
- feat: Add shutdown method to client. ([#173])

[#172]: https://github.com/hypermodeinc/dgraph4j/pull/172
[#173]: https://github.com/hypermodeinc/dgraph4j/pull/173

## [21.03.1] - 2021-04-22

**Added**

- fix(deprecation): add DgraphClient.clientStubFromCloudEndpoint ([#170])

[#170]: https://github.com/hypermodeinc/dgraph4j/pull/170

## [21.03.0] - 2021-04-08

**Added**

- feat: add loginIntoNamespace API on clients (GRAPHQL-1058) ([#166])

**Deprecated**

- chore: Sync dgo + deprecate Slash endpoint method (GRAPHQL-1141) ([#167])

**Fixed**

- fix(test): Don't use dgraph binary in tests (GRAPHQL-1144) ([#168])

[#166]: https://github.com/hypermodeinc/dgraph4j/pull/166
[#167]: https://github.com/hypermodeinc/dgraph4j/pull/167
[#168]: https://github.com/hypermodeinc/dgraph4j/pull/168

## [20.11.0] - 2020-12-23

**Added**

- feat: Add support for RDF response (DGRAPH-2659) ([#160])

**Changed**

- gRPC: bumped gRPC libs to v1.34.1

[#160]: https://github.com/hypermodeinc/dgraph4j/pull/160

## [20.03.3] - 2020-11-25

**Added**

- feat: add client constructor with executor (DGRAPH-2746) ([#161])

[#161]: https://github.com/hypermodeinc/dgraph4j/pull/161

## [20.03.2] - 2020-10-27

**Added**

- feat: Support for Slash GraphQL endpoint ([#158])

[#158]: https://github.com/hypermodeinc/dgraph4j/pull/158

## [20.03.1] - 2020-07-10

**Added**

- Allow creation of Transaction/AsyncTransaction from TxnContext ([#149])
- feat: Client now has a checkVersion method ([#155])

**Fixed**

- Delete argument from method usePlainText ([#148])

[#149]: https://github.com/hypermodeinc/dgraph4j/pull/149
[#155]: https://github.com/hypermodeinc/dgraph4j/pull/155
[#148]: https://github.com/hypermodeinc/dgraph4j/pull/148

## [20.03.0] - 2020-04-01

**Changed**

- Upgrade grpc version to 1.26.0 ([#130])
- Add docs for background indexing, update api.proto ([1324663])

**Fixed**

- Fix slf4j dependencies. ([#133])
- Fixed running multiple upserts within one transaction ([#137])

[#130]: https://github.com/hypermodeinc/dgraph4j/pull/130
[1324663]: https://github.com/hypermodeinc/dgraph4j/commit/13246633dc87ab884beadf2ac239116890055b48
[#133]: https://github.com/hypermodeinc/dgraph4j/pull/133
[#137]: https://github.com/hypermodeinc/dgraph4j/pull/137

## [2.1.0] - 2020-01-30

**Changed**

- Sync proto files with dgo ([#121])

[#121]: https://github.com/hypermodeinc/dgraph4j/pull/121

## [2.0.2] - 2019-10-13

**Fixed**

- Fix Opencensus tracing. ([#117])

[#117]: https://github.com/hypermodeinc/dgraph4j/pull/117

## [2.0.1] - 2019-09-05

**Fixed**

- Throw TxnConflictException correctly ([#102])

[#102]: https://github.com/hypermodeinc/dgraph4j/pull/102

## [2.0.0] - 2019-09-02

**Changed**

- Upgrade grpc to get rid of Java 11 warnings from grpc ([#94])
- Update grpc API to support Multiple Mutations in future ([#101])

[#94]: https://github.com/hypermodeinc/dgraph4j/pull/94
[#101]: https://github.com/hypermodeinc/dgraph4j/pull/101

## [1.7.5] - 2019-06-29

**Added**

- Add support for upsert block ([#88])

**Fixed**

- Moving the dependency io.opencensus.\* into a test dependency only, ([#89])

[#88]: https://github.com/hypermodeinc/dgraph4j/pull/88
[#89]: https://github.com/hypermodeinc/dgraph4j/pull/89

## [1.7.4] - 2019-06-19

**Added**

- Added best effort method to the transaction class to call the AsyncTransaction class method.
  ([#86])

**Fixed**

- Fix broken tests ([#87])

[#86]: https://github.com/hypermodeinc/dgraph4j/pull/86
[#87]: https://github.com/hypermodeinc/dgraph4j/pull/87

## [1.7.3] - 2019-03-27

**Added**

- added logic for ACL and upgraded the code to be usable with java 11 ([#80])
- Added best effort flag, shorten ACL test timing to match changes in dgraph ([b4bf3bf])

[#80]: https://github.com/hypermodeinc/dgraph4j/pull/80
[b4bf3bf]: https://github.com/hypermodeinc/dgraph4j/commit/b4bf3bf49d7f89f0bffd3a4929f42efbef9a5a31

## [1.7.1] - 2018-10-31

**Added**

- Added the doc and sample code for setting auth token ([#70])
- Readonly support, separating integration tests and unit tests etc ([#71])

**Fixed**

- Fix client selection behavior to match Go client. ([3bb5e23])

[#70]: https://github.com/hypermodeinc/dgraph4j/pull/70
[#71]: https://github.com/hypermodeinc/dgraph4j/pull/71
[3bb5e23]: https://github.com/hypermodeinc/dgraph4j/commit/3bb5e23c6bcbfd7224a602aa34ef33c4c26c24f4

## [1.7.0] - 2018-09-20

- Upgrading grpc-java to v1.15.0

## [1.6.0] - 2018-09-11

- Remove LinRead and sequencing map from client.

## [1.5.0] - 2018-09-03

- Updated api.proto. Added a new preds field to TxnContext.

## [1.4.2] - 2018-08-21

- Added Async client.
- Fixed maven publishing issues

## [1.3.0] - 2018-04-04

- Added option to choose Client/Serve Side sequential mode.

## [1.2.0] - 2018-02-06

- Added possibility to create a DgraphClient with a specified request deadline (#48).

## [1.1.0] - 2018-01-17

- Incorporated proto file changes in Dgraph 1.2.0 release

## [1.0.0] - 2017-12-18

- Fully compatible with Dgraph v1.0

[Unreleased]: https://github.com/dgraph-io/dgraph4j/compare/v25.1.0...HEAD
[25.1.0]: https://github.com/dgraph-io/dgraph4j/compare/v25.0.0...v25.1.0
[25.0.0]: https://github.com/dgraph-io/dgraph4j/compare/v24.2.0...v25.0.0
[24.2.0]: https://github.com/dgraph-io/dgraph4j/compare/v24.1.1...v24.2.0
[24.1.1]: https://github.com/dgraph-io/dgraph4j/compare/v24.0.0...v24.1.1
[24.0.0]: https://github.com/dgraph-io/dgraph4j/compare/v21.12.0...v24.0.0
[21.12.0]: https://github.com/dgraph-io/dgraph4j/compare/v21.03.2...v21.12.0
[21.03.2]: https://github.com/dgraph-io/dgraph4j/compare/v21.03.1...v21.03.2
[21.03.1]: https://github.com/dgraph-io/dgraph4j/compare/v21.03.0...v21.03.1
[21.03.0]: https://github.com/dgraph-io/dgraph4j/compare/v20.11.0...v21.03.0
[20.11.0]: https://github.com/dgraph-io/dgraph4j/compare/v20.03.3...v20.11.0
[20.03.3]: https://github.com/dgraph-io/dgraph4j/compare/v20.03.2...v20.03.3
[20.03.2]: https://github.com/dgraph-io/dgraph4j/compare/v20.03.1...v20.03.2
[20.03.1]: https://github.com/dgraph-io/dgraph4j/compare/v20.03.0...v20.03.1
[20.03.0]: https://github.com/dgraph-io/dgraph4j/compare/v2.1.0...v20.03.0
[2.1.0]: https://github.com/dgraph-io/dgraph4j/compare/v2.0.2...v2.1.0
[2.0.2]: https://github.com/dgraph-io/dgraph4j/compare/v2.0.1...v2.0.2
[2.0.1]: https://github.com/dgraph-io/dgraph4j/compare/v1.7.4...v2.0.1
[1.7.4]: https://github.com/dgraph-io/dgraph4j/compare/v1.7.3...v1.7.4
[1.7.3]: https://github.com/dgraph-io/dgraph4j/compare/v1.7.0...v1.7.3
[1.7.0]: https://github.com/dgraph-io/dgraph4j/compare/v1.6.0...v1.7.0
[1.6.0]: https://github.com/dgraph-io/dgraph4j/compare/v1.5.0...v1.6.0
[1.5.0]: https://github.com/dgraph-io/dgraph4j/compare/v1.4.2...v1.5.0
[1.4.2]: https://github.com/dgraph-io/dgraph4j/compare/v1.3.0...v1.4.2
[1.3.0]: https://github.com/dgraph-io/dgraph4j/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/dgraph-io/dgraph4j/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/dgraph-io/dgraph4j/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/dgraph-io/dgraph4j/tree/v1.0.0
