/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package io.dgraph;

import static org.testng.Assert.*;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.google.rpc.ErrorInfo;
import com.google.rpc.RetryInfo;
import io.dgraph.TxnConflictException.AbortReason;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Set;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit tests for surfacing the transaction-abort reason to the client. The Dgraph server frames
 * every abort as {@code "<code>: Transaction has been aborted. Please retry. <detail>"} on the gRPC
 * ABORTED status, and drops the {@code "<code>: "} prefix when no published category fits. A
 * current server also names the category in a {@code google.rpc.ErrorInfo} detail on the status.
 * These tests verify that {@link TxnConflictException#getReason()} reads the detail when there is
 * one and parses the prefix otherwise, that the mapping from a raw gRPC error goes through {@link
 * Exceptions#translate}, and that behavior degrades gracefully against a server that reports no
 * reason.
 */
public class AbortReasonTest {

  private StatusRuntimeException aborted(String description) {
    return Status.Code.ABORTED.toStatus().withDescription(description).asRuntimeException();
  }

  private TxnConflictException conflictExceptionFor(String description) {
    DgraphException ex = Exceptions.translate(aborted(description));
    assertTrue(
        ex instanceof TxnConflictException,
        "ABORTED status should map to TxnConflictException, got " + ex.getClass());
    return (TxnConflictException) ex;
  }

  // The sentence a server without abort reasons sent for every abort. A current server still puts
  // it in every abort message, so clients that recognize aborts by message text keep working.
  private static final String LEGACY_SENTENCE = "Transaction has been aborted. Please retry";

  // Verbatim descriptions the server sends, as framed by abortReason() in
  // dgraph/cmd/zero/oracle.go: "<category>: <legacy sentence>. <detail>". Kept literal rather than
  // abbreviated so these fixtures stay a faithful record of the wire format: several contain
  // colons of their own after the category prefix, which is exactly the case the prefix parser has
  // to get right. TestAbortVocabulary in dgraph/cmd/zero/oracle_reason_test.go pins the same set.
  private static final String SERVER_CONFLICT =
      "conflict: Transaction has been aborted. Please retry. Another transaction committed to one "
          + "of the same keys. The conflicting key cannot be identified: it may be the data key "
          + "written directly, or an index or count key derived from it. On an @upsert predicate "
          + "the uid is excluded, so any two transactions writing the same value conflict";
  private static final String SERVER_STALE_STARTTS =
      "stale-startts: Transaction has been aborted. Please retry. Its start timestamp is older "
          + "than the oldest timestamp Zero can still validate (Zero leader change, or its "
          + "conflict map was trimmed at a snapshot)";
  private static final String SERVER_MOVE_IN_FLIGHT =
      "predicate-move: Transaction has been aborted. Please retry. Commits on predicate name are "
          + "blocked due to predicate move";
  private static final String SERVER_MOVE_COMPLETED =
      "predicate-move: Transaction has been aborted. Please retry. Mutation done in group: 1. "
          + "Predicate name assigned to 2";

  // Causes the server deliberately leaves uncategorized: it says what happened, but no published
  // category fits, so it sends the legacy sentence and the detail with no prefix rather than
  // implying a wrong remedy.
  private static final String SERVER_PRE_ABORTED =
      "Transaction has been aborted. Please retry. It was already aborted before this commit was "
          + "decided, for example because a schema update or a drop-predicate cancelled pending "
          + "transactions on a predicate it touched, the server aged it out after --limit "
          + "\"txn-abort-after\" of idleness, or the client discarded it concurrently";
  private static final String SERVER_TABLET_NIL =
      "Transaction has been aborted. Please retry. Tablet for name is nil";
  private static final String SERVER_MALFORMED_KEY =
      "Transaction has been aborted. Please retry. Unable to find group id in 1name";
  private static final String SERVER_BAD_GROUP_ID =
      "Transaction has been aborted. Please retry. unable to parse group id from x-0-name: "
          + "strconv.ParseUint: parsing \"x\": invalid syntax";
  private static final String SERVER_CTX_CANCELLED =
      "Transaction has been aborted. Please retry. context canceled";

  private static final String[] SERVER_CATEGORIZED = {
    SERVER_CONFLICT, SERVER_STALE_STARTTS, SERVER_MOVE_IN_FLIGHT, SERVER_MOVE_COMPLETED,
  };
  private static final String[] SERVER_UNCATEGORIZED = {
    SERVER_PRE_ABORTED, SERVER_TABLET_NIL, SERVER_MALFORMED_KEY,
    SERVER_BAD_GROUP_ID, SERVER_CTX_CANCELLED,
  };

  // --- Reason categorization (the three server-reported categories) ---

  @Test
  public void testConflictReason() {
    TxnConflictException ex = conflictExceptionFor(SERVER_CONFLICT);
    assertEquals(ex.getReason(), AbortReason.CONFLICT);
    assertTrue(ex.isRetryable());
  }

  @Test
  public void testPredicateMoveReason() {
    TxnConflictException ex = conflictExceptionFor(SERVER_MOVE_IN_FLIGHT);
    assertEquals(ex.getReason(), AbortReason.PREDICATE_MOVE);
    assertTrue(ex.isRetryable());
  }

  /**
   * The completed-move message contains a colon of its own ("group: 1"). Only the first colon
   * delimits the category, so this must still parse as PREDICATE_MOVE rather than being confused by
   * the second one.
   */
  @Test
  public void testPredicateMoveCompletedReasonWithEmbeddedColon() {
    TxnConflictException ex = conflictExceptionFor(SERVER_MOVE_COMPLETED);
    assertEquals(ex.getReason(), AbortReason.PREDICATE_MOVE);
  }

  @Test
  public void testStaleStartTsReason() {
    TxnConflictException ex = conflictExceptionFor(SERVER_STALE_STARTTS);
    assertEquals(ex.getReason(), AbortReason.STALE_STARTTS);
    assertTrue(ex.isRetryable());
  }

  /**
   * The conflict detail also contains its own colon ("cannot be identified: it may be"). Same
   * requirement as the completed-move case: the category comes from the first colon only.
   */
  @Test
  public void testConflictReasonWithEmbeddedColon() {
    assertTrue(
        SERVER_CONFLICT.indexOf(':') != SERVER_CONFLICT.lastIndexOf(':'),
        "fixture should contain more than one colon, otherwise this test proves nothing");
    assertEquals(conflictExceptionFor(SERVER_CONFLICT).getReason(), AbortReason.CONFLICT);
  }

  // --- Full message preserved alongside the parsed reason (backward compatibility) ---

  @Test
  public void testFullMessageIsPreserved() {
    TxnConflictException ex = conflictExceptionFor(SERVER_CONFLICT);
    // getMessage() still exposes the complete human-readable description, including the detail
    // explaining which kinds of key could have collided.
    assertTrue(ex.getMessage().contains(SERVER_CONFLICT));
    assertEquals(ex.getStatus().getDescription(), SERVER_CONFLICT);
  }

  // --- Graceful degradation against an older server (no reason prefix) ---

  @Test
  public void testLegacyMessageDegradesToUnknown() {
    // Pre-feature servers emit the bare static string with no category prefix.
    TxnConflictException ex = conflictExceptionFor(LEGACY_SENTENCE);
    assertEquals(ex.getReason(), AbortReason.UNKNOWN);
    assertTrue(ex.isRetryable());
  }

  @Test
  public void testUnrecognizedPrefixDegradesToUnknown() {
    TxnConflictException ex = conflictExceptionFor("something-else: not a known category");
    assertEquals(ex.getReason(), AbortReason.UNKNOWN);
  }

  /**
   * A current server also sends aborts with no category, for causes no published category fits. It
   * still explains what happened in the description — only the machine-readable code is absent —
   * and the client must report UNKNOWN rather than misreading the detail as a category. These are
   * the real messages, not invented ones.
   */
  @Test
  public void testUncategorizedServerCausesDegradeToUnknown() {
    for (String desc : SERVER_UNCATEGORIZED) {
      TxnConflictException ex = conflictExceptionFor(desc);
      assertEquals(
          ex.getReason(),
          AbortReason.UNKNOWN,
          "uncategorized server message should not parse as a category: " + desc);
      assertEquals(
          ex.getStatus().getDescription(), desc, "the explanation must survive intact: " + desc);
    }
  }

  /**
   * Every uncategorized abort opens with the same sentence a pre-feature server sent for every
   * abort, and the malformed-group-id message carries a colon of its own. Neither may be mistaken
   * for a category: a false CONFLICT here would tell a caller to retry something that cannot
   * succeed.
   */
  @Test
  public void testUncategorizedLookalikesAreNotMisparsed() {
    for (String desc : SERVER_UNCATEGORIZED) {
      assertTrue(
          desc.startsWith(LEGACY_SENTENCE + ". "),
          "fixture should start with the legacy sentence, otherwise this test proves nothing: "
              + desc);
      assertEquals(conflictExceptionFor(desc).getReason(), AbortReason.UNKNOWN, desc);
    }

    assertTrue(SERVER_BAD_GROUP_ID.contains(":"), "fixture should contain a colon");
    assertEquals(conflictExceptionFor(SERVER_BAD_GROUP_ID).getReason(), AbortReason.UNKNOWN);
  }

  /**
   * The compatibility contract of the wire format: whatever the category, the message still
   * contains the sentence older servers sent, so code that recognizes an abort by its text (rather
   * than by the ABORTED status code) keeps recognizing it.
   */
  @Test
  public void testEveryServerMessageKeepsTheLegacySentence() {
    for (String desc : SERVER_CATEGORIZED) {
      String afterCategory = desc.substring(desc.indexOf(':') + 1).trim();
      assertTrue(
          afterCategory.startsWith(LEGACY_SENTENCE + ". "),
          "categorized message should carry the legacy sentence right after the category: " + desc);
      assertTrue(conflictExceptionFor(desc).getMessage().contains(LEGACY_SENTENCE), desc);
    }
    for (String desc : SERVER_UNCATEGORIZED) {
      assertTrue(conflictExceptionFor(desc).getMessage().contains(LEGACY_SENTENCE), desc);
    }
  }

  @Test
  public void testNullDescriptionIsUnknown() {
    DgraphException ex = Exceptions.translate(Status.ABORTED.asRuntimeException());
    assertTrue(ex instanceof TxnConflictException);
    assertEquals(((TxnConflictException) ex).getReason(), AbortReason.UNKNOWN);
  }

  // --- Parsing robustness ---

  @Test
  public void testReasonIsCaseInsensitiveAndTrimmed() {
    assertEquals(conflictExceptionFor("CONFLICT: x").getReason(), AbortReason.CONFLICT);
    assertEquals(conflictExceptionFor("  predicate-move : y").getReason(), AbortReason.PREDICATE_MOVE);
  }

  @Test
  public void testReasonWithoutDetailStillParses() {
    // A bare code with no ": detail" suffix should still categorize.
    assertEquals(conflictExceptionFor("conflict").getReason(), AbortReason.CONFLICT);
  }

  // --- The constructor used elsewhere in the client still works ---

  @Test
  public void testStringConstructorReason() {
    TxnConflictException ex = new TxnConflictException("conflict: manual");
    assertEquals(ex.getReason(), AbortReason.CONFLICT);
    assertTrue(ex.isRetryable());
  }

  @Test
  public void testFailedPreconditionAlsoCarriesReason() {
    // FAILED_PRECONDITION also maps to TxnConflictException; reason parsing applies there too.
    DgraphException ex =
        Exceptions.translate(
            Status.Code.FAILED_PRECONDITION
                .toStatus()
                .withDescription("conflict: Transaction conflict")
                .asRuntimeException());
    assertTrue(ex instanceof TxnConflictException);
    assertEquals(((TxnConflictException) ex).getReason(), AbortReason.CONFLICT);
  }

  // --- The category as an error detail ---

  /** The error detail a server with structured abort reasons attaches. */
  private static ErrorInfo category(String reason) {
    return ErrorInfo.newBuilder()
        .setReason(reason)
        .setDomain(TxnConflictException.ABORT_ERROR_INFO_DOMAIN)
        .build();
  }

  private static ErrorInfo otherDomain(String reason) {
    return ErrorInfo.newBuilder().setReason(reason).setDomain("example.com").build();
  }

  /**
   * An ABORTED error as it arrives from a server that sent these details: gRPC carries them in the
   * trailers, which is where the client reads them from.
   */
  private static StatusRuntimeException abortedWithDetails(String description, Message... details) {
    com.google.rpc.Status.Builder statusProtoBuilder =
        com.google.rpc.Status.newBuilder()
            .setCode(Status.Code.ABORTED.value())
            .setMessage(description);
    for (Message detailMessage : details) {
      statusProtoBuilder.addDetails(Any.pack(detailMessage));
    }
    return StatusProto.toStatusRuntimeException(statusProtoBuilder.build());
  }

  @DataProvider(name = "details")
  public Object[][] details() {
    return new Object[][] {
      // name, description, details, expected reason
      {"conflict", SERVER_CONFLICT, new Message[] {category("conflict")}, AbortReason.CONFLICT},
      {
        "predicate move",
        SERVER_MOVE_IN_FLIGHT,
        new Message[] {category("predicate-move")},
        AbortReason.PREDICATE_MOVE
      },
      {
        "stale start ts",
        SERVER_STALE_STARTTS,
        new Message[] {category("stale-startts")},
        AbortReason.STALE_STARTTS
      },
      {
        "message without a prefix",
        LEGACY_SENTENCE + ". Reworded by a later server",
        new Message[] {category("stale-startts")},
        AbortReason.STALE_STARTTS
      },
      {
        "message with another prefix",
        "predicate-move: " + LEGACY_SENTENCE,
        new Message[] {category("conflict")},
        AbortReason.CONFLICT
      },
      // Neither the detail nor the prefix names a category this client knows.
      {
        "category this client does not know",
        "predicate-unavailable: " + LEGACY_SENTENCE,
        new Message[] {category("predicate-unavailable")},
        AbortReason.UNKNOWN
      },
      // A detail whose reason this client does not recognize: the prefix on the message decides.
      {
        "reason in a spelling this client does not know, known prefix",
        SERVER_CONFLICT,
        new Message[] {category("CONFLICT")},
        AbortReason.CONFLICT
      },
      {
        "unrecognized reason before a recognized one",
        "conflict: " + LEGACY_SENTENCE,
        new Message[] {category("LATER_SPELLING"), category("stale-startts")},
        AbortReason.STALE_STARTTS
      },
      {
        "detail from another domain is ignored",
        "predicate-move: " + LEGACY_SENTENCE,
        new Message[] {otherDomain("conflict")},
        AbortReason.PREDICATE_MOVE
      },
      {
        "detail after details of other kinds",
        LEGACY_SENTENCE,
        new Message[] {
          RetryInfo.getDefaultInstance(), otherDomain("QUOTA"), category("conflict")
        },
        AbortReason.CONFLICT
      },
      {
        "details of other kinds only",
        SERVER_STALE_STARTTS,
        new Message[] {RetryInfo.getDefaultInstance()},
        AbortReason.STALE_STARTTS
      },
      {"uncategorized, no detail", SERVER_TABLET_NIL, new Message[] {}, AbortReason.UNKNOWN},
    };
  }

  @Test(dataProvider = "details")
  public void testReasonFromErrorDetail(
      String caseName, String description, Message[] details, AbortReason expectedReason) {
    DgraphException dgraphException =
        Exceptions.translate(abortedWithDetails(description, details));
    assertTrue(dgraphException instanceof TxnConflictException, caseName);
    TxnConflictException txnConflictException = (TxnConflictException) dgraphException;
    assertEquals(txnConflictException.getReason(), expectedReason, caseName);
    // The message is the server's, unchanged, whichever place the reason came from.
    assertTrue(txnConflictException.getMessage().contains(description), caseName);
    assertTrue(txnConflictException.isRetryable(), caseName);
  }

  /** An Any that claims to be an ErrorInfo and is not one. */
  private static final Any UNREADABLE_ERROR_INFO =
      Any.newBuilder()
          .setTypeUrl("type.googleapis.com/google.rpc.ErrorInfo")
          .setValue(ByteString.copyFrom(new byte[] {(byte) 0xff, (byte) 0xff, (byte) 0xff}))
          .build();

  @Test
  public void testUnreadableErrorInfoFallsBackToThePrefix() {
    com.google.rpc.Status statusProto =
        com.google.rpc.Status.newBuilder()
            .setCode(Status.Code.ABORTED.value())
            .setMessage(SERVER_STALE_STARTTS)
            .addDetails(UNREADABLE_ERROR_INFO)
            .build();
    DgraphException dgraphException =
        Exceptions.translate(StatusProto.toStatusRuntimeException(statusProto));
    TxnConflictException txnConflictException = (TxnConflictException) dgraphException;
    assertEquals(txnConflictException.getReason(), AbortReason.STALE_STARTTS);
  }

  /** One unreadable detail must not hide a readable one after it. */
  @Test
  public void testUnreadableErrorInfoBeforeAReadableOne() {
    com.google.rpc.Status statusProto =
        com.google.rpc.Status.newBuilder()
            .setCode(Status.Code.ABORTED.value())
            .setMessage("predicate-move: " + LEGACY_SENTENCE)
            .addDetails(UNREADABLE_ERROR_INFO)
            .addDetails(Any.pack(category("conflict")))
            .build();
    DgraphException dgraphException =
        Exceptions.translate(StatusProto.toStatusRuntimeException(statusProto));
    TxnConflictException txnConflictException = (TxnConflictException) dgraphException;
    assertEquals(txnConflictException.getReason(), AbortReason.CONFLICT);
  }

  /** The trailer gRPC carries the details of a status in. */
  private static final Metadata.Key<byte[]> STATUS_DETAILS =
      Metadata.Key.of("grpc-status-details-bin", Metadata.BINARY_BYTE_MARSHALLER);

  private static TxnConflictException abortedWithRawDetails(
      String description, byte[] statusDetailsBytes) {
    Metadata trailers = new Metadata();
    trailers.put(STATUS_DETAILS, statusDetailsBytes);
    DgraphException dgraphException =
        Exceptions.translate(
            Status.ABORTED.withDescription(description).asRuntimeException(trailers));
    assertTrue(dgraphException instanceof TxnConflictException);
    return (TxnConflictException) dgraphException;
  }

  /** Trailer bytes that are not a status at all must not make getReason() throw. */
  @Test
  public void testStatusDetailsThatDoNotDecodeFallBackToThePrefix() {
    byte[] notAStatusProto = new byte[] {(byte) 0xff, (byte) 0xff, (byte) 0xff};
    TxnConflictException txnConflictException =
        abortedWithRawDetails(SERVER_CONFLICT, notAStatusProto);
    assertEquals(txnConflictException.getReason(), AbortReason.CONFLICT);
  }

  /** Details recorded for a different status code are not this abort's details. */
  @Test
  public void testStatusDetailsForAnotherCodeFallBackToThePrefix() {
    com.google.rpc.Status otherCodeStatusProto =
        com.google.rpc.Status.newBuilder()
            .setCode(Status.Code.UNAVAILABLE.value())
            .setMessage("not this call")
            .addDetails(Any.pack(category("stale-startts")))
            .build();
    TxnConflictException txnConflictException =
        abortedWithRawDetails(SERVER_CONFLICT, otherCodeStatusProto.toByteArray());
    assertEquals(txnConflictException.getReason(), AbortReason.CONFLICT);
  }

  /**
   * FAILED_PRECONDITION maps to TxnConflictException too, but the server attaches the detail to
   * ABORTED only, so the description keeps deciding.
   */
  @Test
  public void testFailedPreconditionIgnoresADetail() {
    com.google.rpc.Status statusProto =
        com.google.rpc.Status.newBuilder()
            .setCode(Status.Code.FAILED_PRECONDITION.value())
            .setMessage("conflict: Transaction conflict")
            .addDetails(Any.pack(category("stale-startts")))
            .build();
    DgraphException dgraphException =
        Exceptions.translate(StatusProto.toStatusRuntimeException(statusProto));
    assertTrue(dgraphException instanceof TxnConflictException);
    TxnConflictException txnConflictException = (TxnConflictException) dgraphException;
    assertEquals(txnConflictException.getReason(), AbortReason.CONFLICT);
  }

  // --- The lookup order, as one table ---

  /** What the status carries as details. */
  private enum DetailCase {
    /** No details at all: a server from before the detail, or an abort it did not categorize. */
    NONE,
    /** An ErrorInfo for {@code dgraph.io} whose reason this client names: stale-startts. */
    KNOWN_REASON,
    /** An ErrorInfo for {@code dgraph.io} whose reason is spelled in a way this client is not. */
    UNKNOWN_SPELLING,
    /** An ErrorInfo of another domain, which says nothing about the abort category. */
    OTHER_DOMAIN,
    /** A detail that claims to be an ErrorInfo and cannot be decoded. */
    UNREADABLE
  }

  /** What the status description starts with. */
  private enum PrefixCase {
    /** No category in front: the legacy sentence alone. */
    NONE,
    /** A category this client names: conflict. */
    KNOWN_CATEGORY,
    /** A category this client does not name. */
    UNKNOWN_CATEGORY
  }

  /**
   * Every combination of detail and prefix, and the reason {@code getReason()} must report. The
   * known detail says stale-startts and the known prefix says conflict, so each row shows which of
   * the two was read.
   */
  @DataProvider(name = "lookupOrder")
  public Object[][] lookupOrder() {
    return new Object[][] {
      // Primary: the detail names a reason this client knows. It decides, whatever the prefix.
      {DetailCase.KNOWN_REASON, PrefixCase.NONE, AbortReason.STALE_STARTTS},
      {DetailCase.KNOWN_REASON, PrefixCase.KNOWN_CATEGORY, AbortReason.STALE_STARTTS},
      {DetailCase.KNOWN_REASON, PrefixCase.UNKNOWN_CATEGORY, AbortReason.STALE_STARTTS},

      // Fallback: there is no detail. The prefix decides.
      {DetailCase.NONE, PrefixCase.NONE, AbortReason.UNKNOWN},
      {DetailCase.NONE, PrefixCase.KNOWN_CATEGORY, AbortReason.CONFLICT},
      {DetailCase.NONE, PrefixCase.UNKNOWN_CATEGORY, AbortReason.UNKNOWN},

      // Fallback: the detail names a reason this client does not recognize. The prefix decides.
      {DetailCase.UNKNOWN_SPELLING, PrefixCase.NONE, AbortReason.UNKNOWN},
      {DetailCase.UNKNOWN_SPELLING, PrefixCase.KNOWN_CATEGORY, AbortReason.CONFLICT},
      {DetailCase.UNKNOWN_SPELLING, PrefixCase.UNKNOWN_CATEGORY, AbortReason.UNKNOWN},

      // Fallback: the only detail is not about the abort category. The prefix decides.
      {DetailCase.OTHER_DOMAIN, PrefixCase.NONE, AbortReason.UNKNOWN},
      {DetailCase.OTHER_DOMAIN, PrefixCase.KNOWN_CATEGORY, AbortReason.CONFLICT},
      {DetailCase.OTHER_DOMAIN, PrefixCase.UNKNOWN_CATEGORY, AbortReason.UNKNOWN},

      // Fallback: the only detail cannot be decoded. The prefix decides.
      {DetailCase.UNREADABLE, PrefixCase.NONE, AbortReason.UNKNOWN},
      {DetailCase.UNREADABLE, PrefixCase.KNOWN_CATEGORY, AbortReason.CONFLICT},
      {DetailCase.UNREADABLE, PrefixCase.UNKNOWN_CATEGORY, AbortReason.UNKNOWN},
    };
  }

  @Test(dataProvider = "lookupOrder")
  public void testLookupOrder(
      DetailCase detailCase, PrefixCase prefixCase, AbortReason expectedReason) throws Exception {
    String description;
    switch (prefixCase) {
      case KNOWN_CATEGORY:
        description = "conflict: " + LEGACY_SENTENCE;
        break;
      case UNKNOWN_CATEGORY:
        description = "later-category: " + LEGACY_SENTENCE;
        break;
      default:
        description = LEGACY_SENTENCE;
        break;
    }

    com.google.rpc.Status.Builder statusProtoBuilder =
        com.google.rpc.Status.newBuilder()
            .setCode(Status.Code.ABORTED.value())
            .setMessage(description);
    switch (detailCase) {
      case KNOWN_REASON:
        statusProtoBuilder.addDetails(Any.pack(category("stale-startts")));
        break;
      case UNKNOWN_SPELLING:
        statusProtoBuilder.addDetails(Any.pack(category("STALE_STARTTS")));
        break;
      case OTHER_DOMAIN:
        statusProtoBuilder.addDetails(Any.pack(otherDomain("stale-startts")));
        break;
      case UNREADABLE:
        statusProtoBuilder.addDetails(UNREADABLE_ERROR_INFO);
        break;
      default:
        break;
    }

    DgraphException dgraphException =
        Exceptions.translate(StatusProto.toStatusRuntimeException(statusProtoBuilder.build()));
    TxnConflictException txnConflictException = (TxnConflictException) dgraphException;
    assertEquals(
        txnConflictException.getReason(),
        expectedReason,
        detailCase + " detail with " + prefixCase + " prefix");
  }

  // --- The category strings are the server's ---

  /**
   * Checks this client's category strings against the server's. {@code abort_reasons.json} is a
   * copy of {@code x/abort_reasons.json} in dgraph-io/dgraph, which the server generates from its
   * category table. Do not edit the copy: replace it with the server's file. This test then fails
   * until every category in the file maps to its own {@link AbortReason}, and the other way round.
   *
   * <p>The copy is refreshed by hand, so this test cannot notice that the server's file has moved
   * on. A later upgrade is expected to close that gap: dgraph-io/dgraph#9867 moves the reason onto
   * TxnContext in api.proto, and if it is an enum there, these values come from generated code.
   */
  @Test
  public void testAbortReasonsMatchTheServerTable() throws Exception {
    JsonObject categoryTable;
    try (InputStream inputStream =
        AbortReasonTest.class.getResourceAsStream("/abort_reasons.json")) {
      assertNotNull(inputStream, "abort_reasons.json is missing from the test resources");
      try (Reader reader = new InputStreamReader(inputStream, StandardCharsets.UTF_8)) {
        categoryTable = JsonParser.parseReader(reader).getAsJsonObject();
      }
    }

    JsonArray categoryRows = categoryTable.getAsJsonArray("categories");
    assertTrue(categoryRows.size() > 0);
    Set<String> categoryNames = new HashSet<>();
    Set<AbortReason> mappedReasons = EnumSet.noneOf(AbortReason.class);
    for (JsonElement categoryRow : categoryRows) {
      String categoryName = categoryRow.getAsJsonObject().get("category").getAsString();
      assertTrue(categoryNames.add(categoryName), categoryName + " is in the file twice");

      // A category in the file is one this client names, in both places it reads it from.
      AbortReason abortReason = TxnConflictException.toAbortReason(categoryName);
      assertNotEquals(abortReason, AbortReason.UNKNOWN, categoryName + " has no AbortReason");
      assertTrue(
          mappedReasons.add(abortReason),
          categoryName + " shares an AbortReason with another category");
      assertEquals(
          conflictExceptionFor(categoryName + ": detail").getReason(), abortReason, categoryName);
    }

    String unknownCategory =
        categoryTable.getAsJsonObject("unknown").get("category").getAsString();
    assertFalse(categoryNames.contains(unknownCategory));
    assertEquals(TxnConflictException.toAbortReason(unknownCategory), AbortReason.UNKNOWN);

    // Every AbortReason other than UNKNOWN is a category in the file.
    mappedReasons.add(AbortReason.UNKNOWN);
    assertEquals(mappedReasons, EnumSet.allOf(AbortReason.class));

    String errorInfoDomain = categoryTable.get("domain").getAsString();
    assertEquals(errorInfoDomain, TxnConflictException.ABORT_ERROR_INFO_DOMAIN);
  }
}
