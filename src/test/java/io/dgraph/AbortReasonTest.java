/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package io.dgraph;

import static org.testng.Assert.*;

import io.dgraph.TxnConflictException.AbortReason;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.testng.annotations.Test;

/**
 * Unit tests for surfacing the transaction-abort reason to the client. The Dgraph server frames
 * every abort as {@code "<code>: Transaction has been aborted. Please retry. <detail>"} on the gRPC
 * ABORTED status, and drops the {@code "<code>: "} prefix when no published category fits. These
 * tests verify that {@link TxnConflictException#getReason()} parses the prefix, that the mapping
 * from a raw gRPC error goes through {@link Exceptions#translate}, and that behavior degrades
 * gracefully against a server that reports no reason.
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
}
