/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package io.dgraph;

import static org.testng.Assert.*;

import com.google.gson.Gson;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.rpc.ErrorInfo;
import io.dgraph.DgraphProto.Mutation;
import io.dgraph.DgraphProto.Operation;
import io.dgraph.DgraphProto.Response;
import io.dgraph.TxnConflictException.AbortReason;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.protobuf.StatusProto;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Live cross-language end-to-end proof for the transaction-abort reason. Unlike {@link
 * AbortReasonTest}, which feeds synthetic gRPC statuses into the parser, this test drives a real
 * (locally patched) Dgraph server and asserts that each abort category propagates all the way to
 * {@link TxnConflictException#getReason()}. This closes the loop the unit tests cannot — proving the
 * server actually emits the categorized reason on the wire and the client parses it.
 *
 * <p>This class is opt-in. It runs {@code DropAll} and, for the stale-startts case, restarts Zero,
 * so it must only ever touch a cluster dedicated to it ({@code docker-compose.abort-reason.yml}),
 * never the shared ACL-enabled integration cluster the rest of the suite uses on the same default
 * port. Without the opt-in flag every test here is skipped, which is what happens in the default
 * {@code ./gradlew build}.
 *
 * <p>Configuration (system properties or environment variables):
 *
 * <ul>
 *   <li>{@code dgraph.test.abortReasonLive} / {@code TEST_ABORT_REASON_LIVE} — set to {@code true}
 *       to run this class at all
 *   <li>{@code dgraph.test.host} / {@code TEST_HOSTNAME} — alpha host (default {@code localhost})
 *   <li>{@code dgraph.test.port} / {@code TEST_GRPC_PORT} — alpha gRPC port (default {@code 9180})
 *   <li>{@code dgraph.test.zeroHttp} / {@code TEST_ZERO_HTTP} — zero HTTP admin (e.g. {@code
 *       localhost:6180}); enables the predicate-move test (needs a multi-group cluster)
 *   <li>{@code dgraph.test.zeroRestartCmd} / {@code TEST_ZERO_RESTART_CMD} — shell command that
 *       restarts Zero; enables the stale-startts test
 *   <li>{@code dgraph.test.expectAbortDetail} / {@code TEST_EXPECT_ABORT_DETAIL} — set to {@code
 *       true} when the server is known to send the category as an {@code ErrorInfo} detail; an
 *       abort without one is then a failure
 * </ul>
 *
 * <p>Whenever the server sends the detail, each test also checks that it names the same category
 * as {@link TxnConflictException#getReason()}. A server from before the detail sends none, and the
 * check is then skipped unless {@code expectAbortDetail} is set.
 *
 * Tests whose infrastructure is not configured are skipped (not failed). Once opted in, a cluster
 * that cannot be reached or rejects the setup is a failure, not a skip. Run explicitly with {@code
 * --tests io.dgraph.AbortReasonLiveTest}.
 */
public class AbortReasonLiveTest {
  // The sentence every abort message carries, with or without a category in front of it.
  private static final String LEGACY_SENTENCE = "Transaction has been aborted. Please retry";

  private static final boolean ENABLED =
      Boolean.parseBoolean(conf("dgraph.test.abortReasonLive", "TEST_ABORT_REASON_LIVE", "false"));
  private static final String HOST = conf("dgraph.test.host", "TEST_HOSTNAME", "localhost");
  private static final int PORT =
      Integer.parseInt(conf("dgraph.test.port", "TEST_GRPC_PORT", "9180"));
  private static final String ZERO_HTTP = conf("dgraph.test.zeroHttp", "TEST_ZERO_HTTP", null);
  private static final String ZERO_RESTART_CMD =
      conf("dgraph.test.zeroRestartCmd", "TEST_ZERO_RESTART_CMD", null);
  private static final boolean EXPECT_ABORT_DETAIL =
      Boolean.parseBoolean(
          conf("dgraph.test.expectAbortDetail", "TEST_EXPECT_ABORT_DETAIL", "false"));

  private static ManagedChannel channel;
  private static DgraphClient client;

  private static String conf(String prop, String env, String dflt) {
    String v = System.getProperty(prop);
    if (v == null || v.isEmpty()) {
      v = System.getenv(env);
    }
    return (v == null || v.isEmpty()) ? dflt : v;
  }

  @BeforeClass
  public static void before() {
    // Checked before a channel is even opened: the default host and port are those of the shared
    // integration cluster, and the DropAll below must never reach it by accident.
    if (!ENABLED) {
      throw new SkipException(
          "set dgraph.test.abortReasonLive / TEST_ABORT_REASON_LIVE to true to run against a"
              + " dedicated cluster (docker-compose.abort-reason.yml); this class runs DropAll");
    }
    channel = ManagedChannelBuilder.forAddress(HOST, PORT).usePlaintext().build();
    client = new DgraphClient(DgraphGrpc.newStub(channel));
    client.alter(Operation.newBuilder().setDropAll(true).build());
  }

  @AfterClass
  public static void after() throws InterruptedException {
    if (channel != null) {
      channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  public void liveConflictReportsConflictReason() {
    // txn1 creates a node with a name.
    Transaction txn1 = client.newTransaction();
    Mutation mu1 =
        Mutation.newBuilder().setSetJson(ByteString.copyFromUtf8("{\"name\": \"Manish\"}")).build();
    Response assigned = txn1.mutate(mu1);
    assertEquals(assigned.getUidsMap().size(), 1, "expected exactly one assigned uid");
    String uid = assigned.getUidsMap().values().iterator().next();

    // txn2 writes the same predicate on the same uid -> conflicts.
    Transaction txn2 = client.newTransaction();
    Mutation mu2 =
        Mutation.newBuilder()
            .setSetJson(ByteString.copyFromUtf8("{\"uid\": \"" + uid + "\", \"name\": \"Manish\"}"))
            .build();
    txn2.mutate(mu2);

    // First commit wins; its commitTs is now greater than txn2's startTs.
    txn1.commit();

    // Second commit must abort with the CONFLICT category, still retryable, with the
    // full "conflict: ..." server message preserved.
    try {
      txn2.commit();
      fail("expected the conflicting second commit to throw TxnConflictException");
    } catch (TxnConflictException e) {
      assertEquals(
          e.getReason(),
          AbortReason.CONFLICT,
          "server-reported reason should parse to CONFLICT; full message: " + e.getMessage());
      assertTrue(e.isRetryable(), "conflict aborts are retryable");
      assertTrue(
          e.getMessage().contains("conflict: " + LEGACY_SENTENCE),
          "full categorized server message should be preserved; got: " + e.getMessage());
      assertErrorInfoAgrees(e, "conflict");
    }
  }

  /**
   * A transaction's start timestamp becomes "stale" when it falls below the oldest timestamp Zero
   * can still validate against (its startTxnTs floor). Zero raises that floor on a leader change,
   * and also when it trims its conflict map at a snapshot — the second is not a leader change at
   * all, which is why the server message names both causes.
   *
   * <p>A leader change is simply the one that can be forced deterministically: open a transaction,
   * then restart Zero (via the configured command). On restart Zero renews its lease and advances
   * startTxnTs past every previously-leased start timestamp, so committing the now-old transaction
   * aborts with STALE_STARTTS.
   */
  @Test
  public void liveStaleStartTsReportsStaleReason() throws Exception {
    if (ZERO_RESTART_CMD == null) {
      throw new SkipException(
          "set dgraph.test.zeroRestartCmd / TEST_ZERO_RESTART_CMD to restart Zero");
    }

    // Open a transaction so it gets a start ts that the restart will invalidate.
    Transaction txn = client.newTransaction();
    txn.mutate(
        Mutation.newBuilder().setSetJson(ByteString.copyFromUtf8("{\"name\": \"Manish\"}")).build());

    // Restart Zero. Lease renewal, hence the startTxnTs bump, runs when it becomes leader again.
    runShell(ZERO_RESTART_CMD);

    // Zero having a leader again is not enough: until the Alpha's own membership view catches up
    // it has no Zero connection, and a commit fails with a transport error rather than an abort.
    // A transaction commits only once, so the stale one cannot be retried; wait instead until a
    // fresh transaction commits, which proves the Alpha can reach Zero again.
    awaitCommitsWork();

    try {
      txn.commit();
      fail("expected the stale commit to throw TxnConflictException");
    } catch (TxnConflictException e) {
      assertEquals(
          e.getReason(),
          AbortReason.STALE_STARTTS,
          "server-reported reason should parse to STALE_STARTTS; full message: " + e.getMessage());
      assertTrue(
          e.getMessage().contains("stale-startts: " + LEGACY_SENTENCE),
          "full categorized server message should be preserved; got: " + e.getMessage());
      assertErrorInfoAgrees(e, "stale-startts");
    }
  }

  /**
   * Moving a predicate's tablet to another group rejects commits that mutated it on the old group.
   * We mutate "name" while its tablet is on the source group, move the tablet, then commit: the
   * commit's predicate keys reference the old group, so Zero's checkPreds rejects it with the
   * PREDICATE_MOVE category.
   */
  @Test
  public void livePredicateMoveReportsPredicateMoveReason() throws Exception {
    if (ZERO_HTTP == null) {
      throw new SkipException(
          "set dgraph.test.zeroHttp / TEST_ZERO_HTTP and run a multi-group cluster");
    }

    client.alter(Operation.newBuilder().setSchema("name: string @index(exact) .").build());

    // Seed so the "name" tablet exists and settles on some group.
    Transaction seed = client.newTransaction();
    seed.mutate(
        Mutation.newBuilder().setSetJson(ByteString.copyFromUtf8("{\"name\": \"seed\"}")).build());
    seed.commit();
    Thread.sleep(1000);

    String src = groupOf("name");
    if (src == null || groupCount() < 2) {
      throw new SkipException("need a multi-group cluster serving predicate 'name'");
    }
    String dst = src.equals("1") ? "2" : "1";

    // Mutate "name" while it is on `src` (the txn's predicate keys reference `src`), don't commit.
    Transaction txn = client.newTransaction();
    txn.mutate(
        Mutation.newBuilder().setSetJson(ByteString.copyFromUtf8("{\"name\": \"Manish\"}")).build());

    // Move the tablet and wait for the move to complete.
    httpGet("http://" + ZERO_HTTP + "/moveTablet?tablet=name&group=" + dst);
    long deadline = System.currentTimeMillis() + 60_000;
    while (System.currentTimeMillis() < deadline && !dst.equals(groupOf("name"))) {
      Thread.sleep(1000);
    }
    assertEquals(groupOf("name"), dst, "tablet move did not complete");

    try {
      txn.commit();
      fail("expected the post-move commit to throw TxnConflictException");
    } catch (TxnConflictException e) {
      assertEquals(
          e.getReason(),
          AbortReason.PREDICATE_MOVE,
          "server-reported reason should parse to PREDICATE_MOVE; full message: " + e.getMessage());
      assertTrue(
          e.getMessage().contains("predicate-move: " + LEGACY_SENTENCE),
          "full categorized server message should be preserved; got: " + e.getMessage());
      assertErrorInfoAgrees(e, "predicate-move");
    }
  }

  // --- helpers ---

  /**
   * Checks the structured reason the server sent against the category the test expects. A server
   * that sends the {@code ErrorInfo} detail must name {@code expectedCategory} in it. A server from
   * before the detail sends none: that passes, unless {@code expectAbortDetail} says this server
   * is known to send it.
   */
  private static void assertErrorInfoAgrees(
      TxnConflictException txnConflictException, String expectedCategory) {
    com.google.rpc.Status statusProto = StatusProto.fromThrowable(txnConflictException);
    for (Any detailAny : statusProto.getDetailsList()) {
      if (!detailAny.is(ErrorInfo.class)) {
        continue;
      }
      ErrorInfo errorInfo;
      try {
        errorInfo = detailAny.unpack(ErrorInfo.class);
      } catch (InvalidProtocolBufferException invalidProtocolBufferException) {
        throw new AssertionError(
            "the server sent an ErrorInfo detail that does not decode",
            invalidProtocolBufferException);
      }
      if (TxnConflictException.ABORT_ERROR_INFO_DOMAIN.equals(errorInfo.getDomain())) {
        assertEquals(
            errorInfo.getReason(),
            expectedCategory,
            "the server's ErrorInfo detail must name the same category as the message prefix");
        return;
      }
    }
    assertFalse(
        EXPECT_ABORT_DETAIL,
        "expectAbortDetail is set, but the server sent no ErrorInfo detail for this abort");
  }

  /**
   * Blocks until a brand-new transaction can mutate and commit, or fails after a minute. Used after
   * restarting Zero, when the Alpha needs a moment to reconnect before it can arbitrate commits.
   */
  private static void awaitCommitsWork() throws InterruptedException {
    long deadline = System.currentTimeMillis() + 60_000;
    RuntimeException last = null;
    long remaining;
    while ((remaining = deadline - System.currentTimeMillis()) > 0) {
      // A stub's deadline is absolute, so the mutate, the commit and the cleanup discard of one
      // attempt share a single budget. An RPC left pending by the restart then fails the attempt
      // instead of hanging the test past the minute.
      DgraphClient probeClient =
          new DgraphClient(
              DgraphGrpc.newStub(channel)
                  .withDeadlineAfter(Math.min(remaining, 10_000), TimeUnit.MILLISECONDS));
      Transaction probe = probeClient.newTransaction();
      try {
        probe.mutate(
            Mutation.newBuilder()
                .setSetJson(ByteString.copyFromUtf8("{\"probe\": \"after-zero-restart\"}"))
                .build());
        probe.commit();
        return;
      } catch (RuntimeException e) {
        last = e;
      } finally {
        try {
          probe.discard();
        } catch (RuntimeException ignored) {
          // Best effort: the server cleans up a transaction it could not be told to discard.
        }
      }
      Thread.sleep(1000);
    }
    throw new AssertionError("cluster did not accept commits within 60s of restarting Zero", last);
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> zeroState() throws Exception {
    String body = httpGet("http://" + ZERO_HTTP + "/state");
    return new Gson().fromJson(body, Map.class);
  }

  /** Returns the group id serving the given predicate (matching the namespaced tablet key). */
  @SuppressWarnings("unchecked")
  private static String groupOf(String pred) throws Exception {
    Map<String, Object> groups = (Map<String, Object>) zeroState().get("groups");
    if (groups == null) {
      return null;
    }
    for (Map.Entry<String, Object> e : groups.entrySet()) {
      Object tabletsObj = ((Map<String, Object>) e.getValue()).get("tablets");
      if (tabletsObj instanceof Map) {
        for (String tablet : ((Map<String, Object>) tabletsObj).keySet()) {
          if (tablet.equals(pred) || tablet.endsWith("-" + pred)) {
            return e.getKey();
          }
        }
      }
    }
    return null;
  }

  @SuppressWarnings("unchecked")
  private static int groupCount() throws Exception {
    Map<String, Object> groups = (Map<String, Object>) zeroState().get("groups");
    return groups == null ? 0 : groups.size();
  }

  private static String httpGet(String urlStr) throws Exception {
    HttpURLConnection conn = (HttpURLConnection) new URL(urlStr).openConnection();
    conn.setRequestMethod("GET");
    try (BufferedReader rd = new BufferedReader(new InputStreamReader(conn.getInputStream()))) {
      StringBuilder sb = new StringBuilder();
      String line;
      while ((line = rd.readLine()) != null) {
        sb.append(line);
      }
      return sb.toString();
    } finally {
      conn.disconnect();
    }
  }

  private static void runShell(String cmd) throws Exception {
    Process p = new ProcessBuilder("bash", "-c", cmd).inheritIO().start();
    if (!p.waitFor(60, TimeUnit.SECONDS)) {
      p.destroyForcibly();
      throw new RuntimeException("zero restart command timed out: " + cmd);
    }
    if (p.exitValue() != 0) {
      throw new RuntimeException("zero restart command failed (" + p.exitValue() + "): " + cmd);
    }
  }
}
