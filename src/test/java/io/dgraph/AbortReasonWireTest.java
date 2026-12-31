/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package io.dgraph;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.rpc.ErrorInfo;
import io.dgraph.DgraphProto.Mutation;
import io.dgraph.DgraphProto.Request;
import io.dgraph.DgraphProto.Response;
import io.dgraph.DgraphProto.TxnContext;
import io.dgraph.TxnConflictException.AbortReason;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Sends an abort across a real gRPC connection and checks the reason the client reports. Runs
 * against an in-process fake Dgraph, so it needs no cluster.
 *
 * <p>{@link AbortReasonTest} builds its errors by hand. This class proves the part those tests
 * assume: that the {@code ErrorInfo} detail a server attaches to an abort survives the trip, in
 * the trailers of the call, through the client's own request path, and reaches {@link
 * TxnConflictException#getReason()}.
 *
 * <p>In the detail tests the fake server aborts with a description that has <em>no</em> category
 * prefix. A reason that comes back can therefore only have been read from the detail.
 */
public class AbortReasonWireTest {

  private static final long TIMEOUT_SECONDS = 10;
  private static final String LEGACY_SENTENCE = "Transaction has been aborted. Please retry";

  /** What a later server might send: the detail, and a description without the category prefix. */
  private static final String DESCRIPTION_WITHOUT_PREFIX =
      LEGACY_SENTENCE + ". Reworded by a later server";

  /** What a server from before the detail sends: the category prefix, and no detail. */
  private static final String DESCRIPTION_WITH_PREFIX =
      "conflict: " + LEGACY_SENTENCE + ". Another transaction committed to one of the same keys";

  private static final Mutation SET_NAME =
      Mutation.newBuilder().setSetJson(ByteString.copyFromUtf8("{\"name\": \"a\"}")).build();
  private static final Mutation SET_NAME_COMMIT_NOW =
      Mutation.newBuilder(SET_NAME).setCommitNow(true).build();

  private AbortingDgraph abortingDgraph;
  private Server server;
  private ManagedChannel channel;

  @BeforeMethod
  public void setUp() throws Exception {
    abortingDgraph = new AbortingDgraph();
    server = ServerBuilder.forPort(0).addService(abortingDgraph).build().start();
    channel =
        ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
  }

  @AfterMethod(alwaysRun = true)
  public void tearDown() throws Exception {
    channel.shutdownNow();
    server.shutdownNow();
    channel.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    server.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS);
  }

  // --- The detail travels in the trailers and is read by the client ---

  @Test
  public void commitReportsTheReasonFromTheDetail() {
    DgraphClient dgraphClient = new DgraphClient(DgraphGrpc.newStub(channel));
    Transaction transaction = dgraphClient.newTransaction();
    transaction.mutate(SET_NAME);
    try {
      transaction.commit();
      fail("the fake server aborts every commit");
    } catch (TxnConflictException txnConflictException) {
      assertReasonCameFromTheDetail(txnConflictException);
    }
  }

  @Test
  public void commitNowReportsTheReasonFromTheDetail() {
    DgraphClient dgraphClient = new DgraphClient(DgraphGrpc.newStub(channel));
    Transaction transaction = dgraphClient.newTransaction();
    try {
      transaction.mutate(SET_NAME_COMMIT_NOW);
      fail("the fake server aborts every commit");
    } catch (TxnConflictException txnConflictException) {
      assertReasonCameFromTheDetail(txnConflictException);
    }
  }

  @Test
  public void asyncCommitReportsTheReasonFromTheDetail() throws Exception {
    DgraphAsyncClient dgraphAsyncClient = new DgraphAsyncClient(DgraphGrpc.newStub(channel));
    AsyncTransaction asyncTransaction = dgraphAsyncClient.newTransaction();
    asyncTransaction.mutate(SET_NAME).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    try {
      asyncTransaction.commit().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      fail("the fake server aborts every commit");
    } catch (ExecutionException executionException) {
      assertReasonCameFromTheDetail(asTxnConflictException(executionException));
    }
  }

  @Test
  public void asyncCommitNowReportsTheReasonFromTheDetail() throws Exception {
    DgraphAsyncClient dgraphAsyncClient = new DgraphAsyncClient(DgraphGrpc.newStub(channel));
    AsyncTransaction asyncTransaction = dgraphAsyncClient.newTransaction();
    try {
      asyncTransaction.mutate(SET_NAME_COMMIT_NOW).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      fail("the fake server aborts every commit");
    } catch (ExecutionException executionException) {
      assertReasonCameFromTheDetail(asTxnConflictException(executionException));
    }
  }

  // --- A server from before the detail: the prefix is the fallback ---

  @Test
  public void commitAgainstAServerWithoutTheDetailFallsBackToThePrefix() {
    abortingDgraph.sendErrorInfo = false;
    DgraphClient dgraphClient = new DgraphClient(DgraphGrpc.newStub(channel));
    Transaction transaction = dgraphClient.newTransaction();
    transaction.mutate(SET_NAME);
    try {
      transaction.commit();
      fail("the fake server aborts every commit");
    } catch (TxnConflictException txnConflictException) {
      assertEquals(txnConflictException.getReason(), AbortReason.CONFLICT);
      assertTrue(txnConflictException.getMessage().contains(DESCRIPTION_WITH_PREFIX));
    }
  }

  // --- helpers ---

  private static void assertReasonCameFromTheDetail(TxnConflictException txnConflictException) {
    assertEquals(
        txnConflictException.getReason(),
        AbortReason.STALE_STARTTS,
        "the description has no prefix, so only the detail can name the reason");
    assertTrue(
        txnConflictException.getMessage().contains(DESCRIPTION_WITHOUT_PREFIX),
        "the server's message must arrive unchanged; got: " + txnConflictException.getMessage());
    assertTrue(txnConflictException.isRetryable());
  }

  private static TxnConflictException asTxnConflictException(
      ExecutionException executionException) {
    Throwable cause = executionException.getCause();
    assertTrue(
        cause instanceof TxnConflictException,
        "an abort must surface as TxnConflictException, got " + cause);
    return (TxnConflictException) cause;
  }

  /**
   * A fake Dgraph that accepts a mutation and aborts its commit, on both commit paths, the way a
   * real server does: an ABORTED status with the category in an {@code ErrorInfo} detail.
   */
  private static final class AbortingDgraph extends DgraphGrpc.DgraphImplBase {

    /** Set to false to behave like a server from before the detail. */
    volatile boolean sendErrorInfo = true;

    @Override
    public void query(Request request, StreamObserver<Response> responseObserver) {
      if (request.getCommitNow()) {
        responseObserver.onError(this.abort());
        return;
      }
      TxnContext txnContext = TxnContext.newBuilder().setStartTs(1).build();
      responseObserver.onNext(Response.newBuilder().setTxn(txnContext).build());
      responseObserver.onCompleted();
    }

    @Override
    public void commitOrAbort(TxnContext request, StreamObserver<TxnContext> responseObserver) {
      if (request.getAborted()) {
        // A discard. The server accepts it.
        responseObserver.onNext(request);
        responseObserver.onCompleted();
        return;
      }
      responseObserver.onError(this.abort());
    }

    private StatusRuntimeException abort() {
      if (!this.sendErrorInfo) {
        return Status.ABORTED.withDescription(DESCRIPTION_WITH_PREFIX).asRuntimeException();
      }
      ErrorInfo errorInfo =
          ErrorInfo.newBuilder()
              .setReason("stale-startts")
              .setDomain(TxnConflictException.ABORT_ERROR_INFO_DOMAIN)
              .build();
      com.google.rpc.Status statusProto =
          com.google.rpc.Status.newBuilder()
              .setCode(Status.Code.ABORTED.value())
              .setMessage(DESCRIPTION_WITHOUT_PREFIX)
              .addDetails(Any.pack(errorInfo))
              .build();
      return StatusProto.toStatusRuntimeException(statusProto);
    }
  }
}
