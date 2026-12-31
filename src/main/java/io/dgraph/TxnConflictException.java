/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package io.dgraph;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.rpc.ErrorInfo;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.protobuf.StatusProto;

/**
 * Thrown when a transaction conflicts with another concurrent transaction. This is a retryable error
 * — the operation can be retried with a new transaction.
 */
public class TxnConflictException extends TxnException {
  private static final long serialVersionUID = 1L;

  /**
   * The category of a transaction abort, as reported by the Dgraph server.
   *
   * <ul>
   *   <li>{@link #CONFLICT} — a write-write conflict with another concurrent transaction; retrying
   *       with a fresh transaction is the expected response. The server cannot say <em>which</em>
   *       key collided: conflict keys are one-way fingerprints by the time they are compared, so
   *       the culprit may be the data key written directly, or an index or count key derived from
   *       it. On an {@code @upsert} predicate the uid is excluded from the comparison, so any two
   *       transactions writing the same value conflict.
   *   <li>{@link #PREDICATE_MOVE} — a predicate is being moved between groups and commits on it are
   *       temporarily blocked, or it finished moving while the transaction was open; back off and
   *       retry once the move completes.
   *   <li>{@link #STALE_STARTTS} — the transaction's start timestamp is older than the oldest
   *       timestamp the server can still validate against. That happens on a Zero leader change,
   *       and also when Zero trims its conflict map at a snapshot, which is not a leader change at
   *       all. Retry with a fresh transaction.
   *   <li>{@link #UNKNOWN} — no category was reported. This covers aborts from older servers that
   *       do not categorize at all, and aborts a current server declines to categorize because no
   *       published category fits — for example a transaction already aborted out of band (by a
   *       schema change, the idle-transaction reaper, or a concurrent discard of the same
   *       transaction), or a predicate no group currently serves. The description still explains
   *       what happened; only the machine readable category is absent, so callers degrade
   *       gracefully.
   * </ul>
   *
   * <p>A category this enum does not name degrades to {@link #UNKNOWN}, wherever it was read from.
   * A newer server may therefore introduce categories without breaking this client.
   */
  public enum AbortReason {
    CONFLICT,
    PREDICATE_MOVE,
    STALE_STARTTS,
    UNKNOWN
  }

  public TxnConflictException(String msg) {
    super(Status.ABORTED.withDescription(msg), null);
  }

  TxnConflictException(Status status, Metadata trailers) {
    super(status, trailers);
  }

  /**
   * The domain of the {@code google.rpc.ErrorInfo} detail that carries an abort's category. A
   * detail with any other domain says nothing about the category and is ignored.
   */
  static final String ABORT_ERROR_INFO_DOMAIN = "dgraph.io";

  /**
   * Returns the category of this abort. The server reports it twice on the gRPC status: as the
   * reason of a {@code google.rpc.ErrorInfo} detail, and in front of the status description, as
   * {@code "<code>: Transaction has been aborted. Please retry. <detail>"}.
   *
   * <p>This method looks in two places, in this order:
   *
   * <ol>
   *   <li><b>Primary:</b> the {@code ErrorInfo} detail ({@link #reasonFromErrorInfo()}). Its reason
   *       is the category itself, so nothing is parsed.
   *   <li><b>Fallback:</b> the prefix on the description ({@link #reasonFromDescriptionPrefix()}).
   *       It is used when the status carries no detail, which is the case for a server that
   *       predates the detail and for an abort the server did not categorize, and when the detail
   *       names a reason this client does not recognize.
   * </ol>
   *
   * <p>It returns {@link AbortReason#UNKNOWN} when neither names a known category: against a server
   * that does not report a reason (older versions), for causes a current server leaves
   * uncategorized, and for a category this client does not name. The full human-readable
   * description remains available via {@link #getMessage()}.
   *
   * @return the abort category, or {@link AbortReason#UNKNOWN} if none was reported
   */
  public AbortReason getReason() {
    // Primary: the reason the server names in its ErrorInfo detail.
    AbortReason errorInfoReason = this.reasonFromErrorInfo();
    if (errorInfoReason != AbortReason.UNKNOWN) {
      return errorInfoReason;
    }

    // Fallback: the category prefix on the status description.
    //
    // This is a compatibility feature, not the intended way to read the reason. A future upgrade
    // sends the abort reason across the wire as a typed field (dgraph-io/dgraph#9867), which is a
    // breaking change. This fallback outlives that upgrade for a time, so that a new client still
    // works against a server from before the typed field. It is removed once servers without the
    // typed field are no longer supported. Until then it keeps clients and servers of different
    // versions working together:
    //   - A server older than this client sends no ErrorInfo detail, only the prefix.
    //   - A server newer than this client (servers are often upgraded before clients) may name a
    //     reason in the detail that this client does not recognize, for example a reason spelled
    //     differently. It still sends the prefix, which this client can read.
    // If the prefix names no known category either, the result is UNKNOWN.
    return this.reasonFromDescriptionPrefix();
  }

  /**
   * Primary source of the reason: the server's {@code ErrorInfo} detail.
   *
   * <p>Returns {@link AbortReason#UNKNOWN} when the status carries no such detail, or carries one
   * whose reason this client does not recognize; {@link #getReason()} then falls back to the
   * description. A detail of another domain or another kind is not one, and neither is one that
   * cannot be decoded.
   *
   * <p>Only an {@code ABORTED} status is read for the detail, because that is the only status the
   * server attaches it to. {@code FAILED_PRECONDITION} also maps to this exception, and takes its
   * reason from the description.
   */
  private AbortReason reasonFromErrorInfo() {
    if (this.getStatus().getCode() != Status.Code.ABORTED) {
      return AbortReason.UNKNOWN;
    }

    // gRPC carries the details of a status in the trailers. This parses them out, and gives a
    // status with no details when the trailers hold none.
    com.google.rpc.Status statusProto;
    try {
      statusProto = StatusProto.fromStatusAndTrailers(this.getStatus(), this.getTrailers());
    } catch (IllegalArgumentException ignored) {
      // The trailer is not a status, or is the status of another code.
      return AbortReason.UNKNOWN;
    }

    for (Any detailAny : statusProto.getDetailsList()) {
      if (!detailAny.is(ErrorInfo.class)) {
        continue;
      }
      ErrorInfo errorInfo;
      try {
        errorInfo = detailAny.unpack(ErrorInfo.class);
      } catch (InvalidProtocolBufferException ignored) {
        // Not a readable ErrorInfo. Look at the next detail.
        continue;
      }
      if (!ABORT_ERROR_INFO_DOMAIN.equals(errorInfo.getDomain())) {
        continue;
      }
      AbortReason abortReason = toAbortReason(errorInfo.getReason());
      if (abortReason != AbortReason.UNKNOWN) {
        return abortReason;
      }
    }
    return AbortReason.UNKNOWN;
  }

  /**
   * Fallback source of the reason: the category the server puts in front of the status
   * description, as {@code "<code>: Transaction has been aborted. Please retry. <detail>"}.
   *
   * <p>This is how the reason was read before the {@code ErrorInfo} detail existed, and it is all a
   * server from before the detail sends. Matching is case-insensitive and ignores surrounding
   * whitespace. Returns {@link AbortReason#UNKNOWN} when the description has no known category in
   * front.
   *
   * @deprecated Compatibility path only; do not add callers. It exists for servers that send no
   *     {@code ErrorInfo} detail, or that name a reason in it this client does not recognize. A
   *     future upgrade sends the abort reason across the wire as a typed field
   *     (dgraph-io/dgraph#9867), which is a breaking change. This path is removed once servers
   *     without that field are no longer supported.
   */
  @Deprecated
  private AbortReason reasonFromDescriptionPrefix() {
    String description = this.getStatus().getDescription();
    if (description == null) {
      return AbortReason.UNKNOWN;
    }

    // The category is the text before the first colon. A description with no colon is taken whole.
    String descriptionPrefix = description;
    int colonIndex = description.indexOf(':');
    if (colonIndex >= 0) {
      descriptionPrefix = description.substring(0, colonIndex);
    }
    String category = descriptionPrefix.trim().toLowerCase();
    return toAbortReason(category);
  }

  /**
   * Returns the {@link AbortReason} for a category exactly as the server spells it, or {@link
   * AbortReason#UNKNOWN} for one this client does not name. These are the server's own strings:
   * {@code AbortReasonTest} checks them against {@code abort_reasons.json}, a copy of the file the
   * server generates from its category table.
   */
  static AbortReason toAbortReason(String category) {
    if (category == null) {
      return AbortReason.UNKNOWN;
    }
    switch (category) {
      case "conflict":
        return AbortReason.CONFLICT;
      case "predicate-move":
        return AbortReason.PREDICATE_MOVE;
      case "stale-startts":
        return AbortReason.STALE_STARTTS;
      default:
        return AbortReason.UNKNOWN;
    }
  }

  /**
   * Returns {@code true} for every abort. Retrying means running the work again in a new
   * transaction, not sending the same commit again.
   *
   * <p>This answer is not accurate for every cause: some aborts cannot succeed however often they
   * are retried. A future release will separate the aborts that can be retried from those that
   * cannot, and this method will then return {@code false} for the latter, so that a retry loop
   * can stop. Until then it cannot tell them apart. What a retry can achieve today, by cause:
   *
   * <table>
   *   <caption>Abort causes and whether a retry can succeed</caption>
   *   <tr>
   *     <th>Cause</th>
   *     <th>{@link #getReason()} today</th>
   *     <th>Can a retry succeed?</th>
   *   </tr>
   *   <tr>
   *     <td>Write-write conflict with another transaction</td>
   *     <td>{@link AbortReason#CONFLICT}</td>
   *     <td>Yes. Retry at once.</td>
   *   </tr>
   *   <tr>
   *     <td>Start timestamp too old for the server to validate</td>
   *     <td>{@link AbortReason#STALE_STARTTS}</td>
   *     <td>Yes. Retry at once.</td>
   *   </tr>
   *   <tr>
   *     <td>Predicate being moved between groups, or moved while the transaction was open</td>
   *     <td>{@link AbortReason#PREDICATE_MOVE}</td>
   *     <td>Yes, after backing off until the move completes.</td>
   *   </tr>
   *   <tr>
   *     <td>
   *       Transaction already aborted out of band: a schema change, the idle-transaction reaper,
   *       or a concurrent discard of the same transaction
   *     </td>
   *     <td>{@link AbortReason#UNKNOWN}</td>
   *     <td>Yes. Retry at once.</td>
   *   </tr>
   *   <tr>
   *     <td>Predicate that no group currently serves</td>
   *     <td>{@link AbortReason#UNKNOWN}</td>
   *     <td>Only once a group serves the predicate. Back off before retrying.</td>
   *   </tr>
   *   <tr>
   *     <td>Malformed predicate entry in the transaction's context</td>
   *     <td>{@link AbortReason#UNKNOWN}</td>
   *     <td>
   *       <b>No.</b> The same transaction fails the same way every time. This is a defect in the
   *       caller, not contention.
   *     </td>
   *   </tr>
   * </table>
   *
   * <p>The three causes reported as {@link AbortReason#UNKNOWN} cannot be told apart through
   * {@link #getReason()} today; {@link #getMessage()} names the cause. The future release gives
   * them categories of their own.
   */
  @Override
  public boolean isRetryable() {
    return true;
  }
}
