// SPDX-FileCopyrightText: 2026 LiveKit, Inc.
//
// SPDX-License-Identifier: Apache-2.0
import { ParticipantKind } from '@livekit/rtc-node';
import { ServerError, SipClient } from 'livekit-server-sdk';
import { randomUUID } from 'node:crypto';
import { getJobContext } from '../job.js';
import { asError } from '../utils.js';
import { AgentTask } from '../voice/agent.js';
import type { AgentSession } from '../voice/agent_session.js';
import {
  CloseReason,
  type ShutdownReason,
  createSIPTransferCompletedEvent,
} from '../voice/events.js';

/**
 * Options for `createSIPTransferTask` and `SIPTransferTask`.
 *
 * `ringingTimeout` is in milliseconds. The LiveKit SIP API uses seconds, so
 * this task converts the value when it sends the request.
 * @public
 */
export interface SIPTransferTaskOptions {
  /** Identity of the SIP participant to transfer. */
  participantIdentity: string;
  /** Phone number or SIP URI to transfer the participant to. */
  transferTo: string;
  /** Session close reason after the transfer succeeds. Defaults to `call_transferred`. */
  closeReasonOnSuccess?: ShutdownReason;
  /** Maximum time to wait for the transfer destination to answer, in milliseconds. */
  ringingTimeout?: number;
  /** Play a dial tone while the transfer is in progress. Defaults to `false`. */
  playDialtone?: boolean;
  /** SIP headers to add to the REFER request. */
  headers?: Record<string, string>;
}

/** Result returned after the SIP transfer request succeeds. */
export interface SIPTransferResult {
  /** Local ID shared by the result and `sip_transfer_completed` event. */
  transferId: string;
}

/**
 * Build a cold SIP transfer task. A successful transfer closes the caller's
 * session with `closeReasonOnSuccess`; a failed request leaves the session
 * open unless the SIP participant disconnected while the request was pending.
 * A transport error with no server response is reported as `unknown` because
 * the server may have processed the request before the connection failed.
 */
export function createSIPTransferTask({
  participantIdentity,
  transferTo,
  closeReasonOnSuccess = CloseReason.CALL_TRANSFERRED,
  ringingTimeout,
  playDialtone = false,
  headers,
}: SIPTransferTaskOptions): AgentTask<SIPTransferResult> {
  if (!participantIdentity) throw new Error('`participantIdentity` must be set');
  if (!transferTo) throw new Error('`transferTo` must be set');
  if (ringingTimeout !== undefined && (!Number.isFinite(ringingTimeout) || ringingTimeout < 0)) {
    throw new Error('`ringingTimeout` must be a non-negative number of milliseconds');
  }

  const task = AgentTask.create<SIPTransferResult>({
    instructions: '',
    onEnter: async () => {
      const session = task.session;
      const jobCtx = getJobContext();
      const room = jobCtx.room;
      const participant = room.remoteParticipants.get(participantIdentity);
      if (!room.name || !participant || participant.kind !== ParticipantKind.SIP) {
        task.complete(new Error(`SIP participant '${participantIdentity}' is not in the room`));
        return;
      }

      let closeToken: symbol;
      try {
        closeToken = session._beginSIPTransferClose(participantIdentity, closeReasonOnSuccess);
      } catch (error) {
        task.complete(asError(error));
        return;
      }

      const transferId = randomUUID();
      const startedAt = Date.now();
      try {
        const sip = new SipClient(jobCtx.info.url);
        await sip.transferSipParticipant(room.name, participantIdentity, transferTo, {
          playDialtone,
          headers,
          ringingTimeout:
            ringingTimeout !== undefined ? Math.round(ringingTimeout / 1000) : undefined,
        });

        if (!task.done) task.complete({ transferId });
        session._finishSIPTransferClose(closeToken, true);
        emitTransferOutcome(session, {
          transferId,
          status: 'success',
          duration: Date.now() - startedAt,
        });
      } catch (error) {
        if (!task.done) task.complete(asError(error));
        session._finishSIPTransferClose(closeToken, false);
        emitTransferOutcome(session, {
          transferId,
          status: transferStatus(error),
          duration: Date.now() - startedAt,
          ...sipErrorDetails(error),
        });
      }
    },
  });

  return task;
}

/** Class wrapper around `createSIPTransferTask`. */
export class SIPTransferTask extends AgentTask<SIPTransferResult> {
  readonly #task: AgentTask<SIPTransferResult>;

  constructor(options: SIPTransferTaskOptions) {
    super({ instructions: '' });
    this.#task = createSIPTransferTask(options);
  }

  override run(): Promise<SIPTransferResult> {
    return this.#task.run();
  }
}

function emitTransferOutcome(
  session: AgentSession,
  event: {
    transferId: string;
    status: 'success' | 'failed' | 'unknown';
    duration: number;
    sipTransferReason?: string;
    sipStatusCode?: number;
  },
): void {
  session._emitSIPTransferCompleted(createSIPTransferCompletedEvent(event));
}

function sipErrorDetails(error: unknown): {
  sipTransferReason?: string;
  sipStatusCode?: number;
} {
  if (typeof error !== 'object' || error === null) return {};

  const metadata = 'metadata' in error ? error.metadata : undefined;
  const sipTransferReason =
    'sipStatus' in error && typeof error.sipStatus === 'string'
      ? error.sipStatus
      : typeof metadata === 'object' && metadata !== null && 'sip_status' in metadata
        ? metadata.sip_status
        : undefined;
  const sipStatusCode = 'sipStatusCode' in error ? error.sipStatusCode : undefined;

  return {
    ...(typeof sipTransferReason === 'string' ? { sipTransferReason } : {}),
    ...(typeof sipStatusCode === 'number' ? { sipStatusCode } : {}),
  };
}

function transferStatus(error: unknown): 'failed' | 'unknown' {
  // A server response confirms failure. Network and timeout errors can happen
  // after the server accepted the request, so they are ambiguous outcomes.
  return error instanceof ServerError ? 'failed' : 'unknown';
}
