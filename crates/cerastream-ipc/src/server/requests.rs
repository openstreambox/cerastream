//! Starting a request's dispatch, and applying its outcome to the connection.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use tracing::{debug, info, warn};

use super::call::{drive_request, Call, InFlight};
use super::outbox::{encode_line, Outbox};
use super::subscription::{counts_must_deliver, Subscription};
use super::IpcServer;
use crate::bus::{must_deliver_in, Ring};
use crate::codec::{parse_request, ParsedLine};
use crate::dispatch::{Dispatch, DispatchError};
use crate::error::{RpcErrorCode, PARSE_ERROR_NUMERIC, PROTOCOL_PARSE_ERROR};
use crate::events::Event;
use crate::messages::EventTopic;
use crate::protocol::{ErrorResponse, Response};
use crate::start_attempt::StartConnection;

/// An audio-level subscriber's hydration: the engine call, owned and polled by the
/// connection, so closing the connection cancels it.
pub(super) type Hydration = Pin<Box<dyn Future<Output = Option<Event>> + Send>>;

/// Await the pending hydration; pends forever when there is none. Cancel-safe: the
/// call lives in `hydration`, not in this future.
pub(super) async fn hydrate(hydration: &mut Option<Hydration>) -> Option<Event> {
    let reading = match hydration.as_mut() {
        Some(call) => call.as_mut().await,
        None => std::future::pending().await,
    };
    *hydration = None;
    reading
}

impl IpcServer {
    /// Parse one inbound line and START its dispatch, without awaiting it.
    ///
    /// A malformed line queues its parse error and completes nothing (`Ok(None)`);
    /// a real request yields the pending call for the loop's own `select!` arm.
    /// `Err(())` means a reply could not be encoded and the connection is finished.
    pub(super) fn begin_request(
        &self,
        raw: &str,
        outbox: &mut Outbox,
        handshaked: bool,
        negotiated: Option<StartConnection>,
    ) -> Result<Option<InFlight<'_>>, ()> {
        match parse_request(raw) {
            ParsedLine::Malformed(detail) => {
                debug!(%detail, "malformed line; replying with a recoverable parse error");
                let resp = ErrorResponse::protocol(
                    None,
                    PARSE_ERROR_NUMERIC,
                    PROTOCOL_PARSE_ERROR,
                    "Parse error",
                );
                outbox.reply(encode_line(&resp)?, false);
                Ok(None)
            }
            ParsedLine::Request(req) => {
                let stop = req.method == "stop";
                if stop {
                    outbox.hold_for_stop();
                }
                if req.method == "set-meter-targets" {
                    outbox.begin_retarget(self.bus.fences(EventTopic::AudioLevel));
                }
                let id = req.id.clone();
                let capabilities_call = req.method == "get-capabilities";
                let scoped_start = negotiated.is_some()
                    && matches!(req.method.as_str(), "start" | "start-verified")
                    && req
                        .params
                        .as_ref()
                        .is_some_and(|params| params.get("attempt_id").is_some());
                let start_call = negotiated.is_some()
                    && matches!(
                        req.method.as_str(),
                        "prepare-start" | "start" | "start-verified"
                    );
                let fut = Box::pin(drive_request(
                    Arc::clone(&self.engine),
                    Arc::clone(&self.handshake),
                    handshaked,
                    negotiated,
                    *req,
                ));
                Ok(Some(InFlight {
                    call: Call {
                        id,
                        capabilities_call,
                        stop,
                    },
                    scoped_start,
                    start_call,
                    fut,
                }))
            }
        }
    }

    /// Apply a completed dispatch: mutate the connection's handshake/subscription
    /// state and queue the response for the connection's single writer. `Err(())`
    /// means that the connection is finished.
    pub(super) fn finish_request(
        &self,
        call: Call,
        outcome: Result<Dispatch, DispatchError>,
        outbox: &mut Outbox,
        handshaked: &mut bool,
        subscription: &mut Subscription,
        hydration: &mut Option<Hydration>,
    ) -> Result<(), ()> {
        if outcome.is_err() && self.engine.leaving() {
            info!("the engine is leaving; closing connection");
            return Err(());
        }
        // Its reply is queued below, before the writer can start a held level.
        outbox.end_retarget();
        let Call { id, stop, .. } = call;
        match outcome {
            Ok(Dispatch::Reply(value)) => {
                outbox.reply(encode_line(&Response::new(id, value))?, stop);
            }
            Ok(Dispatch::Handshake(value)) => {
                *handshaked = true;
                debug!("handshake complete");
                outbox.reply(encode_line(&Response::new(id, value))?, stop);
            }
            Ok(Dispatch::Subscribe {
                result,
                topics: subscribed,
                status_snapshot,
                authority,
            }) => {
                let requested_mode = subscribed
                    .contains(&EventTopic::Status)
                    .then_some((status_snapshot, authority));
                if let (Some(current), Some(requested)) = (subscription.status_mode, requested_mode)
                {
                    if current != requested {
                        // An older client's conflict keeps today's exact reply.
                        let message = if current.1 || requested.1 {
                            "Changing status snapshot or authority mode requires a new connection"
                        } else {
                            "Changing status snapshot mode requires a new connection"
                        };
                        let error = ErrorResponse::application(
                            Some(id),
                            RpcErrorCode::ParamsInvalid,
                            message,
                            None,
                        );
                        outbox.reply(encode_line(&error)?, stop);
                        return Ok(());
                    }
                }
                // Join first so nothing after the snapshot cut can be missed; the
                // watermark filters any already queued status.
                let ring = if authority {
                    Ring::Authority
                } else if status_snapshot {
                    Ring::OrdinaryWithStatus
                } else {
                    Ring::Ordinary
                };
                let Some(joined) = self.bus.join(ring, &subscription.counted) else {
                    warn!(
                        "resubscribe would drop an unread must-deliver event; closing connection"
                    );
                    outbox.close();
                    return Ok(());
                };
                let snapshot = if authority {
                    self.engine.authority_snapshot(&self.bus)
                } else {
                    joined.status
                };
                let authority = authority && snapshot.is_some();
                let counted = if counts_must_deliver(authority) {
                    must_deliver_in(&subscribed)
                        .map(|topic| (topic, joined.numbering.next(topic)))
                        .collect()
                } else {
                    Vec::new()
                };
                *subscription = Subscription {
                    receiver: Some(joined.receiver),
                    status_mode: requested_mode.or(subscription.status_mode),
                    status_snapshot: snapshot.is_some(),
                    authority,
                    resync_floor: snapshot.as_ref().map_or(0, |frame| frame.authority_seq),
                    counted,
                    topics: subscribed,
                    ..Subscription::default()
                };
                // A level held for the replaced subscription goes with its ring,
                // which the new one does not inherit (it hydrates instead).
                outbox.forget_held();
                debug!(
                    count = subscription.topics.len(),
                    "client subscribed to event topics"
                );
                outbox.reply(encode_line(&Response::new(id, result))?, stop);
                if let Some(snapshot) = snapshot {
                    outbox.reply(encode_line(&subscription.numbered(snapshot))?, false);
                }
                // Hydrate a late audio-level subscriber with one snapshot so
                // it renders the correct meter state immediately, even if it
                // connected mid-handoff (ADR-0007 §8). Sent to THIS client
                // only (not the shared bus), after the subscribe reply and its
                // snapshot. As in base, the connection asks the engine once those
                // are written, and reads nothing and starts no event line until
                // the reading is queued.
                if subscription.topics.contains(&EventTopic::AudioLevel) {
                    outbox.await_hydration();
                    let engine = Arc::clone(&self.engine);
                    *hydration = Some(Box::pin(async move { engine.audio_meter_snapshot().await }));
                }
            }
            Err(dispatch_err) => {
                outbox.reply(encode_line(&dispatch_err.into_response(Some(id)))?, stop);
            }
        }
        Ok(())
    }
}
