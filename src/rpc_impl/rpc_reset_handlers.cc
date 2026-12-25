/**
 * @file rpc_reset_handlers.cc
 * @brief Handlers for session resets
 */
#include "rpc.h"

namespace erpc {

template <class TTr>
void Rpc<TTr>::discard_session_tx_st(Session *session) {
  auto *end = std::remove_if(
      tx_burst_arr_, tx_burst_arr_ + tx_batch_i_,
      [session](const Transport::tx_burst_item_t &item) {
        return item.routing_info_ == session->remote_routing_info_;
      });
  tx_batch_i_ = end - tx_burst_arr_;
  drain_tx_batch_and_dma_queue();
}

template <class TTr>
int Rpc<TTr>::reset_session(int session_num) {
  if (!in_dispatch()) return -EPERM;
  if (multi_threaded_) return -ENOTSUP;
  if (!is_usr_session_num_in_range_st(session_num)) return -EINVAL;
  Session *session = session_vec_[session_num];
  if (session == nullptr) return -ENOENT;
  if (!session->is_client()) return -EINVAL;
  if (!session->is_connected() && !sm_pending_reqs_.count(session_num))
    return -EALREADY;  // Already completing a reset or a failed handshake.

  session->state_ = SessionState::kResetInProgress;
  sm_pending_reqs_.erase(session_num);
  auto belongs = [session](SSlot *s) { return s->session_ == session; };
  stallq_.erase(std::remove_if(stallq_.begin(), stallq_.end(), belongs),
                stallq_.end());
  if (wheel_ != nullptr)
    wheel_->remove_if([&](const wheel_ent_t &e) {
      return belongs(reinterpret_cast<SSlot *>(e.sslot_));
    });
  discard_session_tx_st(session);

  // A slow server might still be alive. Best-effort release by token, even
  // when the connect reply was lost. Never wait for the peer to acknowledge.
  SmPkt pkt;
  pkt.pkt_type_ = SmPktType::kDisconnectReq;
  pkt.err_type_ = SmErrType::kSrvDisconnected;
  pkt.uniq_token_ = session->uniq_token_;
  pkt.client_ = session->client_;
  pkt.server_ = session->server_;
  sm_pkt_udp_tx_st(pkt);

  for (SSlot &s : session->sslot_arr_) {
    if (s.tx_msgbuf_ == nullptr) continue;
    delete_from_active_rpc_list(s);
    s.tx_msgbuf_ = nullptr;
    resize_msg_buffer(s.client_info_.resp_msgbuf_, 0);
    s.client_info_.cont_func_(context_, s.client_info_.tag_);
  }
  auto &backlog = session->client_info_.enq_req_backlog_;
  while (!backlog.empty()) {
    auto args = backlog.front();
    backlog.pop();
    resize_msg_buffer(args.resp_msgbuf_, 0);
    args.cont_func_(context_, args.tag_);
  }
  free_ring_entries();
  bury_session_st(session);
  sm_handler_(session_num, SmEventType::kDisconnected,
              SmErrType::kSrvDisconnected, context_);
  return 0;
}

template <class TTr>
int Rpc<TTr>::reset_server_session(int session_num) {
  if (!in_dispatch()) return -EPERM;
  if (!is_usr_session_num_in_range_st(session_num)) return -EINVAL;
  Session *session = session_vec_[session_num];
  if (session == nullptr) return 0;
  if (!session->is_server()) return -EINVAL;
  handle_reset_server_st(session);
  return 0;
}

template <class TTr>
bool Rpc<TTr>::handle_reset_server_st(Session *session) {
  assert(in_dispatch());
  assert(session->is_server());
  session->state_ = SessionState::kResetInProgress;

  for (const SSlot &s : session->sslot_arr_)
    if (s.server_info_.req_type_ != kInvalidReqType) return false;

  discard_session_tx_st(session);
  for (SSlot &s : session->sslot_arr_) {
    bury_req_msgbuf_server_st(&s);
    bury_resp_msgbuf_server_st(&s);
  }
  free_ring_entries();
  bury_session_st(session);
  return true;
}

FORCE_COMPILE_TRANSPORTS

}  // namespace erpc
