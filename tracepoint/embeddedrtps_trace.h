#undef TRACEPOINT_PROVIDER
#define TRACEPOINT_PROVIDER embeddedrtps_trace

#undef TRACEPOINT_INCLUDE
#define TRACEPOINT_INCLUDE <embeddedrtps_trace.h>

#if !defined(EMBEDDEDRTPS_TRACE_H) || defined(TRACEPOINT_HEADER_MULTI_READ)
#define EMBEDDEDRTPS_TRACE_H

#include <lttng/tracepoint.h>

// UDP Driver Tracepoints

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    udp_create_connection,
    TP_ARGS(
        uint16_t, port,
        int, success
    ),
    TP_FIELDS(
        ctf_integer(uint16_t, port, port)
        ctf_integer(int, success, success)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    udp_send_packet,
    TP_ARGS(
        uint64_t, eventId,
        uint16_t, src_port,
        uint16_t, dest_port,
        uint32_t, dest_addr,
        uint32_t, size,
        int, success
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_integer(uint16_t, src_port, src_port)
        ctf_integer(uint16_t, dest_port, dest_port)
        ctf_integer(uint32_t, dest_addr, dest_addr)
        ctf_integer(uint32_t, size, size)
        ctf_integer(int, success, success)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    udp_join_multicast,
    TP_ARGS(
        uint32_t, multicast_addr,
        int, success
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, multicast_addr, multicast_addr)
        ctf_integer(int, success, success)
    )
)

// Raw IP stack send (e.g. IpDriver); errno from sendto when success==0
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    ip_send_packet,
    TP_ARGS(
        uint16_t, src_port,
        uint16_t, dest_port,
        uint32_t, dest_addr,
        uint32_t, size,
        int, success,
        int, errno_val
    ),
    TP_FIELDS(
        ctf_integer(uint16_t, src_port, src_port)
        ctf_integer(uint16_t, dest_port, dest_port)
        ctf_integer(uint32_t, dest_addr, dest_addr)
        ctf_integer(uint32_t, size, size)
        ctf_integer(int, success, success)
        ctf_integer(int, errno_val, errno_val)
    )
)

// Discovery Tracepoints - SPDP (Simple Participant Discovery Protocol)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    spdp_broadcast,
    TP_ARGS(
        uint32_t, data_size
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, data_size, data_size)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    spdp_receive_callback,
    TP_ARGS(
        uint64_t, eventId,
        uint32_t, change_size,
        int, change_kind
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_integer(uint32_t, change_size, change_size)
        ctf_integer(int, change_kind, change_kind)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    spdp_process_proxy,
    TP_ARGS(
        uint64_t, eventId,
        uint64_t, guid_prefix_high,
        uint64_t, guid_prefix_low,
        int, is_new_participant
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_integer(uint64_t, guid_prefix_high, guid_prefix_high)
        ctf_integer(uint64_t, guid_prefix_low, guid_prefix_low)
        ctf_integer(int, is_new_participant, is_new_participant)
    )
)

// Discovery Tracepoints - SEDP (Simple Endpoint Discovery Protocol)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    sedp_new_publisher,
    TP_ARGS(
        uint64_t, eventId,
        const char *, topic_name,
        uint32_t, entity_id
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_string(topic_name, topic_name)
        ctf_integer(uint32_t, entity_id, entity_id)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    sedp_new_subscriber,
    TP_ARGS(
        uint64_t, eventId,
        const char *, topic_name,
        uint32_t, entity_id
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_string(topic_name, topic_name)
        ctf_integer(uint32_t, entity_id, entity_id)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    sedp_add_writer,
    TP_ARGS(
        uint64_t, eventId,
        const char *, topic_name,
        uint32_t, entity_id
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_string(topic_name, topic_name)
        ctf_integer(uint32_t, entity_id, entity_id)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    sedp_add_reader,
    TP_ARGS(
        uint64_t, eventId,
        const char *, topic_name,
        uint32_t, entity_id
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_string(topic_name, topic_name)
        ctf_integer(uint32_t, entity_id, entity_id)
    )
)

// Send Codepath Tracepoints

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    writer_new_change,
    TP_ARGS(
        uint64_t, eventId,
        const char *, writer_type,
        uint32_t, entity_id,
        int, change_kind,
        uint32_t, data_size,
        uint32_t, seq_num_high,
        uint32_t, seq_num_low
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_string(writer_type, writer_type)
        ctf_integer(uint32_t, entity_id, entity_id)
        ctf_integer(int, change_kind, change_kind)
        ctf_integer(uint32_t, data_size, data_size)
        ctf_integer(uint32_t, seq_num_high, seq_num_high)
        ctf_integer(uint32_t, seq_num_low, seq_num_low)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    writer_progress_start,
    TP_ARGS(
        const char *, writer_type,
        uint32_t, entity_id,
        uint32_t, num_proxies
    ),
    TP_FIELDS(
        ctf_string(writer_type, writer_type)
        ctf_integer(uint32_t, entity_id, entity_id)
        ctf_integer(uint32_t, num_proxies, num_proxies)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    writer_progress_end,
    TP_ARGS(
        const char *, writer_type,
        uint32_t, entity_id
    ),
    TP_FIELDS(
        ctf_string(writer_type, writer_type)
        ctf_integer(uint32_t, entity_id, entity_id)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    writer_send_to_proxy,
    TP_ARGS(
        uint64_t, eventId,
        uint32_t, writer_entity_id,
        uint32_t, reader_entity_id,
        uint64_t, reader_guid_prefix_high,
        uint64_t, reader_guid_prefix_low,
        uint32_t, seq_num_high,
        uint32_t, seq_num_low,
        int, use_multicast,
        int, is_retransmission
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
        ctf_integer(uint32_t, reader_entity_id, reader_entity_id)
        ctf_integer(uint64_t, reader_guid_prefix_high, reader_guid_prefix_high)
        ctf_integer(uint64_t, reader_guid_prefix_low, reader_guid_prefix_low)
        ctf_integer(uint32_t, seq_num_high, seq_num_high)
        ctf_integer(uint32_t, seq_num_low, seq_num_low)
        ctf_integer(int, use_multicast, use_multicast)
        ctf_integer(int, is_retransmission, is_retransmission)
    )
)

// Receive Codepath Tracepoints

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    threadpool_recv_packet,
    TP_ARGS(
        uint64_t, eventId,
        uint16_t, dest_port,
        uint16_t, src_port,
        uint32_t, packet_size
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_integer(uint16_t, dest_port, dest_port)
        ctf_integer(uint16_t, src_port, src_port)
        ctf_integer(uint32_t, packet_size, packet_size)
    )
)

// queue_kind: 0 = outgoing writer workload queue full, 1 = incoming packet queue full
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    threadpool_queue_drop,
    TP_ARGS(
        int, queue_kind,
        uint64_t, event_id
    ),
    TP_FIELDS(
        ctf_integer(int, queue_kind, queue_kind)
        ctf_integer(uint64_t, event_id, event_id)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    domain_receive_callback,
    TP_ARGS(
        uint64_t, eventId,
        uint16_t, dest_port,
        uint32_t, payload_len,
        int, is_meta_multicast,
        int, is_user_multicast
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_integer(uint16_t, dest_port, dest_port)
        ctf_integer(uint32_t, payload_len, payload_len)
        ctf_integer(int, is_meta_multicast, is_meta_multicast)
        ctf_integer(int, is_user_multicast, is_user_multicast)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    msg_receiver_process_start,
    TP_ARGS(
        uint64_t, eventId,
        uint32_t, message_size
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_integer(uint32_t, message_size, message_size)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    msg_receiver_process_header,
    TP_ARGS(
        uint64_t, eventId,
        uint64_t, source_guid_prefix_high,
        uint64_t, source_guid_prefix_low,
        int, is_own_message,
        int, success
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_integer(uint64_t, source_guid_prefix_high, source_guid_prefix_high)
        ctf_integer(uint64_t, source_guid_prefix_low, source_guid_prefix_low)
        ctf_integer(int, is_own_message, is_own_message)
        ctf_integer(int, success, success)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    msg_receiver_process_submsg,
    TP_ARGS(
        uint64_t, eventId,
        int, submsg_kind,
        uint32_t, submsg_size,
        int, success
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_integer(int, submsg_kind, submsg_kind)
        ctf_integer(uint32_t, submsg_size, submsg_size)
        ctf_integer(int, success, success)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    msg_receiver_process_data,
    TP_ARGS(
        uint64_t, eventId,
        uint32_t, writer_entity_id,
        uint32_t, reader_entity_id,
        uint32_t, seq_num_high,
        uint32_t, seq_num_low,
        uint32_t, data_size,
        int, reader_found
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
        ctf_integer(uint32_t, reader_entity_id, reader_entity_id)
        ctf_integer(uint32_t, seq_num_high, seq_num_high)
        ctf_integer(uint32_t, seq_num_low, seq_num_low)
        ctf_integer(uint32_t, data_size, data_size)
        ctf_integer(int, reader_found, reader_found)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    reader_new_change,
    TP_ARGS(
        uint64_t, eventId,
        const char *, reader_type,
        uint32_t, entity_id,
        uint32_t, writer_entity_id,
        uint32_t, seq_num_high,
        uint32_t, seq_num_low,
        uint32_t, data_size
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_string(reader_type, reader_type)
        ctf_integer(uint32_t, entity_id, entity_id)
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
        ctf_integer(uint32_t, seq_num_high, seq_num_high)
        ctf_integer(uint32_t, seq_num_low, seq_num_low)
        ctf_integer(uint32_t, data_size, data_size)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    reader_callback_invoked,
    TP_ARGS(
        uint64_t, eventId,
        uint32_t, entity_id,
        int, has_callback
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_integer(uint32_t, entity_id, entity_id)
        ctf_integer(int, has_callback, has_callback)
    )
)

TRACEPOINT_EVENT(
    embeddedrtps_trace,
    stne_handshake_state,
    TP_ARGS(
        uint64_t, eventId,
        int, phase,
        uint32_t, writer_entity_id,
        uint32_t, reader_entity_id,
        uint32_t, streamId
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId, eventId)
        ctf_integer(int, phase, phase)
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
        ctf_integer(uint32_t, reader_entity_id, reader_entity_id)
        ctf_integer(uint32_t, streamId, streamId)
    )
)

// Stream Codepath Tracepoints

// Sample sent via stream codepath (sendStreamData). via_aggregator: 1=aggregator, 0=direct
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    writer_stream_send,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, stream_id,
        int,      header_format,
        uint32_t, seq_num_low,
        uint32_t, data_size,
        int,      via_aggregator,
        uint32_t, aggregator_id
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,      entity_id)
        ctf_integer(uint32_t, stream_id,      stream_id)
        ctf_integer(int,      header_format,  header_format)
        ctf_integer(uint32_t, seq_num_low,    seq_num_low)
        ctf_integer(uint32_t, data_size,      data_size)
        ctf_integer(int,      via_aggregator, via_aggregator)
        ctf_integer(uint32_t, aggregator_id,  aggregator_id)
    )
)

// Aggregation Codepath Tracepoints

// Packet enqueued into payload aggregator. aggregator_type: 0=deadline, 1=periodic
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    aggregator_new_sample,
    TP_ARGS(
        uint32_t, aggregator_id,
        int,      aggregator_type,
        uint32_t, deadline_ms,
        uint32_t, sample_size,
        uint32_t, buffer_size
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, aggregator_id,   aggregator_id)
        ctf_integer(int,      aggregator_type, aggregator_type)
        ctf_integer(uint32_t, deadline_ms,     deadline_ms)
        ctf_integer(uint32_t, sample_size,     sample_size)
        ctf_integer(uint32_t, buffer_size,     buffer_size)
    )
)

// Aggregator flushes accumulated buffer
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    aggregator_flush,
    TP_ARGS(
        uint32_t, aggregator_id,
        int,      aggregator_type,
        uint32_t, packet_size,
        uint32_t, message_count,
        uint32_t, dest_addr,
        uint16_t, dest_port
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, aggregator_id,   aggregator_id)
        ctf_integer(int,      aggregator_type, aggregator_type)
        ctf_integer(uint32_t, packet_size,     packet_size)
        ctf_integer(uint32_t, message_count,   message_count)
        ctf_integer(uint32_t, dest_addr,       dest_addr)
        ctf_integer(uint16_t, dest_port,       dest_port)
    )
)

// progress() called but no flush. reason: 0=no transport/locator, 1=empty buffer
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    aggregator_skip_flush,
    TP_ARGS(
        uint32_t, aggregator_id,
        int,      aggregator_type,
        int,      reason
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, aggregator_id,   aggregator_id)
        ctf_integer(int,      aggregator_type, aggregator_type)
        ctf_integer(int,      reason,          reason)
    )
)

// Fired when an aggregator is initialized (init() called)
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    aggregator_init,
    TP_ARGS(
        uint32_t, aggregator_id,
        int,      aggregator_type
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, aggregator_id,   aggregator_id)
        ctf_integer(int,      aggregator_type, aggregator_type)
    )
)

// Heartbeat Aggregation Tracepoints

// sendHeartBeat() per reader-proxy. via_aggregator=1: routed via header aggregator
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    heartbeat_send,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, first_sn_low,
        uint32_t, last_sn_low,
        int,      via_aggregator
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,      entity_id)
        ctf_integer(uint32_t, first_sn_low,   first_sn_low)
        ctf_integer(uint32_t, last_sn_low,    last_sn_low)
        ctf_integer(int,      via_aggregator, via_aggregator)
    )
)

// Heartbeat Continuity Tracepoints

// Writer updates heartbeat period; frequency_ms=0 on reset to default
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    heartbeat_period_update,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, frequency_ms,
        uint32_t, hb_period_ms,
        int,      continuity_state
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,        entity_id)
        ctf_integer(uint32_t, frequency_ms,     frequency_ms)
        ctf_integer(uint32_t, hb_period_ms,     hb_period_ms)
        ctf_integer(int,      continuity_state, continuity_state)
    )
)

// sendContinuityHeartbeat() per reader-proxy
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    heartbeat_continuity_send,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, frequency_ms,
        int,      via_aggregator
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,      entity_id)
        ctf_integer(uint32_t, frequency_ms,   frequency_ms)
        ctf_integer(int,      via_aggregator, via_aggregator)
    )
)

// Continuity state transition. ContinuityMode_t: ACQUIRE=0, ACQUIRE_SEND_CHB=1, ACTIVE=2
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    heartbeat_continuity_state,
    TP_ARGS(
        uint32_t, entity_id,
        int,      old_state,
        int,      new_state
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,  entity_id)
        ctf_integer(int,      old_state,  old_state)
        ctf_integer(int,      new_state,  new_state)
    )
)

// AckNack / Heartbeat Reception Tracepoints

// AckNack received and accepted in StatefulWriter::onNewAckNack()
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    writer_recv_acknack,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, reader_entity_id,
        uint32_t, count,
        uint32_t, base_sn_low,
        uint32_t, num_bits
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,        entity_id)
        ctf_integer(uint32_t, reader_entity_id, reader_entity_id)
        ctf_integer(uint32_t, count,            count)
        ctf_integer(uint32_t, base_sn_low,      base_sn_low)
        ctf_integer(uint32_t, num_bits,         num_bits)
    )
)

// StatefulWriter::onNewAckNack() discarded the submessage before processing// reason: 0=no matching reader proxy, 1=AckNack count not newer, 2=preemptive (base SN zero)
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    writer_acknack_dropped,
    TP_ARGS(
        uint32_t, entity_id,
        int, reason,
        uint32_t, reader_entity_id
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id, entity_id)
        ctf_integer(int, reason, reason)
        ctf_integer(uint32_t, reader_entity_id, reader_entity_id)
    )
)

// Fired in StatefulReader::onNewHeartbeat() once the message passes the count
// check and an AckNack will be sent in reply
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    reader_recv_heartbeat,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, writer_entity_id,
        uint32_t, first_sn_low,
        uint32_t, last_sn_low,
        uint32_t, count
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,        entity_id)
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
        ctf_integer(uint32_t, first_sn_low,     first_sn_low)
        ctf_integer(uint32_t, last_sn_low,      last_sn_low)
        ctf_integer(uint32_t, count,            count)
    )
)

// Reader buffers a sample. is_retransmission=1 if SN was already expected
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    reader_recv_data,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, writer_entity_id,
        uint32_t, seq_num_low,
        uint32_t, is_retransmission
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,          entity_id)
        ctf_integer(uint32_t, writer_entity_id,   writer_entity_id)
        ctf_integer(uint32_t, seq_num_low,        seq_num_low)
        ctf_integer(uint32_t, is_retransmission,  is_retransmission)
    )
)

// Reader delivers a contiguous sample to the application callback
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    reader_deliver,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, writer_entity_id,
        uint32_t, seq_num_low
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,        entity_id)
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
        ctf_integer(uint32_t, seq_num_low,      seq_num_low)
    )
)

// Reader transmits AckNack. trigger: 0=reactive, 1=proactive, 2=fast-nack
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    reader_send_acknack,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, writer_entity_id,
        uint32_t, base_sn_low,
        uint32_t, num_bits,
        uint32_t, trigger
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,        entity_id)
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
        ctf_integer(uint32_t, base_sn_low,      base_sn_low)
        ctf_integer(uint32_t, num_bits,         num_bits)
        ctf_integer(uint32_t, trigger,          trigger)
    )
)

// AckNack deferred during grace period
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    reader_acknack_deferred,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, writer_entity_id,
        uint32_t, num_missing,
        uint32_t, grace_ms
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,        entity_id)
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
        ctf_integer(uint32_t, num_missing,      num_missing)
        ctf_integer(uint32_t, grace_ms,         grace_ms)
    )
)

// AckNack fully suppressed (nothing missing after grace)
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    reader_acknack_suppressed,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, writer_entity_id
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,        entity_id)
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
    )
)

// Grace expired with samples still missing; NACK fires
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    reader_acknack_grace_expired,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, writer_entity_id,
        uint32_t, num_still_missing
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,          entity_id)
        ctf_integer(uint32_t, writer_entity_id,   writer_entity_id)
        ctf_integer(uint32_t, num_still_missing,  num_still_missing)
    )
)

// History Cache Tracepoints (UnorderedHistoryCache)

// addChange(). path_kind: 0=first 1=append 2=gap-pending 3=fill-pending 4=dup 5=too-old 6=overflow
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    history_add_change,
    TP_ARGS(
        uint64_t, eventId,
        uint32_t, sn_low,
        uint32_t, path_kind,
        uint32_t, stored
    ),
    TP_FIELDS(
        ctf_integer(uint64_t, eventId,   eventId)
        ctf_integer(uint32_t, sn_low,    sn_low)
        ctf_integer(uint32_t, path_kind, path_kind)
        ctf_integer(uint32_t, stored,    stored)
    )
)

// registerGap() extends the tracked range. capped_gap = original after capacity cap
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    history_register_gap,
    TP_ARGS(
        uint32_t, lastAvail_low,
        uint32_t, original_gap,
        uint32_t, capped_gap
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, lastAvail_low, lastAvail_low)
        ctf_integer(uint32_t, original_gap,   original_gap)
        ctf_integer(uint32_t, capped_gap,     capped_gap)
    )
)

// Fired when UnorderedHistoryCache::getMissing() computes the missing set
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    history_get_missing,
    TP_ARGS(
        uint32_t, base_sn_low,
        uint32_t, num_bits
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, base_sn_low, base_sn_low)
        ctf_integer(uint32_t, num_bits,    num_bits)
    )
)

// ensureRangeInitialized() seeds an empty cache from a heartbeat range
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    history_ensure_range,
    TP_ARGS(
        uint32_t, first_sn_low,
        uint32_t, last_sn_low,
        uint32_t, start_sn_low,
        uint32_t, total
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, first_sn_low, first_sn_low)
        ctf_integer(uint32_t, last_sn_low,  last_sn_low)
        ctf_integer(uint32_t, start_sn_low, start_sn_low)
        ctf_integer(uint32_t, total,        total)
    )
)

// Fired when UnorderedHistoryCache::dropOldest() runs on non-empty cache
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    history_drop_oldest,
    TP_ARGS(
        uint32_t, lowest_sn_low
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, lowest_sn_low, lowest_sn_low)
    )
)

// Fired in StatefulReader::onNewHeartbeatContinuity() when a continuity
// heartbeat is accepted and the reader activates continuity mode
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    reader_recv_heartbeat_continuity,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, writer_entity_id,
        uint32_t, frequency_ms
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,        entity_id)
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
        ctf_integer(uint32_t, frequency_ms,     frequency_ms)
    )
)

// Fired in StatefulReader::newChange() when a continuity check fails,
// i.e. the inter-sample gap exceeded the expected period
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    reader_continuity_violation,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, writer_entity_id
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,        entity_id)
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
    )
)

// Heartbeat Loop Tracepoints

// One iteration of sendHeartBeatLoop()
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    heartbeat_loop_iteration,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, hb_period_ms,
        int,      continuity_state,
        uint32_t, frequency_ms,
        int,      inhibited
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,        entity_id)
        ctf_integer(uint32_t, hb_period_ms,     hb_period_ms)
        ctf_integer(int,      continuity_state, continuity_state)
        ctf_integer(uint32_t, frequency_ms,     frequency_ms)
        ctf_integer(int,      inhibited,        inhibited)
    )
)

// Multicast Suppression Decision Tracepoints

// sendDataWRMulticast() records suppression/multicast flags
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    writer_suppression_decision,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, reader_entity_id,
        int,      suppress_unicast,
        int,      use_multicast,
        uint32_t, dest_addr
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id,        entity_id)
        ctf_integer(uint32_t, reader_entity_id, reader_entity_id)
        ctf_integer(int,      suppress_unicast, suppress_unicast)
        ctf_integer(int,      use_multicast,    use_multicast)
        ctf_integer(uint32_t, dest_addr,        dest_addr)
    )
)

// Log Message Tracepoint (guarded by TRACE_LOG)

// Mirrors subsystem log messages into LTTng (TRACE_LOG=1)
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    log_message,
    TP_ARGS(
        const char *, subsystem,
        const char *, message
    ),
    TP_FIELDS(
        ctf_string(subsystem, subsystem)
        ctf_string(message, message)
    )
)

// Buffer Diagnostics Tracepoints

// Packet enqueue into ThreadPool incoming queue. queue_level is post-insert
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    threadpool_queue_state,
    TP_ARGS(
        uint16_t, queue_level,
        uint16_t, queue_capacity,
        int, dropped,
        uint64_t, event_id
    ),
    TP_FIELDS(
        ctf_integer(uint16_t, queue_level, queue_level)
        ctf_integer(uint16_t, queue_capacity, queue_capacity)
        ctf_integer(int, dropped, dropped)
        ctf_integer(uint64_t, event_id, event_id)
    )
)

// recvfrom() return; pending_bytes is FIONREAD after this read
TRACEPOINT_EVENT(
    embeddedrtps_trace,
    socket_buffer_state,
    TP_ARGS(
        uint16_t, port,
        uint32_t, packet_size,
        uint32_t, pending_bytes
    ),
    TP_FIELDS(
        ctf_integer(uint16_t, port, port)
        ctf_integer(uint32_t, packet_size, packet_size)
        ctf_integer(uint32_t, pending_bytes, pending_bytes)
    )
)

#endif /* EMBEDDEDRTPS_TRACE_H */

#include <lttng/tracepoint-event.h>
