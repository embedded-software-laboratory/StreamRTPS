#undef TRACEPOINT_PROVIDER
#define TRACEPOINT_PROVIDER sft_trace

#undef TRACEPOINT_INCLUDE
#define TRACEPOINT_INCLUDE <sft_trace.h>

#if !defined(SFT_TRACE_H) || defined(TRACEPOINT_HEADER_MULTI_READ)
#define SFT_TRACE_H

#include <lttng/tracepoint.h>

// Selective Writer Tracepoints

TRACEPOINT_EVENT(
    sft_trace,
    selective_writer_new_change_entry,
    TP_ARGS(
        uint32_t, entity_id,
        int, change_kind,
        uint32_t, data_size
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id, entity_id)
        ctf_integer(int, change_kind, change_kind)
        ctf_integer(uint32_t, data_size, data_size)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    selective_writer_new_change_exit,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, seq_num_high,
        uint32_t, seq_num_low,
        int, success
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id, entity_id)
        ctf_integer(uint32_t, seq_num_high, seq_num_high)
        ctf_integer(uint32_t, seq_num_low, seq_num_low)
        ctf_integer(int, success, success)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    selective_writer_progress_entry,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, num_proxies
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id, entity_id)
        ctf_integer(uint32_t, num_proxies, num_proxies)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    selective_writer_progress_exit,
    TP_ARGS(
        uint32_t, entity_id
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id, entity_id)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    selective_writer_send_to_proxy,
    TP_ARGS(
        uint32_t, writer_entity_id,
        uint32_t, reader_entity_id,
        uint32_t, field_mask,
        uint32_t, seq_num_high,
        uint32_t, seq_num_low
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
        ctf_integer(uint32_t, reader_entity_id, reader_entity_id)
        ctf_integer(uint32_t, field_mask, field_mask)
        ctf_integer(uint32_t, seq_num_high, seq_num_high)
        ctf_integer(uint32_t, seq_num_low, seq_num_low)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    selective_writer_modify_proxy,
    TP_ARGS(
        uint32_t, writer_entity_id,
        uint32_t, reader_entity_id,
        uint32_t, old_field_mask,
        uint32_t, new_field_mask
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
        ctf_integer(uint32_t, reader_entity_id, reader_entity_id)
        ctf_integer(uint32_t, old_field_mask, old_field_mask)
        ctf_integer(uint32_t, new_field_mask, new_field_mask)
    )
)

// Selective Reader Tracepoints

TRACEPOINT_EVENT(
    sft_trace,
    selective_reader_new_change_entry,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, writer_entity_id,
        uint32_t, seq_num_high,
        uint32_t, seq_num_low,
        uint32_t, data_size
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id, entity_id)
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
        ctf_integer(uint32_t, seq_num_high, seq_num_high)
        ctf_integer(uint32_t, seq_num_low, seq_num_low)
        ctf_integer(uint32_t, data_size, data_size)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    selective_reader_new_change_exit,
    TP_ARGS(
        uint32_t, entity_id,
        int, callback_invoked
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id, entity_id)
        ctf_integer(int, callback_invoked, callback_invoked)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    selective_reader_field_mask_update,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, old_field_mask,
        uint32_t, new_field_mask
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id, entity_id)
        ctf_integer(uint32_t, old_field_mask, old_field_mask)
        ctf_integer(uint32_t, new_field_mask, new_field_mask)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    selective_reader_request_fields,
    TP_ARGS(
        uint32_t, entity_id,
        uint32_t, writer_entity_id,
        uint32_t, requested_field_mask
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, entity_id, entity_id)
        ctf_integer(uint32_t, writer_entity_id, writer_entity_id)
        ctf_integer(uint32_t, requested_field_mask, requested_field_mask)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    test_json,
    TP_ARGS(
        const char *, json
    ),
    TP_FIELDS(
        ctf_string(json, json)
    )
)

// FRDP (Field Requirements Discovery Protocol) Tracepoints

TRACEPOINT_EVENT(
    sft_trace,
    frdp_announce_requirements,
    TP_ARGS(
        uint32_t, reader_entity_id,
        uint32_t, field_mask,
        uint32_t, update_sequence
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, reader_entity_id, reader_entity_id)
        ctf_integer(uint32_t, field_mask, field_mask)
        ctf_integer(uint32_t, update_sequence, update_sequence)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    frdp_receive_callback,
    TP_ARGS(
        uint32_t, message_size,
        int, change_kind
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, message_size, message_size)
        ctf_integer(int, change_kind, change_kind)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    frdp_update_requirements,
    TP_ARGS(
        uint32_t, reader_entity_id,
        uint32_t, old_field_mask,
        uint32_t, new_field_mask,
        uint32_t, update_sequence
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, reader_entity_id, reader_entity_id)
        ctf_integer(uint32_t, old_field_mask, old_field_mask)
        ctf_integer(uint32_t, new_field_mask, new_field_mask)
        ctf_integer(uint32_t, update_sequence, update_sequence)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    frdp_add_requirements,
    TP_ARGS(
        uint32_t, reader_entity_id,
        uint32_t, field_mask,
        uint32_t, update_sequence
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, reader_entity_id, reader_entity_id)
        ctf_integer(uint32_t, field_mask, field_mask)
        ctf_integer(uint32_t, update_sequence, update_sequence)
    )
)

// Legacy Publisher Tracepoints (for compatibility)

TRACEPOINT_EVENT(
    sft_trace,
    pub_pre_publish,
    TP_ARGS(
        uint32_t, field_mask,
        int32_t, size,
        uint64_t, unique_identifier
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, field_mask, field_mask)
        ctf_integer(int, size, size)
        ctf_integer(uint64_t, unique_identifier, unique_identifier)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    pub_post_publish,
    TP_ARGS(
        uint32_t, field_mask,
        int32_t, size,
        uint64_t, unique_identifier
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, field_mask, field_mask)
        ctf_integer(int, size, size)
        ctf_integer(uint64_t, unique_identifier, unique_identifier)
    )
)


TRACEPOINT_EVENT(
    sft_trace,
    pub_selective_cb,
    TP_ARGS(
        uint32_t, requested_field_mask,
        const char *, topic,
        uint64_t, unique_identifier
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, requested_field_mask, requested_field_mask)
        ctf_string(topic, topic)
        ctf_integer(uint64_t, unique_identifier, unique_identifier)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    pub_create_endpoint,
    TP_ARGS(
        const char *, topic,
        uint32_t, field_mask,
        uint64_t, unique_identifier
    ),
    TP_FIELDS(
        ctf_string(topic, topic)
        ctf_integer(uint32_t, field_mask, field_mask)
        ctf_integer(uint64_t, unique_identifier, unique_identifier)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    pub_prune_endpoint,
    TP_ARGS(
        const char *, topic,
        uint32_t, field_mask,
        uint64_t, unique_identifier
    ),
    TP_FIELDS(
        ctf_string(topic, topic)
        ctf_integer(uint32_t, field_mask, field_mask)
        ctf_integer(uint64_t, unique_identifier, unique_identifier)
    )
)


// Legacy Subscriber Tracepoints (for compatibility)

TRACEPOINT_EVENT(
    sft_trace,
    sub_fsm,
    TP_ARGS(
        const char *, from,
        const char *, event,
        const char *, to
    ),
    TP_FIELDS(
        ctf_string(from, from)
        ctf_string(event, event)
        ctf_string(to, to)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    sub_send_request,
      TP_ARGS(
        uint32_t, field_mask,
        uint64_t, unique_identifier
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, field_mask, field_mask)
        ctf_integer(uint64_t, unique_identifier, unique_identifier)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    sub_switch_new_active,
    TP_ARGS(
        const char *, topic,
        uint32_t, new_active_field_mask,
        uint64_t, unique_identifier
    ),
    TP_FIELDS(
        ctf_string(topic, topic)
        ctf_integer(uint32_t, new_active_field_mask, new_active_field_mask)
        ctf_integer(uint64_t, unique_identifier, unique_identifier)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    sub_create_endpoint,
    TP_ARGS(
        const char *, topic,
        uint32_t, field_mask,
        uint64_t, unique_identifier
    ),
    TP_FIELDS(
        ctf_string(topic, topic)
        ctf_integer(uint32_t, field_mask, field_mask)
        ctf_integer(uint64_t, unique_identifier, unique_identifier)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    sub_prune_endpoint,
    TP_ARGS(
        uint32_t, field_mask,
        const char *, topic,
        uint64_t, unique_identifier
    ),
    TP_FIELDS(
        ctf_string(topic, topic)
        ctf_integer(uint32_t, field_mask, field_mask)
        ctf_integer(uint64_t, unique_identifier, unique_identifier)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    sub_pre_callback,
    TP_ARGS(
        uint32_t, field_mask,
        const char *, topic,
        uint64_t, unique_identifier
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, field_mask, field_mask)
        ctf_string(topic, topic)
        ctf_integer(uint64_t, unique_identifier, unique_identifier)
    )
)

TRACEPOINT_EVENT(
    sft_trace,
    sub_post_callback,
    TP_ARGS(
        uint32_t, new_field_mask,
        const char *, topic,
        uint64_t, unique_identifier
    ),
    TP_FIELDS(
        ctf_integer(uint32_t, new_field_mask, new_field_mask)
        ctf_string(topic, topic)
        ctf_integer(uint64_t, unique_identifier, unique_identifier)
    )
)


#endif /* SFT_TRACE_H */

#include <lttng/tracepoint-event.h>
