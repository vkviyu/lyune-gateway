/* Only this adapter reads stream fields from the pinned picoquic revision.
 * The cumulative nb_bytes_queued cannot measure a live send backlog.
 * Run on the owning event loop. Never retain a stream pointer across calls. */
#include "picoquic_internal.h"

int lyune_stream_has_room(picoquic_cnx_t *cnx, uint64_t id, size_t bytes, size_t records)
{
    picoquic_stream_head_t *s = picoquic_find_stream(cnx, id);
    if (s == NULL) return 1;
    for (picoquic_stream_queue_node_t *q = s->send_queue; q != NULL; q = q->next_stream_data) {
        size_t pending = q->length - (size_t)q->offset;
        if (!records || pending > bytes) return 0;
        bytes -= pending;
        --records;
    }
    return 1;
}

/* A report, rejection or remote STOP may have ended the reply before the
 * application consumes the last input event. Never replace a queued FIN. */
int lyune_stream_send_open(picoquic_cnx_t *cnx, uint64_t id)
{
    picoquic_stream_head_t *s = picoquic_find_stream(cnx, id);
    return s != NULL && !s->fin_requested && !s->reset_requested && !s->stop_sending_received;
}

/* During RESET/STOP, a low stream ID alone says nothing about prior input.
 * picoquic sets reset_signalled after the RESET callback returns. */
int lyune_stream_input_ended(picoquic_cnx_t *cnx, uint64_t id)
{
    picoquic_stream_head_t *s = picoquic_find_stream(cnx, id);
    return s == NULL || s->fin_signalled || s->reset_signalled || s->stop_sending_requested || s->is_discarded;
}

/* Turn automatic growth off for a forwarded stream only. The application
 * replenishes in batches. Already advertised credit cannot be withdrawn.
 * Return values match Credit in connection.zig: 0 unchanged, 1 paused,
 * 2 MAX_STREAM_DATA queued for the owning endpoint. */
int lyune_stream_credit(picoquic_cnx_t *cnx, uint64_t id, int paused)
{
    /* Respect the receive pool limit on both Direct replies and pushes. */
    const uint64_t initial = IS_LOCAL_STREAM_ID(id, cnx->client_mode)
        ? cnx->local_parameters.initial_max_stream_data_bidi_local
        : cnx->local_parameters.initial_max_stream_data_bidi_remote;
    const uint64_t window = initial < 512 * 1024 ? initial : 512 * 1024;
    picoquic_stream_head_t *s = picoquic_find_stream(cnx, id);
    if (s == NULL || s->fin_received || s->reset_received || s->stop_sending_requested)
        return 0;
    if (!s->use_app_flow_control && picoquic_set_app_flow_control(cnx, id, 1) != 0) return 0;
    if (paused) return 1;
    if (s->maxdata_local > s->consumed_offset + window / 2) return 0;
    if (picoquic_open_flow_control(cnx, id, window) == 0) return 2;
    /* Never strand a stream if a credit update cannot be queued. */
    (void)picoquic_set_app_flow_control(cnx, id, 0);
    return 0;
}
