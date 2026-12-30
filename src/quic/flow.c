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

/* Turn automatic growth off for a forwarded stream only. The application
 * replenishes in batches. Already advertised credit cannot be withdrawn. */
int lyune_stream_credit(picoquic_cnx_t *cnx, uint64_t id, int paused)
{
    const uint64_t window = 512 * 1024;
    picoquic_stream_head_t *s = picoquic_find_stream(cnx, id);
    if (s == NULL || s->fin_received || s->reset_received || s->stop_sending_requested)
        return 0;
    if (picoquic_set_app_flow_control(cnx, id, 1) != 0) return 0;
    if (paused) return 1;
    if (s->maxdata_local <= s->consumed_offset + window / 2 &&
        picoquic_open_flow_control(cnx, id, window) != 0) {
        /* Never strand a stream if a credit update cannot be queued. */
        (void)picoquic_set_app_flow_control(cnx, id, 0);
    }
    return 0;
}
