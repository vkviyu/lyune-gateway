#include <pthread.h>

/* The pinned picoquic release's tls_api.h declares this process-wide initializer.
 * Its internal guard is not synchronized. Independent SDK handles may be created
 * concurrently, for example by two Node worker threads. */
extern void picoquic_tls_api_init(void);

int lyune_init_tls_providers(void) {
    static pthread_once_t once = PTHREAD_ONCE_INIT;
    return pthread_once(&once, picoquic_tls_api_init);
}
