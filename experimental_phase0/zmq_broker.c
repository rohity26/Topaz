/*
 * zmq_broker -- multiplex N srsue onto ONE srsRAN DU cell over ZMQ.
 *
 * Why
 * ---
 * srsRAN's ZMQ radio is strictly point-to-point: radio_zmq_tx_channel.cpp:27
 * accepts only ZMQ_REP, radio_zmq_rx_channel.cpp:28 only ZMQ_REQ. One cell
 * therefore serves exactly one UE. Running one cell per UE is a different
 * experiment -- each extra cell instantiates a whole PHY chain (measured
 * +296 MB and ~+10% of a core), which swamps the per-UE cost we want.
 *
 * This broker puts N UEs on one cell so the scheduler sees N RNTIs contending
 * for the same PRBs.
 *
 * A Python prototype was written first and measured 45 MB/s downlink against
 * the 184 MB/s that 23.04 Msps x 8 B demands -- 4x short. Hence C.
 *
 * Protocol (from the srsRAN sources)
 * ----------------------------------
 * cf_t is complex<float>, 8 bytes. Every exchange is a 1-byte request answered
 * by a variable-length blob of samples.
 *
 *   DU TX : ZMQ_REP , binds    -- downlink source
 *   DU RX : ZMQ_REQ , connects -- uplink sink
 *   UE RX : ZMQ_REQ , connects -- downlink sink
 *   UE TX : ZMQ_REP , binds    -- uplink source
 *
 * Downlink is a broadcast, so the DU's stream is DUPLICATED to every UE: every
 * UE on a cell hears the same waveform. Uplink is SUMMED, because the UEs'
 * transmissions superpose in the air and adding complex baseband is the right
 * model of that.
 *
 * Flow control
 * ------------
 * Every socket is request-driven, so backpressure is inherent. Queues are
 * bounded rings: a stalled UE fills its ring and stalls the downlink pump,
 * throttling the DU exactly as one slow UE would. Unbounded buffering would
 * instead consume RAM and silently desynchronise the streams.
 *
 * Build: gcc -O3 -march=native -o zmq_broker zmq_broker.c -lzmq -lpthread -lm
 */

#define _GNU_SOURCE
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <zmq.h>

#define MAX_UES        16
#define SAMPLE_BYTES   8               /* cf_t = complex<float> */
#define MAX_MSG        (8u << 20)      /* 8 MiB: far above any srsRAN burst  */
/* Queues are deliberately TINY -- they smooth thread jitter, they do not
 * buffer signal.
 *
 * A direct srsue<->DU ZMQ link has essentially no buffering: the peer requests
 * and is answered immediately. Latency inserted here shifts the uplink's
 * apparent timing advance, and PRACH then falls outside the DU's correlation
 * window. An earlier 32 MiB queue held ~174 ms of signal at 23.04 Msps and no
 * UE could complete random access through it, not even a single one.
 *
 * 2 bursts is ~1 ms, which keeps the broker near lockstep with both peers. */
#define Q_MSGS         2               /* messages held per direction per UE */
#define Q_BYTES        (2u << 20)      /* and a byte cap alongside it        */

/* A queue of DISCRETE messages.
 *
 * Message framing matters: srsRAN answers one request with one burst and sizes
 * its receive buffer for that burst. An earlier byte-ring version coalesced the
 * backlog and replied with up to 8 MiB at once, which the UE's radio truncated
 * and then stalled on. Each DU burst is therefore kept whole and forwarded
 * one-for-one.
 */
typedef struct { uint8_t *data; size_t len; } msg_t;

typedef struct {
    msg_t  *q;
    size_t  cap_msgs, head, tail, nmsgs;
    size_t  bytes, max_bytes;
    pthread_mutex_t m;
    pthread_cond_t  not_empty, not_full;
    int closed;
} mq_t;

static void mq_init(mq_t *r, size_t cap_msgs, size_t max_bytes) {
    r->q = calloc(cap_msgs, sizeof(msg_t));
    r->cap_msgs = cap_msgs; r->head = r->tail = r->nmsgs = 0;
    r->bytes = 0; r->max_bytes = max_bytes; r->closed = 0;
    pthread_mutex_init(&r->m, NULL);
    pthread_cond_init(&r->not_empty, NULL);
    pthread_cond_init(&r->not_full, NULL);
}

/* Blocks when full -- this is what throttles the DU when a UE falls behind. */
static int mq_push(mq_t *r, const uint8_t *d, size_t n) {
    pthread_mutex_lock(&r->m);
    while ((r->nmsgs == r->cap_msgs || r->bytes + n > r->max_bytes) && !r->closed) {
        struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_nsec += 20000000; if (ts.tv_nsec >= 1000000000) { ts.tv_sec++; ts.tv_nsec -= 1000000000; }
        pthread_cond_timedwait(&r->not_full, &r->m, &ts);
    }
    if (r->closed) { pthread_mutex_unlock(&r->m); return -1; }
    uint8_t *copy = malloc(n);
    memcpy(copy, d, n);
    r->q[r->head].data = copy; r->q[r->head].len = n;
    r->head = (r->head + 1) % r->cap_msgs;
    r->nmsgs++; r->bytes += n;
    pthread_cond_broadcast(&r->not_empty);
    pthread_mutex_unlock(&r->m);
    return 0;
}

/* Pop ONE whole message. Caller frees .data. len==0 means nothing available. */
static msg_t mq_pop(mq_t *r, int wait_ms) {
    msg_t out = {NULL, 0};
    pthread_mutex_lock(&r->m);
    if (r->nmsgs == 0 && !r->closed && wait_ms > 0) {
        struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_nsec += (long)wait_ms * 1000000L;
        while (ts.tv_nsec >= 1000000000) { ts.tv_sec++; ts.tv_nsec -= 1000000000; }
        pthread_cond_timedwait(&r->not_empty, &r->m, &ts);
    }
    if (r->nmsgs) {
        out = r->q[r->tail];
        r->q[r->tail].data = NULL;
        r->tail = (r->tail + 1) % r->cap_msgs;
        r->nmsgs--; r->bytes -= out.len;
        pthread_cond_broadcast(&r->not_full);
    }
    pthread_mutex_unlock(&r->m);
    return out;
}

static void mq_close(mq_t *r) {
    pthread_mutex_lock(&r->m); r->closed = 1;
    pthread_cond_broadcast(&r->not_empty); pthread_cond_broadcast(&r->not_full);
    pthread_mutex_unlock(&r->m);
}

/* ------------------------------------------------------------------ */

static void *g_ctx;
static volatile sig_atomic_t g_run = 1;
static int   g_nue;
static char *g_du_tx, *g_du_rx_bind, *g_ue_dl[MAX_UES], *g_ue_tx[MAX_UES];
static mq_t g_dl[MAX_UES], g_ul[MAX_UES];

static atomic_ullong st_dl_bytes, st_ul_bytes, st_dl_pulls, st_ul_serves, st_err;
static atomic_ullong st_dl_serves[MAX_UES], st_ul_pulls[MAX_UES];

static void on_sig(int s) { (void)s; g_run = 0; }

static void *mk_sock(int type, const char *addr, int bind) {
    void *s = zmq_socket(g_ctx, type);
    if (!s) return NULL;
    int linger = 0, rcvto = 500;
    zmq_setsockopt(s, ZMQ_LINGER, &linger, sizeof(linger));
    zmq_setsockopt(s, ZMQ_RCVTIMEO, &rcvto, sizeof(rcvto));
    int rc = bind ? zmq_bind(s, addr) : zmq_connect(s, addr);
    if (rc != 0) { fprintf(stderr, "[broker] %s %s failed: %s\n",
                           bind ? "bind" : "connect", addr, zmq_strerror(zmq_errno()));
                   zmq_close(s); return NULL; }
    return s;
}

/* Downlink pump: pull from the DU's TX, duplicate into every UE ring. */
static void *dl_pump(void *arg) {
    (void)arg;
    void *s = mk_sock(ZMQ_REQ, g_du_tx, 0);
    if (!s) { g_run = 0; return NULL; }
    printf("[DL ] pump REQ -> %s\n", g_du_tx); fflush(stdout);
    uint8_t *buf = malloc(MAX_MSG);
    uint8_t req = 0;
    while (g_run) {
        if (zmq_send(s, &req, 1, 0) < 0) {
            if (zmq_errno() == EAGAIN) continue;
            atomic_fetch_add(&st_err, 1);
            zmq_close(s); s = mk_sock(ZMQ_REQ, g_du_tx, 0);
            if (!s) break;
            continue;
        }
        int n = zmq_recv(s, buf, MAX_MSG, 0);
        if (n < 0) {
            if (zmq_errno() == EAGAIN) continue;        /* REQ state is intact */
            atomic_fetch_add(&st_err, 1);
            zmq_close(s); s = mk_sock(ZMQ_REQ, g_du_tx, 0);
            if (!s) break;
            continue;
        }
        if (n == 0) continue;
        atomic_fetch_add(&st_dl_pulls, 1);
        atomic_fetch_add(&st_dl_bytes, (unsigned long long)n);
        for (int i = 0; i < g_nue; i++) mq_push(&g_dl[i], buf, (size_t)n);
    }
    free(buf); if (s) zmq_close(s);
    return NULL;
}

/* One per UE: serve that UE's downlink requests from its ring. */
static void *dl_serve(void *arg) {
    int idx = (int)(intptr_t)arg;
    void *s = mk_sock(ZMQ_REP, g_ue_dl[idx], 1);
    if (!s) { g_run = 0; return NULL; }
    printf("[DL%d] REP at %s\n", idx, g_ue_dl[idx]); fflush(stdout);
    uint8_t *buf = malloc(MAX_MSG);
    uint8_t req;
    while (g_run) {
        int n = zmq_recv(s, &req, 1, 0);
        if (n < 0) { if (zmq_errno() == EAGAIN) continue; break; }
        /* BLOCK until a real burst is available -- never substitute silence.
         *
         * Every UE on a cell must receive a bit-identical sample sequence from
         * its own sample 0, because each UE's uplink is clocked by the downlink
         * it consumed. Handing one UE a filler burst that the other never sees
         * offsets the two streams permanently, and the summed uplink then fails
         * to correlate (observed: both UEs transmitting PRACH that the DU could
         * not detect at all). A UE's clock IS its ZMQ stream, so simply waiting
         * slows it harmlessly rather than desynchronising it. */
        msg_t m = {NULL, 0};
        while (g_run && m.len == 0) m = mq_pop(&g_dl[idx], 50);
        if (!g_run) break;
        int rc = zmq_send(s, m.data, m.len, 0);
        free(m.data);
        if (rc < 0) break;
        atomic_fetch_add(&st_dl_serves[idx], 1);
    }
    free(buf); zmq_close(s);
    return NULL;
}

/* One per UE: pull that UE's uplink into its ring. */
static void *ul_pump(void *arg) {
    int idx = (int)(intptr_t)arg;
    void *s = mk_sock(ZMQ_REQ, g_ue_tx[idx], 0);
    if (!s) { g_run = 0; return NULL; }
    printf("[UL%d] pump REQ -> %s\n", idx, g_ue_tx[idx]); fflush(stdout);
    uint8_t *buf = malloc(MAX_MSG);
    uint8_t req = 0;
    while (g_run) {
        if (zmq_send(s, &req, 1, 0) < 0) {
            if (zmq_errno() == EAGAIN) continue;
            atomic_fetch_add(&st_err, 1);
            zmq_close(s); s = mk_sock(ZMQ_REQ, g_ue_tx[idx], 0);
            if (!s) break;
            continue;
        }
        int n = zmq_recv(s, buf, MAX_MSG, 0);
        if (n < 0) {
            if (zmq_errno() == EAGAIN) continue;
            atomic_fetch_add(&st_err, 1);
            zmq_close(s); s = mk_sock(ZMQ_REQ, g_ue_tx[idx], 0);
            if (!s) break;
            continue;
        }
        if (n == 0) continue;
        atomic_fetch_add(&st_ul_pulls[idx], 1);
        mq_push(&g_ul[idx], buf, (size_t)n);
    }
    free(buf); zmq_close(s);
    return NULL;
}

/* Serve the DU's uplink requests with the SUM of every UE's stream.
 *
 * Only min(available) samples are consumed per round so the streams stay
 * sample-aligned: taking different counts from different UEs would slide them
 * apart permanently. */
static void *ul_serve(void *arg) {
    (void)arg;
    void *s = mk_sock(ZMQ_REP, g_du_rx_bind, 1);
    if (!s) { g_run = 0; return NULL; }
    printf("[UL ] REP at %s\n", g_du_rx_bind); fflush(stdout);

    /* Per-UE leftovers, so a short burst from one UE never slides the streams
     * out of sample alignment: only min(available) is consumed each round. */
    float  *rem[MAX_UES]; size_t rem_n[MAX_UES];     /* rem_n counts FLOATS */
    for (int i = 0; i < MAX_UES; i++) { rem[i] = NULL; rem_n[i] = 0; }
    float  *acc = NULL; size_t acc_cap = 0;
    int     ul_started = 0;   /* has any real uplink sample arrived yet? */
    uint8_t req;

    while (g_run) {
        int n = zmq_recv(s, &req, 1, 0);
        if (n < 0) { if (zmq_errno() == EAGAIN) continue; break; }

        for (int i = 0; i < g_nue; i++) {
            if (rem_n[i] == 0) {
                msg_t m = mq_pop(&g_ul[i], 5);
                if (m.len) { free(rem[i]); rem[i] = (float *)m.data; rem_n[i] = m.len / sizeof(float); }
            }
        }

        size_t take = (size_t)-1;
        for (int i = 0; i < g_nue; i++) if (rem_n[i] < take) take = rem_n[i];
        if (take == (size_t)-1) take = 0;

        if (take == 0) {
            /* Silence is a BOOTSTRAP ONLY measure.
             *
             * The DU's uplink timeline must advance at exactly the rate its
             * downlink does. Every zero sample injected here is a sample the UE
             * never sent, so emitting them whenever the queue briefly empties
             * slides uplink against downlink without bound -- PRACH then lands
             * outside the DU's correlation window and is never detected (seen
             * with one UE as well as two).
             *
             * Before the UE exists the DU still has to run, or it cannot
             * transmit the downlink the UE needs in order to start: that is the
             * one case where filler is required. Once real samples have arrived
             * we block instead, which merely delays the DU rather than
             * desynchronising it. */
            if (ul_started) {
                struct timespec ts = {0, 200000};   /* 0.2 ms */
                nanosleep(&ts, NULL);
                for (int i = 0; i < g_nue; i++) {
                    if (rem_n[i] == 0) {
                        msg_t m = mq_pop(&g_ul[i], 50);
                        if (m.len) { free(rem[i]); rem[i] = (float *)m.data; rem_n[i] = m.len / sizeof(float); }
                    }
                }
                take = (size_t)-1;
                for (int i = 0; i < g_nue; i++) if (rem_n[i] < take) take = rem_n[i];
                if (take == (size_t)-1 || take == 0) {
                    /* still nothing after waiting -- fall through and retry the
                     * same request rather than fabricating samples */
                    size_t z = 0;
                    if (acc_cap < 8) { free(acc); acc = malloc(8); acc_cap = 8; }
                    if (zmq_send(s, acc, z, 0) < 0) break;
                    atomic_fetch_add(&st_ul_serves, 1);
                    continue;
                }
            } else {
                size_t z = 256 * SAMPLE_BYTES;
                if (acc_cap < z) { free(acc); acc = malloc(z); acc_cap = z; }
                memset(acc, 0, z);
                if (zmq_send(s, acc, z, 0) < 0) break;
                atomic_fetch_add(&st_ul_serves, 1);
                continue;
            }
        }
        ul_started = 1;

        size_t nb = take * sizeof(float);
        if (acc_cap < nb) { free(acc); acc = malloc(nb); acc_cap = nb; }
        memcpy(acc, rem[0], nb);
        for (int i = 1; i < g_nue; i++)
            for (size_t j = 0; j < take; j++) acc[j] += rem[i][j];   /* auto-vectorised */

        for (int i = 0; i < g_nue; i++) {
            size_t left = rem_n[i] - take;
            if (left) memmove(rem[i], rem[i] + take, left * sizeof(float));
            rem_n[i] = left;
        }

        if (zmq_send(s, acc, nb, 0) < 0) break;
        atomic_fetch_add(&st_ul_serves, 1);
        atomic_fetch_add(&st_ul_bytes, (unsigned long long)nb);
    }
    for (int i = 0; i < MAX_UES; i++) free(rem[i]);
    free(acc); zmq_close(s);
    return NULL;
}

static double now_s(void) {
    struct timespec ts; clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec / 1e9;
}

int main(int argc, char **argv) {
    double stats_sec = 5.0;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--du-tx") && i + 1 < argc)            g_du_tx = argv[++i];
        else if (!strcmp(argv[i], "--du-rx-bind") && i + 1 < argc)  g_du_rx_bind = argv[++i];
        else if (!strcmp(argv[i], "--ue-dl-bind") && i + 1 < argc) {
            if (g_nue >= MAX_UES) { fprintf(stderr, "too many UEs (max %d)\n", MAX_UES); return 2; }
            g_ue_dl[g_nue++] = argv[++i];
        }
        else if (!strcmp(argv[i], "--ue-tx") && i + 1 < argc) {
            if (g_nue == 0) { fprintf(stderr, "--ue-tx must follow its --ue-dl-bind\n"); return 2; }
            g_ue_tx[g_nue - 1] = argv[++i];
        }
        else if (!strcmp(argv[i], "--stats-sec") && i + 1 < argc)   stats_sec = atof(argv[++i]);
        else { fprintf(stderr,
            "usage: %s --du-tx ADDR --du-rx-bind ADDR (--ue-dl-bind ADDR --ue-tx ADDR)...\n", argv[0]);
            return 2; }
    }
    if (!g_du_tx || !g_du_rx_bind || g_nue == 0) {
        fprintf(stderr, "missing required arguments\n"); return 2;
    }
    for (int i = 0; i < g_nue; i++) {
        if (!g_ue_tx[i]) { fprintf(stderr, "UE %d has --ue-dl-bind but no --ue-tx\n", i); return 2; }
    }

    signal(SIGINT, on_sig); signal(SIGTERM, on_sig);
    g_ctx = zmq_ctx_new();
    zmq_ctx_set(g_ctx, ZMQ_IO_THREADS, 4);

    for (int i = 0; i < g_nue; i++) { mq_init(&g_dl[i], Q_MSGS, Q_BYTES); mq_init(&g_ul[i], Q_MSGS, Q_BYTES); }

    printf("[broker] 1 cell <-> %d UE(s)\n", g_nue); fflush(stdout);

    pthread_t th[2 + 2 * MAX_UES]; int nth = 0;
    pthread_create(&th[nth++], NULL, dl_pump, NULL);
    pthread_create(&th[nth++], NULL, ul_serve, NULL);
    for (int i = 0; i < g_nue; i++) {
        pthread_create(&th[nth++], NULL, dl_serve, (void *)(intptr_t)i);
        pthread_create(&th[nth++], NULL, ul_pump,  (void *)(intptr_t)i);
    }

    double t0 = now_s(), prev = t0;
    unsigned long long pdl = 0, pul = 0;
    while (g_run) {
        usleep((useconds_t)(stats_sec * 1e6));
        double t = now_s(), dt = t - prev; prev = t;
        unsigned long long dl = atomic_load(&st_dl_bytes), ul = atomic_load(&st_ul_bytes);
        printf("[%6.0fs] DL %7.1f MB/s pulls=%llu dlserve=%llu,%llu | UL %7.1f MB/s serves=%llu | err=%llu\n",
               t - t0, (dl - pdl) / dt / 1e6, (unsigned long long)atomic_load(&st_dl_pulls),
               (unsigned long long)atomic_load(&st_dl_serves[0]),
               (unsigned long long)atomic_load(&st_dl_serves[g_nue > 1 ? 1 : 0]),
               (ul - pul) / dt / 1e6, (unsigned long long)atomic_load(&st_ul_serves),
               (unsigned long long)atomic_load(&st_err));
        fflush(stdout);
        pdl = dl; pul = ul;
    }

    for (int i = 0; i < g_nue; i++) { mq_close(&g_dl[i]); mq_close(&g_ul[i]); }
    usleep(200000);
    zmq_ctx_shutdown(g_ctx);
    for (int i = 0; i < nth; i++) pthread_join(th[i], NULL);
    zmq_ctx_term(g_ctx);
    printf("[broker] stopped\n");
    return 0;
}
