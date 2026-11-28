/*
 * zmq_broker_sync -- multiplex N srsue onto ONE srsRAN DU cell, synchronously.
 *
 * Why synchronous
 * ---------------
 * The first design used pump threads feeding queues. It moved 163 MB/s cleanly
 * and the downlink reached both UEs, but NO UE could complete random access --
 * not even a single one, while a direct srsue<->DU link attached immediately
 * (c-rnti=0x4601, RRC Connected). The cause is latency, not throughput: a UE
 * derives its PRACH transmit instant from the downlink it received, so any
 * delay the broker inserts shows up as timing advance at the DU. PRACH format 0
 * tolerates roughly a 100 us cyclic prefix; two 0.5 ms bursts of queueing is an
 * order of magnitude past that, so the preamble never lands in the detector's
 * search window.
 *
 * This version therefore holds NO signal at all. Every request is serviced by
 * fetching from the peer on demand, so the added delay is one extra RPC hop per
 * direction (~tens of microseconds) instead of milliseconds.
 *
 * Protocol (srsRAN sources): cf_t = complex<float>, 8 B. A 1-byte request is
 * answered by a variable-length burst.
 *   DU TX : ZMQ_REP , binds    -- downlink source
 *   DU RX : ZMQ_REQ , connects -- uplink sink
 *   UE RX : ZMQ_REQ , connects -- downlink sink
 *   UE TX : ZMQ_REP , binds    -- uplink source
 *
 * Downlink is BROADCAST: every UE on a cell hears the same waveform, so one DU
 * burst is handed to each UE exactly once. A generation counter enforces that --
 * a UE that asks again before its peers have taken the current burst waits,
 * which keeps every UE on a bit-identical sample sequence. Divergent sample
 * streams desynchronise the UEs' uplinks and the sum stops correlating.
 *
 * Uplink is SUMMED: the UEs' transmissions superpose in the air, and adding
 * complex baseband is the right model of that.
 *
 * Build: gcc -O3 -march=native -o zmq_broker_sync zmq_broker_sync.c -lzmq -lpthread
 */

#define _GNU_SOURCE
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

#define MAX_UES      16
#define SAMPLE_BYTES 8
#define MAX_MSG      (4u << 20)

static void *g_ctx;
static volatile sig_atomic_t g_run = 1;
static int g_nue;
static char *g_du_tx, *g_du_rx_bind, *g_ue_dl[MAX_UES], *g_ue_tx[MAX_UES];

/* ---- shared downlink burst, one generation at a time ---- */
static pthread_mutex_t dl_m = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  dl_cv = PTHREAD_COND_INITIALIZER;
static uint8_t *dl_cur;              /* current burst                        */
static size_t   dl_len;
static uint64_t dl_gen;              /* bumped once per DU burst             */
static int      dl_taken;            /* how many UEs took this generation    */
static void    *dl_req_sock;         /* REQ to the DU's TX; dl_m serialises  */

static atomic_ullong st_dl_bytes, st_ul_bytes, st_dl_gen, st_ul_serves, st_err;

/* Samples in the most recent downlink burst. A radio's transmit and receive
 * chains advance together, so the uplink reply must be the SAME length as the
 * downlink burst for that slot. Summing min(available) instead locked the sum
 * to the shorter UE's bursts and the DU ended up reading roughly twice as often
 * in half-size pieces (serves=91185 vs bursts=49052 with two UEs, against
 * 47136/39737 with one), so its receive timeline stopped tracking its transmit
 * timeline and no UE could complete random access. */
static atomic_size_t g_dl_samples;

static void on_sig(int s) { (void)s; g_run = 0; }

static void *mk_sock(int type, const char *addr, int bind) {
    void *s = zmq_socket(g_ctx, type);
    if (!s) return NULL;
    /* Generous: blocking IS the correct behaviour here -- the peer simply has
       not produced samples yet. A short timeout leaves a REQ socket stranded
       mid-exchange, and every later send then fails with EFSM forever. */
    int linger = 0, to = 10000;
    zmq_setsockopt(s, ZMQ_LINGER, &linger, sizeof(linger));
    zmq_setsockopt(s, ZMQ_RCVTIMEO, &to, sizeof(to));
    int rc = bind ? zmq_bind(s, addr) : zmq_connect(s, addr);
    if (rc) { fprintf(stderr, "[broker] %s %s failed: %s\n", bind ? "bind" : "connect",
                      addr, zmq_strerror(zmq_errno())); zmq_close(s); return NULL; }
    return s;
}

/* Serve one UE's downlink.
 *
 * Every UE on a cell must see a bit-identical sample sequence, so one DU burst
 * is handed to each UE exactly once before the next is fetched. Nothing is
 * buffered: the UE sees the burst as soon as the DU emits it. */
static void *dl_serve(void *arg) {
    int idx = (int)(intptr_t)arg;
    void *s = mk_sock(ZMQ_REP, g_ue_dl[idx], 1);
    if (!s) { g_run = 0; return NULL; }
    printf("[DL%d] REP at %s\n", idx, g_ue_dl[idx]); fflush(stdout);

    uint64_t my_gen = 0;
    uint8_t  req;
    uint8_t *local = malloc(MAX_MSG);
    while (g_run) {
        int n = zmq_recv(s, &req, 1, 0);
        if (n < 0) { if (zmq_errno() == EAGAIN) continue; break; }

        pthread_mutex_lock(&dl_m);
        while (g_run && my_gen == dl_gen && dl_taken < g_nue && dl_gen != 0) {
            struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts);
            ts.tv_nsec += 2000000; if (ts.tv_nsec >= 1000000000) { ts.tv_sec++; ts.tv_nsec -= 1000000000; }
            pthread_cond_timedwait(&dl_cv, &dl_m, &ts);
        }
        if (my_gen == dl_gen) {
            uint8_t r = 0;
            n = -1;
            if (zmq_send(dl_req_sock, &r, 1, 0) >= 0)
                n = zmq_recv(dl_req_sock, dl_cur, MAX_MSG, 0);
            if (n < 0) {
                atomic_fetch_add(&st_err, 1);
                zmq_close(dl_req_sock);
                dl_req_sock = mk_sock(ZMQ_REQ, g_du_tx, 0);
                if (!dl_req_sock) { pthread_mutex_unlock(&dl_m); g_run = 0; break; }
                n = 0;
            }
            dl_len = n > 0 ? (size_t)n : 0;
            if (dl_len) atomic_store(&g_dl_samples, dl_len / sizeof(float));
            dl_gen++; dl_taken = 0;
            atomic_fetch_add(&st_dl_gen, 1);
            atomic_fetch_add(&st_dl_bytes, dl_len);
            pthread_cond_broadcast(&dl_cv);
        }
        size_t len = dl_len;
        memcpy(local, dl_cur, len);
        my_gen = dl_gen;
        dl_taken++;
        pthread_cond_broadcast(&dl_cv);
        pthread_mutex_unlock(&dl_m);

        if (zmq_send(s, local, len, 0) < 0) break;
    }
    free(local); zmq_close(s);
    return NULL;
}

/* Serve the DU's uplink: one burst from every UE, SUMMED.
 *
 * Each UE is pulled by its own thread so the fetches overlap. Pulling them in
 * sequence made the uplink run at half the downlink rate with two UEs
 * (bursts=48195 vs serves=26023), and the DU's transmit and receive timelines
 * then drifted apart far enough that a second UE could never complete random
 * access -- the first one, already attached, was unaffected.
 *
 * Exactly one burst is held per UE: enough to overlap the fetches, too little
 * to add meaningful latency. A barrier keeps the UEs in lockstep, and leftover
 * samples are carried so a short burst from one UE never slides the streams out
 * of sample alignment. */
typedef struct {
    int      idx;
    void    *sock;
    uint8_t *buf;
    size_t   len;
    int      ready, want, live;
    pthread_mutex_t m;
    pthread_cond_t  cv;
} ulfetch_t;

static ulfetch_t g_uf[MAX_UES];

static void *ul_fetch_thread(void *arg) {
    ulfetch_t *f = (ulfetch_t *)arg;
    uint8_t r = 0;
    while (g_run) {
        pthread_mutex_lock(&f->m);
        while (g_run && (!f->want || f->ready)) {
            struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts);
            ts.tv_nsec += 2000000; if (ts.tv_nsec >= 1000000000) { ts.tv_sec++; ts.tv_nsec -= 1000000000; }
            pthread_cond_timedwait(&f->cv, &f->m, &ts);
        }
        pthread_mutex_unlock(&f->m);
        if (!g_run) break;

        int k = -1;
        if (zmq_send(f->sock, &r, 1, 0) >= 0) k = zmq_recv(f->sock, f->buf, MAX_MSG, 0);
        int alive = 1;
        if (k < 0) {
            /* peer absent or wedged: rebuild and mark it not live, so the
               summing loop skips it instead of waiting for it */
            atomic_fetch_add(&st_err, 1);
            zmq_close(f->sock);
            f->sock = mk_sock(ZMQ_REQ, g_ue_tx[f->idx], 0);
            if (!f->sock) { g_run = 0; break; }
            k = 0; alive = 0;
        }
        pthread_mutex_lock(&f->m);
        f->live = alive; f->len = (size_t)k; f->ready = 1;
        pthread_cond_broadcast(&f->cv);
        pthread_mutex_unlock(&f->m);
    }
    return NULL;
}

static void *ul_serve(void *arg) {
    (void)arg;
    void *rep = mk_sock(ZMQ_REP, g_du_rx_bind, 1);
    if (!rep) { g_run = 0; return NULL; }

    pthread_t th[MAX_UES];
    for (int i = 0; i < g_nue; i++) {
        g_uf[i].idx = i;
        g_uf[i].sock = mk_sock(ZMQ_REQ, g_ue_tx[i], 0);
        if (!g_uf[i].sock) { g_run = 0; return NULL; }
        g_uf[i].buf = malloc(MAX_MSG);
        g_uf[i].len = 0; g_uf[i].ready = 0; g_uf[i].want = 1; g_uf[i].live = 0;
        pthread_mutex_init(&g_uf[i].m, NULL);
        pthread_cond_init(&g_uf[i].cv, NULL);
        pthread_create(&th[i], NULL, ul_fetch_thread, &g_uf[i]);
    }
    printf("[UL ] REP at %s (%d UE pulled in parallel)\n", g_du_rx_bind, g_nue); fflush(stdout);

    /* Per-UE sample accumulators, in FLOATS. Bursts from a UE are appended
     * here until every UE can supply a full downlink-sized block, which is then
     * summed and handed to the DU. This keeps uplink and downlink exactly
     * one-for-one in both count and length. */
    float  *acc_ue[MAX_UES]; size_t have[MAX_UES];
    for (int i = 0; i < MAX_UES; i++) { acc_ue[i] = malloc(MAX_MSG * 2); have[i] = 0; }
    float  *acc = malloc(MAX_MSG * 2);
    uint8_t req;

    while (g_run) {
        int n = zmq_recv(rep, &req, 1, 0);
        if (n < 0) { if (zmq_errno() == EAGAIN) continue; break; }

        size_t target = atomic_load(&g_dl_samples);
        if (target == 0) { if (zmq_send(rep, acc, 0, 0) < 0) break; atomic_fetch_add(&st_ul_serves, 1); continue; }
        if (target * sizeof(float) > MAX_MSG) target = MAX_MSG / sizeof(float);

        /* top every UE up to a full block */
        int stalled = 0;
        while (g_run && !stalled) {
            int short_of = 0;
            for (int i = 0; i < g_nue; i++) if (have[i] < target) short_of = 1;
            if (!short_of) break;
            for (int i = 0; i < g_nue; i++) {
                if (have[i] >= target) continue;
                pthread_mutex_lock(&g_uf[i].m);
                int waited = 0;
                while (g_run && !g_uf[i].ready && waited < 50) {
                    struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts);
                    ts.tv_nsec += 1000000; if (ts.tv_nsec >= 1000000000) { ts.tv_sec++; ts.tv_nsec -= 1000000000; }
                    pthread_cond_timedwait(&g_uf[i].cv, &g_uf[i].m, &ts);
                    waited++;
                }
                if (g_uf[i].ready) {
                    size_t f = g_uf[i].len / sizeof(float);
                    if (f && (have[i] + f) * sizeof(float) <= MAX_MSG * 2) {
                        memcpy(acc_ue[i] + have[i], g_uf[i].buf, g_uf[i].len);
                        have[i] += f;
                    }
                    g_uf[i].ready = 0;
                    pthread_cond_broadcast(&g_uf[i].cv);
                } else {
                    stalled = 1;          /* peer not producing: give up this round */
                }
                pthread_mutex_unlock(&g_uf[i].m);
            }
        }
        if (!g_run) break;

        size_t take = target;
        for (int i = 0; i < g_nue; i++) if (have[i] < take) take = have[i];
        if (take == 0) { if (zmq_send(rep, acc, 0, 0) < 0) break; atomic_fetch_add(&st_ul_serves, 1); continue; }

        memcpy(acc, acc_ue[0], take * sizeof(float));
        for (int i = 1; i < g_nue; i++)
            for (size_t j = 0; j < take; j++) acc[j] += acc_ue[i][j];

        for (int i = 0; i < g_nue; i++) {
            size_t left = have[i] - take;
            if (left) memmove(acc_ue[i], acc_ue[i] + take, left * sizeof(float));
            have[i] = left;
        }

        size_t nb = take * sizeof(float);
        if (zmq_send(rep, acc, nb, 0) < 0) break;
        atomic_fetch_add(&st_ul_serves, 1);
        atomic_fetch_add(&st_ul_bytes, nb);
    }
    for (int i = 0; i < MAX_UES; i++) free(acc_ue[i]);
    free(acc); zmq_close(rep);
    return NULL;
}

static double now_s(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec + t.tv_nsec / 1e9; }

int main(int argc, char **argv) {
    double stats_sec = 5.0;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--du-tx") && i + 1 < argc) g_du_tx = argv[++i];
        else if (!strcmp(argv[i], "--du-rx-bind") && i + 1 < argc) g_du_rx_bind = argv[++i];
        else if (!strcmp(argv[i], "--ue-dl-bind") && i + 1 < argc) {
            if (g_nue >= MAX_UES) { fprintf(stderr, "too many UEs\n"); return 2; }
            g_ue_dl[g_nue++] = argv[++i];
        } else if (!strcmp(argv[i], "--ue-tx") && i + 1 < argc) {
            if (!g_nue) { fprintf(stderr, "--ue-tx must follow --ue-dl-bind\n"); return 2; }
            g_ue_tx[g_nue - 1] = argv[++i];
        } else if (!strcmp(argv[i], "--stats-sec") && i + 1 < argc) stats_sec = atof(argv[++i]);
        else { fprintf(stderr, "usage: %s --du-tx A --du-rx-bind A (--ue-dl-bind A --ue-tx A)...\n", argv[0]); return 2; }
    }
    if (!g_du_tx || !g_du_rx_bind || !g_nue) { fprintf(stderr, "missing args\n"); return 2; }
    for (int i = 0; i < g_nue; i++) if (!g_ue_tx[i]) { fprintf(stderr, "UE %d missing --ue-tx\n", i); return 2; }

    signal(SIGINT, on_sig); signal(SIGTERM, on_sig);
    g_ctx = zmq_ctx_new();
    zmq_ctx_set(g_ctx, ZMQ_IO_THREADS, 4);

    dl_cur = malloc(MAX_MSG);
    dl_req_sock = mk_sock(ZMQ_REQ, g_du_tx, 0);
    if (!dl_req_sock) return 1;
    printf("[broker-sync] 1 cell <-> %d UE(s), zero buffering\n", g_nue);
    printf("[DL ] REQ -> %s\n", g_du_tx); fflush(stdout);

    pthread_t th[1 + MAX_UES]; int nth = 0;
    pthread_create(&th[nth++], NULL, ul_serve, NULL);
    for (int i = 0; i < g_nue; i++) pthread_create(&th[nth++], NULL, dl_serve, (void *)(intptr_t)i);

    double t0 = now_s(), prev = t0; unsigned long long pdl = 0, pul = 0;
    while (g_run) {
        usleep((useconds_t)(stats_sec * 1e6));
        double t = now_s(), dt = t - prev; prev = t;
        unsigned long long dl = atomic_load(&st_dl_bytes), ul = atomic_load(&st_ul_bytes);
        printf("[%6.0fs] DL %7.1f MB/s bursts=%llu | UL %7.1f MB/s serves=%llu | err=%llu\n",
               t - t0, (dl - pdl) / dt / 1e6, (unsigned long long)atomic_load(&st_dl_gen),
               (ul - pul) / dt / 1e6, (unsigned long long)atomic_load(&st_ul_serves),
               (unsigned long long)atomic_load(&st_err));
        fflush(stdout);
        pdl = dl; pul = ul;
    }
    zmq_ctx_shutdown(g_ctx);
    for (int i = 0; i < nth; i++) pthread_join(th[i], NULL);
    zmq_ctx_term(g_ctx);
    return 0;
}
