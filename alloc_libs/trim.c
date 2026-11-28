/* LD_PRELOAD helper: call malloc_trim(0) on SIGUSR1.
 *
 * Avoids attaching gdb to a live RAN. The handler runs inside the process, so
 * glibc trims its own arenas -- the documented reclaim path that
 * MALLOC_TRIM_THRESHOLD_ cannot reach (it only trims the top of the heap,
 * never holes in the middle). Writes the result to stderr so the caller can
 * see whether anything was returned.
 */
#define _GNU_SOURCE
#include <malloc.h>
#include <signal.h>
#include <unistd.h>
#include <string.h>

static void on_usr1(int sig) {
    (void)sig;
    int r = malloc_trim(0);
    const char *msg = r ? "[trim] malloc_trim(0) -> memory WAS released\n"
                        : "[trim] malloc_trim(0) -> nothing to release\n";
    ssize_t n = write(2, msg, strlen(msg));
    (void)n;
}

__attribute__((constructor))
static void setup(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_usr1;
    sa.sa_flags = SA_RESTART;
    sigaction(SIGUSR1, &sa, NULL);
    const char *m = "[trim] SIGUSR1 handler installed\n";
    ssize_t n = write(2, m, strlen(m));
    (void)n;
}
