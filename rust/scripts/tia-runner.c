// Test runner of `tia.py record`: runs one instrumented test and appends the
// functions it executed to $TIA_OUT/<pid>.hits.
//
//   tia-runner BINARY ARGS... --exact TEST
//
// The coverage runtime writes its raw profile (tens of megabytes for the
// session tests) into a pipe, so no profile reaches the disk. A record is
// "kernel\tbinary id\ttest\tcount\n" and `count` 64-bit function name hashes;
// count -1 says the profile could not be read (the test aborted).
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

static char *buf;
static size_t len, cap;
static int fd;
static volatile int done;

static void drain(void) {
  for (;;) {
    if (cap - len < 1 << 20) buf = realloc(buf, cap = cap ? 2 * cap : 64 << 20);
    ssize_t n = read(fd, buf + len, cap - len);
    if (n > 0) { len += n; continue; }
    if (n < 0 && errno == EINTR) continue;
    return;
  }
}

static void *reader(void *unused) {
  while (!done) { drain(); usleep(500); }
  drain();
  return unused;
}

// InstrProfData.inc, raw version 11 (LLVM 23).
enum { MAGIC, VERSION, BINARY_IDS, NUM_DATA, PAD_COUNTERS, NUM_COUNTERS, PAD_AFTER_COUNTERS, NUM_BITMAP, PAD_AFTER_BITMAP,
       NUM_UNIFORM, PAD_AFTER_UNIFORM, UNIFORM_DELTA, NAMES_SIZE, COUNTERS_DELTA, BITMAP_DELTA, NAMES_DELTA, NUM_VTABLES,
       VNAMES_SIZE, KIND_LAST, HEADER };
struct data { uint64_t name, hash, counters, uniform, bitmap, function, values; uint32_t num_counters; uint16_t sites[3], wave; uint32_t num_bitmap; };

static uint64_t *hits; static size_t nhits, chits;

// One raw profile at `at`; its size, or 0 when it is not one.
static size_t profile(size_t at) {
  if (len - at < 8 * HEADER) return 0;
  uint64_t h[HEADER]; memcpy(h, buf + at, sizeof h);
  if (h[MAGIC] != 0xff6c70726f667281ull || (h[VERSION] & 0xffffffff) != 11) return 0;
  size_t data = at + 8 * HEADER + h[BINARY_IDS], counters = data + h[NUM_DATA] * sizeof(struct data) + h[PAD_COUNTERS];
  size_t end = counters + 8 * h[NUM_COUNTERS] + h[PAD_AFTER_COUNTERS] + h[NUM_BITMAP] + h[PAD_AFTER_BITMAP] + 8 * h[NUM_UNIFORM] +
               h[PAD_AFTER_UNIFORM] + ((h[NAMES_SIZE] + 7) & ~7ull);
  if (end > len) return 0;
  for (uint64_t i = 0; i < h[NUM_DATA]; i++) {
    struct data d; memcpy(&d, buf + data + i * sizeof d, sizeof d);
    uint64_t offset = d.counters - (h[COUNTERS_DELTA] - i * sizeof d);
    if (offset + 8ull * d.num_counters > 8 * h[NUM_COUNTERS]) return 0;
    uint64_t *c = (uint64_t *)(buf + counters + offset), any = 0;
    for (uint32_t k = 0; k < d.num_counters; k++) any |= c[k];
    if (!any) continue;
    if (nhits == chits) hits = realloc(hits, 8 * (chits = chits ? 2 * chits : 1 << 16));
    hits[nhits++] = d.name;
  }
  // Value data, if any, up to the next profile.
  while (end < len && !(len - end >= 8 && *(uint64_t *)(buf + end) == 0xff6c70726f667281ull)) end += 8;
  return end - at;
}

int main(int argc, char **argv) {
  const char *out = getenv("TIA_OUT"), *id = getenv("NEXTEST_BINARY_ID"), *kernel = getenv("TIDB_TEST_KERNEL"), *test = 0;
  int exact = 0;
  for (int i = 2; i < argc; i++) if (!strcmp(argv[i], "--exact")) exact = 1; else if (argv[i][0] != '-' && !test) test = argv[i];
  if (!out || !id || !exact || !test) { execv(argv[1], argv + 1); _exit(127); }
  char pipe_path[1024], record[1024];
  snprintf(pipe_path, sizeof pipe_path, "%s/%d.pipe", out, getpid());
  snprintf(record, sizeof record, "%s/%d.hits", out, getpid());
  mkfifo(pipe_path, 0600);
  fd = open(pipe_path, O_RDWR | O_NONBLOCK);
  fcntl(fd, F_SETFD, FD_CLOEXEC);
  pid_t child = fork();
  if (!child) { setenv("LLVM_PROFILE_FILE", pipe_path, 1); execv(argv[1], argv + 1); _exit(127); }
  pthread_t thread; pthread_create(&thread, 0, reader, 0);
  int status;
  while (waitpid(child, &status, 0) < 0 && errno == EINTR) {}
  done = 1;
  pthread_join(thread, 0);
  unlink(pipe_path);
  long count = 0;
  for (size_t at = 0, n; at < len; at += n) if (!(n = profile(at))) { count = -1; break; }
  if (!len) count = -1;
  if (count == 0) count = nhits;
  FILE *f = fopen(record, "a");
  fprintf(f, "%s\t%s\t%s\t%ld\n", kernel && *kernel ? kernel : "classic", id, test, count);
  if (count > 0) fwrite(hits, 8, count, f);
  fclose(f);
  if (WIFSIGNALED(status)) { signal(WTERMSIG(status), SIG_DFL); kill(getpid(), WTERMSIG(status)); }
  return WEXITSTATUS(status);
}
