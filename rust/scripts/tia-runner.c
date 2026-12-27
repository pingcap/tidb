// Test runner of `tia.py record`: runs one instrumented test and appends the
// functions it executed to $TIA_OUT/<pid>.hits.
//
//   tia-runner BINARY ARGS... --exact TEST
//
// The coverage runtime writes its raw profile (tens of megabytes for the
// session tests) into an anonymous pipe: no profile reaches the disk, and macOS
// reports no file event for each write, as it does for a named one. A record is
// "kernel\tbinary id\ttest\tcount\n" and `count` 64-bit function name hashes;
// count -1 says the profile could not be read (the test aborted).
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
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

// Reads until the test and its children closed the pipe, or, when a child
// outlives the test, until the pipe is empty after the test ended.
static void *reader(void *unused) {
  struct pollfd p = {fd, POLLIN, 0};
  for (;;) {
    int last = done;
    if (poll(&p, 1, last ? 0 : 20) > 0) {
      if (cap - len < 1 << 20) buf = realloc(buf, cap = cap ? 2 * cap : 64 << 20);
      ssize_t n = read(fd, buf + len, cap - len);
      if (n > 0) len += n;
      else if (n == 0) return unused;
    } else if (last) {
      return unused;
    }
  }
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
  // The names after the counters are not needed, nor always there: the runtime
  // seeks over them, which a pipe cannot do.
  size_t end = counters + 8 * h[NUM_COUNTERS];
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
  // The rest, up to the next profile.
  while (end < len && !(len - end >= 8 && *(uint64_t *)(buf + end) == 0xff6c70726f667281ull)) end += 8;
  return end - at;
}

int main(int argc, char **argv) {
  const char *out = getenv("TIA_OUT"), *id = getenv("NEXTEST_BINARY_ID"), *kernel = getenv("TIDB_TEST_KERNEL"), *test = 0;
  int exact = 0;
  for (int i = 2; i < argc; i++) if (!strcmp(argv[i], "--exact")) exact = 1; else if (argv[i][0] != '-' && !test) test = argv[i];
  if (!out || !id || !exact || !test) { execv(argv[1], argv + 1); _exit(127); }
  char pipe_path[64], record[1024];
  snprintf(record, sizeof record, "%s/%d.hits", out, getpid());
  int ends[2];
  if (pipe(ends)) { perror("tia-runner: pipe"); return 127; }
  fd = ends[0];
  // A high descriptor, which no test expects to be free.
  int sink = fcntl(ends[1], F_DUPFD, 200);
  close(ends[1]);
  fcntl(fd, F_SETFD, FD_CLOEXEC);
  snprintf(pipe_path, sizeof pipe_path, "/dev/fd/%d", sink);
  pid_t child = fork();
  if (!child) {
    // A test under nextest closes every pipe it inherits (tidb-jemalloc), this
    // one too: close the strays here and let it believe it runs alone.
    for (int i = 3; i < 4096; i++) {
      struct stat st;
      if (i != sink && !fstat(i, &st) && S_ISFIFO(st.st_mode)) close(i);
    }
    unsetenv("NEXTEST_RUN_ID");
    setenv("LLVM_PROFILE_FILE", pipe_path, 1); execv(argv[1], argv + 1); _exit(127);
  }
  close(sink);
  pthread_t thread; pthread_create(&thread, 0, reader, 0);
  int status;
  while (waitpid(child, &status, 0) < 0 && errno == EINTR) {}
  done = 1;
  pthread_join(thread, 0);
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
