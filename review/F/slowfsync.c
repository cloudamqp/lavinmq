// LD_PRELOAD shim: delays fsync()/fdatasync() of files whose path contains
// SLOWFSYNC_MATCH (default ".raft_state") or of directories (the raft state dir
// fsync, only the directory SLOWFSYNC_DIR), by SLOWFSYNC_MS milliseconds read from the file SLOWFSYNC_CTL (so the
// delay can be changed at runtime; missing/empty file = no delay).
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <sys/stat.h>

static int delay_ms(void) {
  const char *ctl = getenv("SLOWFSYNC_CTL");
  if (!ctl) return 0;
  FILE *f = fopen(ctl, "r");
  if (!f) return 0;
  int ms = 0;
  if (fscanf(f, "%d", &ms) != 1) ms = 0;
  fclose(f);
  return ms;
}

static void maybe_delay(int fd) {
  char p[64], target[4096];
  snprintf(p, sizeof p, "/proc/self/fd/%d", fd);
  ssize_t n = readlink(p, target, sizeof target - 1);
  if (n <= 0) return;
  target[n] = 0;
  const char *m = getenv("SLOWFSYNC_MATCH");
  if (!m) m = ".raft_state";
  struct stat st;
  int isdir = fstat(fd, &st) == 0 && S_ISDIR(st.st_mode);
  const char *dm = getenv("SLOWFSYNC_DIR");
  if (strstr(target, m) || (isdir && dm && strcmp(target, dm) == 0)) {
    int ms = delay_ms();
    if (ms > 0) {
      struct timespec ts = {ms / 1000, (ms % 1000) * 1000000L};
      nanosleep(&ts, NULL);
    }
  }
}

int fsync(int fd) {
  static int (*real)(int) = NULL;
  if (!real) real = dlsym(RTLD_NEXT, "fsync");
  maybe_delay(fd);
  return real(fd);
}

int fdatasync(int fd) {
  static int (*real)(int) = NULL;
  if (!real) real = dlsym(RTLD_NEXT, "fdatasync");
  maybe_delay(fd);
  return real(fd);
}
