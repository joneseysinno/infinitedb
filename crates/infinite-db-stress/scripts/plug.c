// A disk whose plug can be pulled. Everything under PLUG_DIR is mirrored to
// PLUG_SHADOW, but only what was fsynced: the mirror is what the disk holds
// after a power cut that loses every write nobody synced.
//   PLUG_AT=n      the process stops dead at its n-th fsync, rename, unlink
//                  or truncate, before doing it
//   PLUG_FAIL=n    the n-th fsync fails with EIO once. As on Linux, the bytes
//                  it should have written stay readable but never reach the
//                  disk, and the next fsync succeeds (PostgreSQL, 2018)
//   PLUG_PAGE=n    the page size for that, 4096. A log of one page is healed by
//                  the next append, so a small one stands in for large logs
//   PLUG_COUNT=f   write the number of operations to f at exit
// Renames, unlinks and truncates reach the mirror at once.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <libgen.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#define REAL(name) ({ static __typeof__(name) *f; if (!f) f = dlsym(RTLD_NEXT, #name); f; })

static pthread_mutex_t gate = PTHREAD_MUTEX_INITIALIZER;
static long ops, syncs;
struct hole { char path[PATH_MAX]; off_t from, to; struct hole *next; };
static struct hole *holes;

static long asked(const char *name) { const char *v = getenv(name); return v ? atol(v) : 0; }

__attribute__((destructor)) static void count(void) {
  const char *to = getenv("PLUG_COUNT");
  if (!to) return;
  FILE *f = fopen(to, "w");
  if (f) { fprintf(f, "%ld %ld\n", ops, syncs); fclose(f); }
}

// The mirror's name for path, or 0 when it is not under PLUG_DIR.
static int mirror(const char *path, char *out) {
  const char *dir = getenv("PLUG_DIR"), *shadow = getenv("PLUG_SHADOW");
  if (!dir || !shadow || strncmp(path, dir, strlen(dir))) return 0;
  snprintf(out, PATH_MAX, "%s%s", shadow, path + strlen(dir));
  return 1;
}
static int name_of(int fd, char *out) {
  char link[64]; snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
  ssize_t n = readlink(link, out, PATH_MAX - 1);
  if (n < 0) return 0;
  out[n] = 0; return out[0] == '/';
}
static void parents(const char *path) {
  char p[PATH_MAX]; snprintf(p, sizeof p, "%s", path);
  for (char *s = p + 1; *s; s++) if (*s == '/') { *s = 0; mkdir(p, 0755); *s = '/'; }
}
static void step(void) { ops++; long at = asked("PLUG_AT"); if (at && ops >= at) _exit(137); }
static void forget(const char *path, off_t from) {
  for (struct hole *h = holes; h; h = h->next)
    if (!strcmp(h->path, path) && from < h->to) h->to = from > h->from ? from : h->from;
}
// A write makes its whole pages dirty, so they get to the disk after all.
static void heal(const char *path, off_t from, off_t to) {
  long page = asked("PLUG_PAGE"); if (!page) page = 4096;
  from -= from % page; to += (page - to % page) % page;
  for (struct hole *h = holes; h; h = h->next) {
    if (strcmp(h->path, path) || to <= h->from || from >= h->to) continue;
    if (from <= h->from) h->from = to < h->to ? to : h->to;
    else {
      if (to < h->to) {
        struct hole *rest = calloc(1, sizeof *rest);
        *rest = *h; rest->from = to; h->next = rest;
      }
      h->to = from;
    }
  }
}
static off_t size_of(const char *path) { struct stat s; return stat(path, &s) ? 0 : s.st_size; }

static void keep(const char *path, const char *shadow) {
  parents(shadow);
  char tmp[PATH_MAX + 8]; snprintf(tmp, sizeof tmp, "%s.plug", shadow);
  int in = open(path, O_RDONLY | O_CLOEXEC), out = open(tmp, O_CREAT | O_TRUNC | O_WRONLY | O_CLOEXEC, 0644);
  if (in < 0 || out < 0) { if (in >= 0) close(in); if (out >= 0) close(out); return; }
  char *buf = malloc(1 << 20); off_t at = 0; ssize_t n;
  while ((n = read(in, buf, 1 << 20)) > 0) {
    for (struct hole *h = holes; h; h = h->next) if (!strcmp(h->path, path))
      for (off_t i = h->from > at ? h->from : at; i < h->to && i < at + n; i++) buf[i - at] = 0;
    if (REAL(write)(out, buf, n) != n) abort();
    at += n;
  }
  free(buf); close(in); close(out);
  REAL(rename)(tmp, shadow);
}

static int synced(int fd, int (*real)(int)) {
  char path[PATH_MAX], shadow[PATH_MAX]; struct stat s;
  if (!name_of(fd, path) || !mirror(path, shadow) || fstat(fd, &s)) return real(fd);
  pthread_mutex_lock(&gate);
  step(); syncs++;
  int result = 0;
  if (S_ISREG(s.st_mode)) {
    long fail = asked("PLUG_FAIL");
    if (fail && syncs == fail) {
      struct hole *h = calloc(1, sizeof *h);
      snprintf(h->path, sizeof h->path, "%s", path);
      h->from = size_of(shadow); h->to = s.st_size; h->next = holes; holes = h;
      if (getenv("PLUG_SAY")) dprintf(2, "fsync %ld of %s fails: bytes %ld to %ld\n", syncs, path, (long)h->from, (long)h->to);
      errno = EIO; result = -1;
    } else keep(path, shadow);
  } else { parents(shadow); mkdir(shadow, 0755); }
  pthread_mutex_unlock(&gate);
  return result;
}
int fsync(int fd) { return synced(fd, REAL(fsync)); }
int fdatasync(int fd) { return synced(fd, REAL(fdatasync)); }

int rename(const char *from, const char *to) {
  char a[PATH_MAX], b[PATH_MAX];
  if (!mirror(from, a) || !mirror(to, b)) return REAL(rename)(from, to);
  pthread_mutex_lock(&gate); step();
  int r = REAL(rename)(from, to), e = errno;
  if (!r) {
    forget(to, 0);
    for (struct hole *h = holes; h; h = h->next) if (!strcmp(h->path, from)) strcpy(h->path, to);
    parents(b);
    // A file renamed before it was synced is there and empty.
    if (REAL(rename)(a, b)) close(open(b, O_CREAT | O_TRUNC | O_WRONLY, 0644));
  }
  pthread_mutex_unlock(&gate); errno = e; return r;
}
int unlink(const char *path) {
  char a[PATH_MAX];
  if (!mirror(path, a)) return REAL(unlink)(path);
  pthread_mutex_lock(&gate); step();
  int r = REAL(unlink)(path), e = errno;
  if (!r) { forget(path, 0); REAL(unlink)(a); }
  pthread_mutex_unlock(&gate); errno = e; return r;
}
int ftruncate64(int fd, off64_t len) {
  char path[PATH_MAX], a[PATH_MAX];
  int (*real)(int, off64_t) = REAL(ftruncate64);
  if (!name_of(fd, path) || !mirror(path, a)) return real(fd, len);
  pthread_mutex_lock(&gate); step();
  int r = real(fd, len), e = errno;
  if (!r) { forget(path, len); if (size_of(a) > len) { int f = open(a, O_WRONLY | O_CLOEXEC); if (f >= 0) { real(f, len); close(f); } } }
  pthread_mutex_unlock(&gate); errno = e; return r;
}
ssize_t write(int fd, const void *buf, size_t n) {
  char path[PATH_MAX];
  if (!holes || !name_of(fd, path)) return REAL(write)(fd, buf, n);
  pthread_mutex_lock(&gate);
  ssize_t r = REAL(write)(fd, buf, n); int e = errno;
  if (r > 0) { off_t end = lseek(fd, 0, SEEK_CUR); heal(path, end - r, end); }
  pthread_mutex_unlock(&gate); errno = e; return r;
}
int open64(const char *path, int flags, ...) {
  va_list more; va_start(more, flags); mode_t mode = va_arg(more, mode_t); va_end(more);
  int fd = REAL(open64)(path, flags, mode);
  if (fd >= 0 && flags & O_TRUNC) {
    int e = errno; pthread_mutex_lock(&gate); forget(path, 0); pthread_mutex_unlock(&gate); errno = e;
  }
  return fd;
}
int ftruncate(int fd, off_t len) { return ftruncate64(fd, len); }
