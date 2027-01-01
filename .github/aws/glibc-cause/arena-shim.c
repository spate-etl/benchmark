/* LD_PRELOAD probe for glibc malloc arenas. Counts, for each thread, how often
 * malloc, realloc and free touch a chunk of the thread's own arena or of
 * another one. It changes no allocation. Cells that load it are never timed.
 *
 * Layout facts used (glibc 2.26 to 2.41, 64-bit): the word before a chunk's
 * memory is its size with three flag bits (2 = mmapped, 4 = not the main
 * arena), and a non-main chunk's 64 MiB-aligned heap starts with the address of
 * its arena. See arena-shim-test.c for the check. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <execinfo.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <unistd.h>

#define MAXT 512
#define HEAP_MASK (~((uintptr_t)(64UL << 20) - 1))
#define MMAPPED ((uintptr_t)1)
#define MAIN ((uintptr_t)2)

/* Sizes: the tcache holds requests up to 1032 bytes. */
enum { SMALL, LARGE, NSIZE };
struct rec {
  _Atomic int tid;
  _Atomic uintptr_t own;
  _Atomic uint64_t m_own[NSIZE], m_for[NSIZE];
  _Atomic uint64_t r_own[NSIZE], r_for[NSIZE], r_mmap;
  _Atomic uint64_t f_own[NSIZE], f_for[NSIZE];
  _Atomic uintptr_t last_for; /* arena of the last foreign realloc */
  char name[16];
} __attribute__((aligned(128)));

static struct rec recs[MAXT];
static _Atomic int nrec;
static __thread struct rec *me __attribute__((tls_model("initial-exec")));
static __thread int busy __attribute__((tls_model("initial-exec")));
static void *(*r_malloc)(size_t);
static void *(*r_realloc)(void *, size_t);
static void (*r_free)(void *);

static inline uintptr_t arena_of(void *p) {
  size_t sz = ((size_t *)p)[-1];
  if (sz & 2) return MMAPPED;
  if (!(sz & 4)) return MAIN;
  return *(uintptr_t *)((uintptr_t)p & HEAP_MASK);
}
static inline size_t usable(void *p) { return (((size_t *)p)[-1] & ~(size_t)7) - 8; }
static inline int cls(void *p) {
  return ((((size_t *)p)[-1] & ~(size_t)7) - 8) > 1032 ? LARGE : SMALL;
}
#define INC(x) atomic_store_explicit(&(x), atomic_load_explicit(&(x), memory_order_relaxed) + 1, memory_order_relaxed)

static void resolve(void) {
  r_malloc = dlsym(RTLD_NEXT, "malloc");
  r_realloc = dlsym(RTLD_NEXT, "realloc");
  r_free = dlsym(RTLD_NEXT, "free");
}

/* A request above the tcache limit and below the mmap threshold is served by
 * the thread's own arena. */
static struct rec *enter(void) {
  if (me) return me;
  int i = atomic_fetch_add(&nrec, 1);
  if (i >= MAXT) return NULL;
  struct rec *r = &recs[i];
  void *p = r_malloc(65536);
  if (p) {
    atomic_store(&r->own, arena_of(p));
    r_free(p);
  }
  atomic_store(&r->tid, (int)syscall(SYS_gettid));
  me = r;
  return r;
}

/* The first foreign chunks a thread frees in the size class a Vec of events
 * starts in (usable size 360), with the stack that freed each. */
#define WATCH 360
static __thread int seeds __attribute__((tls_model("initial-exec")));
static __thread int state __attribute__((tls_model("initial-exec")));
static __thread int flips __attribute__((tls_model("initial-exec")));
static void seed(struct rec *r, size_t u, uintptr_t a, const char *how) {
  if (u != WATCH || seeds >= 3) return;
  seeds++;
  void *ip[24];
  int n = backtrace(ip, 24);
  char b[2048];
  int len = snprintf(b, sizeof b, "SEED\t%s\t%d\t%d\t%lx\t%lu", how, atomic_load(&r->tid), seeds, (long)a,
    atomic_load(&r->r_own[0]) + atomic_load(&r->r_for[0]));
  for (int i = 1; i < n && len < (int)sizeof b - 64; i++) {
    Dl_info d;
    if (dladdr(ip[i], &d) && d.dli_fbase)
      len += snprintf(b + len, sizeof b - len, "\t%s+0x%lx", strrchr(d.dli_fname, '/') ? strrchr(d.dli_fname, '/') + 1 : d.dli_fname,
        (long)((char *)ip[i] - (char *)d.dli_fbase));
  }
  b[len++] = '\n';
  if (write(2, b, len) < 0) return;
}

void *malloc(size_t n) {
  if (!r_malloc) resolve();
  void *p = r_malloc(n);
  if (busy || !p) return p;
  busy = 1;
  struct rec *r = enter();
  if (r) {
    uintptr_t a = arena_of(p);
    if (a != MMAPPED) {
      int c = cls(p);
      if (a == r->own) INC(r->m_own[c]); else INC(r->m_for[c]);
      if (a != r->own) seed(r, usable(p), a, "malloc");
    }
  }
  busy = 0;
  return p;
}
void *realloc(void *o, size_t n) {
  if (!r_realloc) resolve();
  if (!o || busy) return r_realloc(o, n);
  busy = 1;
  struct rec *r = enter();
  uintptr_t a = arena_of(o);
  size_t u = usable(o);
  if (r) {
    int c = cls(o);
    if (a == MMAPPED) INC(r->r_mmap);
    else if (a == r->own) INC(r->r_own[c]);
    else { INC(r->r_for[c]); atomic_store_explicit(&r->last_for, a, memory_order_relaxed); }
  }
  void *p = r_realloc(o, n);
  /* glibc splits what it does not need off a grown or moved chunk and frees the
   * rest, which also lands in this thread's cache. */
  if (r && p && a != MMAPPED && a != r->own && arena_of(p) == a) {
    size_t v = usable(p);
    if (usable((char *)p + v + 8) == WATCH) {
      char how[48];
      snprintf(how, sizeof how, "split:%lu->%lu:%s", u, v, p == o ? "in-place" : "moved");
      seed(r, WATCH, a, how);
    }
  }
  if (r && u == WATCH && a != MMAPPED) {
    /* A move frees the old chunk inside glibc, where free() above is not
     * called, and leaves it in this thread's cache. */
    if (p && p != o && a != r->own) seed(r, u, a, "realloc");
    int now = a == r->own ? 1 : 2;
    if (now != state && flips < 40) {
      char b[128];
      int len = snprintf(b, sizeof b, "FLIP\t%d\t%d\t%s\t%lu\t%s\n", atomic_load(&r->tid), ++flips,
        now == 2 ? "foreign" : "own", atomic_load(&r->r_own[0]) + atomic_load(&r->r_for[0]), p == o ? "in-place" : "moved");
      if (write(2, b, len) < 0) flips = 40;
    }
    state = now;
  }
  busy = 0;
  return p;
}
void free(void *o) {
  if (!r_free) resolve();
  if (o && !busy) {
    busy = 1;
    struct rec *r = enter();
    if (r) {
      uintptr_t a = arena_of(o);
      if (a != MMAPPED) {
        int c = cls(o);
        if (a == r->own) INC(r->f_own[c]); else INC(r->f_for[c]);
        if (a != r->own) seed(r, usable(o), a, "free");
      }
    }
    busy = 0;
  }
  r_free(o);
}

static void dump(int round) {
  char b[512];
  int n = atomic_load(&nrec);
  if (n > MAXT) n = MAXT;
  for (int i = 0; i < n; i++) {
    struct rec *r = &recs[i];
    int tid = atomic_load(&r->tid);
    if (!tid) continue;
    char path[64];
    snprintf(path, sizeof path, "/proc/self/task/%d/comm", tid);
    FILE *f = fopen(path, "r"); /* a thread that exited keeps its last name */
    if (f) {
      if (fgets(r->name, sizeof r->name, f)) r->name[strcspn(r->name, "\n")] = 0;
      fclose(f);
    }
    int len = snprintf(b, sizeof b,
      "ARENA\t%d\t%d\t%s\t%lx\t%lu\t%lu\t%lu\t%lu\t%lu\t%lu\t%lu\t%lu\t%lu\t%lu\t%lu\t%lu\t%lu\t%lx\n",
      round, tid, r->name, (long)r->own, r->m_own[0], r->m_for[0], r->m_own[1], r->m_for[1],
      r->r_own[0], r->r_for[0], r->r_own[1], r->r_for[1], r->r_mmap,
      r->f_own[0], r->f_for[0], r->f_own[1], r->f_for[1], (long)r->last_for);
    if (write(2, b, len) < 0) return;
  }
}
static void *dumper(void *x) {
  (void)x;
  busy = 1;
  prctl(PR_SET_NAME, "arena-shim");
  const char *e = getenv("ARENA_SHIM_SECS");
  int secs = e ? atoi(e) : 10;
  if (secs < 1) secs = 1;
  for (int i = 1;; i++) { sleep(secs); dump(i); }
  return NULL;
}
__attribute__((constructor)) static void start(void) {
  resolve();
  pthread_t t;
  busy = 1;
  if (!pthread_create(&t, NULL, dumper, NULL)) pthread_detach(t);
  busy = 0;
}
