/* Known answers for arena-shim.c. Thread "giver" allocates; "taker" frees those
 * chunks into its tcache, gets them back from malloc, and grows them. Each
 * growth must count as foreign. "loner" does the same with its own chunks and
 * must count none. */
#define _GNU_SOURCE
#include <pthread.h>
#include <stdlib.h>
#include <unistd.h>
static void *volatile box[7];
static pthread_barrier_t b;
static void *giver(void *x) { pthread_setname_np(pthread_self(), "giver");
  for (int i = 0; i < 7; i++) box[i] = malloc(352);
  pthread_barrier_wait(&b); sleep(4); return x; }
static void *taker(void *x) { pthread_setname_np(pthread_self(), "taker");
  free(malloc(50000)); pthread_barrier_wait(&b);
  for (int i = 0; i < 7; i++) free(box[i]);
  void *volatile p[7]; for (int i = 0; i < 7; i++) p[i] = malloc(352);
  for (int i = 0; i < 7; i++) p[i] = realloc(p[i], 704);
  sleep(4); return x; }
static void *loner(void *x) { pthread_setname_np(pthread_self(), "loner");
  for (int i = 0; i < 1000; i++) { void *volatile p = malloc(352); p = realloc(p, 704); p = realloc(p, 11264); free(p); }
  sleep(4); return x; }
int main(void) { pthread_t t[3]; pthread_barrier_init(&b, 0, 2);
  pthread_create(&t[0], 0, giver, 0); pthread_create(&t[1], 0, taker, 0); pthread_create(&t[2], 0, loner, 0);
  for (int i = 0; i < 3; i++) pthread_join(t[i], 0); }
