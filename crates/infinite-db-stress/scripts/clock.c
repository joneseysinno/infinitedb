// Shift the wall clock of one process: SHIFT=seconds LD_PRELOAD=clock.so stress clock DIR N
#define _GNU_SOURCE
#include <dlfcn.h>
#include <time.h>
#include <stdlib.h>
int clock_gettime(clockid_t c, struct timespec *t){
  static int (*real)(clockid_t, struct timespec*); if(!real) real=dlsym(RTLD_NEXT,"clock_gettime");
  int r=real(c,t); const char*o=getenv("SHIFT"); if(c==CLOCK_REALTIME&&o) t->tv_sec+=atol(o); return r; }
