#include "sleep.h"

#include <assert.h>
#include <bits/time.h>
#include <stdint.h>
#include <time.h>

#include "coroed/api/task.h"
#include "coroed/sched/schedy.h"


static unsigned long long timespec2ms(const struct timespec* spec) {
  const time_t ms_in_s = 1000;
//  return (unsigned long long)spec->tv_sec * ms_in_s + spec->tv_sec / (ms_in_s * ms_in_s);
  return (unsigned long long)spec->tv_sec * ms_in_s +
         (unsigned long long)spec->tv_nsec / 1000000ull;
}

static uint64_t clock_now() {
  struct timespec spec;

  int code = clock_gettime(CLOCK_MONOTONIC, &spec);
  assert(code == 0);

  return timespec2ms(&spec);
}

void task_sleep(struct task* caller, uint64_t milliseconds) {
  const unsigned long long start = clock_now();
  while (clock_now() - start < milliseconds) {
    // В этот момент корутина логически BLOCKED (ждёт времени)
//    sched_mark_blocked(caller);
    task_yield(caller);
  }
}
