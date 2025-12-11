#include "schedy.h"

#include <stdatomic.h>
#include <assert.h>
#include <sched.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "coroed/api/task.h"
#include "coroed/core/relax.h"
#include "coroed/core/spinlock.h"
#include "kthread.h"
#include "uthread.h"

enum {
  /**
   * Максимальное количество файберов, которое может
   * одновременно выполняться на планировщике.
   */
  SCHED_THREADS_LIMIT = 512,

  /**
   * Количество рабочих потоков для исполнения файберов.
   */
  SCHED_WORKERS_COUNT = (size_t)(8),

  /**
   * Обеспечивает костыль для ретрая операций
   * `submit` и `acquire_next` при высокой
   * конкуренции на спинлоках файберов.
   */
  SCHED_NEXT_MAX_ATTEMPTS = (size_t)(16),
};

/**
 * Задача, выполняющаяся на планировщике.
 *
 * Hint: также тут можно хранить список задач, ожидающих
 *       завершения этой, чтобы уведомить их о данном
 *       событии.
 */
struct task {
  /**
   * Контекст исполнения.
   */
  struct uthread* thread;

  /**
   * Установлен при `UTHREAD_RUNNING`. Указывает на
   * рабочий поток, на котором исполняется задача.
   * Необходим для получения контекста локального
   * планировщика при операциях `yield`, `await`, `submit`.
   */
  struct worker* worker;

  enum {
    /** Готова к исполнению. */
    UTHREAD_RUNNABLE,

    /** Прямо сейчас выполняется. */
    UTHREAD_RUNNING,

    /** Завершена и скоро станет зомби. */
    UTHREAD_FINISHED,

    /** Отработала и может быть переиспользования. */
    UTHREAD_ZOMBIE,

    UTHREAD_BLOCKED,   // спит или ждёт событие
  } state;  // Текущее состояние задачи

  /**
   * Защищает поля структуры от неупорядоченного доступа.
   */
  struct spinlock lock;
};

// ======== Метрики состояний корутин ========

static uint64_t sched_now_ns(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

enum coro_state {
  CORO_STATE_NEW = 0,
  CORO_STATE_RUNNABLE,
  CORO_STATE_RUNNING,
  CORO_STATE_BLOCKED,
  CORO_STATE_ZOMBIE,
  CORO_STATE_COUNT
};

struct coro_metrics {
  enum coro_state state;
  uint64_t created_at_ns;
  uint64_t last_change_ns;
  uint64_t time_in_state[CORO_STATE_COUNT];
};

static struct coro_metrics g_metrics[SCHED_THREADS_LIMIT];

/**
 * Для "распределения времени создания" просто запомним
 * моменты создания всех корутин.
 */
static uint64_t g_created_times[SCHED_THREADS_LIMIT];
static size_t   g_created_count = 0;

static size_t sched_task_index(struct task* task);
static void metrics_on_state_change(struct task* task, enum coro_state new_state);
static const char* coro_state_name(enum coro_state st);

/**
 * Рабочий поток, исполняющий файберы.
 */
struct worker {
  /**
   * Идентификатор рабочего потока.
   */
  size_t index;

  /**
   * Поток операционной системы, на котором
   * исполняется рабочий.
   */
  struct kthread kthread;

  /**
   * Контекст планировщика. Нужно переключиться на него,
   * чтобы вернуться в планировщик.
   */
  struct uthread sched_thread;

  /**
   * В данный момент исполняемая на рабочем
   * задача. Может быть `NULL`.
   */
  struct task* running_task;

  struct {
    size_t steps;     // Сколько шагов было выполнено
    size_t finished;  // Сколько задач было завершено
  } statistics;       // Локальная статистика работяги
};

static struct spinlock tasks_lock;              // Защищает список задач
static size_t next_task_index = 0;              // Для планирования round-robin
static struct task tasks[SCHED_THREADS_LIMIT];  // Список всех задач

static size_t sched_task_index(struct task* task) {
  return (size_t)(task - tasks);  // tasks[i] -> индекс i
}

static const char* coro_state_name(enum coro_state st) {
  switch (st) {
    case CORO_STATE_NEW:      return "NEW";
    case CORO_STATE_RUNNABLE: return "RUNNABLE";
    case CORO_STATE_RUNNING:  return "RUNNING";
    case CORO_STATE_BLOCKED:  return "BLOCKED";
    case CORO_STATE_ZOMBIE:   return "ZOMBIE";
    default:                  return "UNKNOWN";
  }
}

static void metrics_on_state_change(struct task* task, enum coro_state new_state) {
  const size_t idx = sched_task_index(task);
  struct coro_metrics* m = &g_metrics[idx];

  const uint64_t now = sched_now_ns();

  if (m->state < CORO_STATE_COUNT) {
    // дозаливаем время в предыдущем состоянии
    const uint64_t dt = now - m->last_change_ns;
    m->time_in_state[m->state] += dt;
  }

  // переход ZOMBIE -> RUNNABLE трактуем как "создана новая корутина"
  if (m->state == CORO_STATE_ZOMBIE && new_state == CORO_STATE_RUNNABLE) {
    m->created_at_ns = now;
    if (g_created_count < SCHED_THREADS_LIMIT) {
      g_created_times[g_created_count++] = now;
    }
  }

  // самый первый раз (NEW -> RUNNABLE) тоже считаем созданием
  if (m->state == CORO_STATE_NEW && new_state == CORO_STATE_RUNNABLE) {
    m->created_at_ns = now;
    if (g_created_count < SCHED_THREADS_LIMIT) {
      g_created_times[g_created_count++] = now;
    }
  }

  m->state = new_state;
  m->last_change_ns = now;
}

// Hint: для реализации более сложных схем управления, вам
//       вам могут понадобиться связаные списки (`core/list.h`).

static kthread_id_t kthread_ids[SCHED_WORKERS_COUNT];
static struct worker workers[SCHED_WORKERS_COUNT];

/**
 * Установить задачу в пустое состояние.
 */
void sched_task_init(struct task* task) {
  task->thread = NULL;
  task->worker = NULL;
  task->state = UTHREAD_ZOMBIE;
  spinlock_init(&task->lock);

  // метрики
  const size_t idx = sched_task_index(task);
  struct coro_metrics* m = &g_metrics[idx];
  memset(m, 0, sizeof(*m));
  m->state = CORO_STATE_NEW;
  m->last_change_ns = sched_now_ns();
}

/**
 * Установить рабочего в пустое состояние.
 */
void sched_worker_init(struct worker* worker, size_t index) {
  worker->index = index;
  worker->sched_thread.context = NULL;
  worker->running_task = NULL;
  worker->statistics.steps = 0;
  worker->statistics.finished = 0;
}

void sched_init() {
  spinlock_init(&tasks_lock);
  for (size_t i = 0; i < SCHED_THREADS_LIMIT; ++i) {
    sched_task_init(&tasks[i]);
  }
  for (size_t i = 0; i < SCHED_WORKERS_COUNT; ++i) {
    kthread_ids[i] = 0;
    sched_worker_init(&workers[i], i);
  }
}

/**
 * Находясь в контексте задачи `task`, переключиться
 * в контекст планировщика.
 */
void sched_switch_to_scheduler(struct task* task) {
  struct uthread* sched = &task->worker->sched_thread;
  task->worker = NULL;
  uthread_switch(task->thread, sched);
}

/**
 * Находясь в контексте планировщика, переключиться
 * в контекст задачи `task`. Выполнять ее до следующего
 * невынужденного возвращения в планировщик.
 */
void sched_switch_to(struct worker* worker, struct task* task) {
  assert(task->thread != &worker->sched_thread);

  task->state = UTHREAD_RUNNING;

  task->worker = worker;
  worker->running_task = task;

  struct uthread* sched = &worker->sched_thread;

  // RUNNABLE/BLOCKED -> RUNNING
  metrics_on_state_change(task, CORO_STATE_RUNNING);

  uthread_switch(sched, task->thread);
}

/**
 * Получить следующую задачу на исполнение в
 * соответствии с текущим алгоритмом планирования.
 *
 * Вызывающему передается владение задачей, а также
 * захваченный лок `task->lock`.
 */
struct task* sched_acquire_next();

/**
 * Вернуть задачу в очередь планирования.
 *
 * Очереди передается владение задачей,
 * а также она отпустит лок `task->lock`.
 */
void sched_release(struct task* task);

/**
 * Цикл планировщика. Выполняется, пока есть задачи.
 */
int sched_loop(void* argument) {
  struct worker* worker = argument;
  kthread_ids[worker->index] = kthread_id();

  for (;;) {
    struct task* task = sched_acquire_next();
    if (task == NULL) {
      break;
    }

    sched_switch_to(worker, task);

    worker->statistics.steps += 1;
    if (task->state == UTHREAD_FINISHED) {
      worker->statistics.finished += 1;
    }

    sched_release(task);

    // Hint: где-то здесь можно было бы опросить
    //       механизмы для неблокирующего ввода-вывода
    //       и перевести удовлетворенные BLOCKED
    //       потоки в RUNNABLE состояние.
  }

  return 0;
}

struct task* sched_acquire_next() {
  // На всякий случай пытаемся найти задачу несколько раз,
  // так как какие-то `task->lock` могли быть отпущены.

  for (size_t attempt = 0; attempt < SCHED_NEXT_MAX_ATTEMPTS; ++attempt) {
    spinlock_lock(&tasks_lock);  // Защитим `next_task_index`

    for (size_t i = 0; i < SCHED_THREADS_LIMIT; ++i) {
      struct task* task = &tasks[next_task_index];
      if (!spinlock_try_lock(&task->lock)) {
        continue;
      }

      // Планирование round-robin
      next_task_index = (next_task_index + 1) % SCHED_THREADS_LIMIT;

      if (task->thread != NULL && (task->state == UTHREAD_RUNNABLE || task->state == UTHREAD_BLOCKED)) {
        spinlock_unlock(&tasks_lock);
        return task;
      }

      spinlock_unlock(&task->lock);
    }

    spinlock_unlock(&tasks_lock);
    SPINLOOP(2 * attempt);
  }

  return NULL;
}

void sched_release(struct task* task) {
  task->worker = NULL;
  if (task->state == UTHREAD_FINISHED) {
    // Отправляем задачу на кладбище, а могли бы
    // еще, например, разблокировать зависимые задачи.
    metrics_on_state_change(task, CORO_STATE_ZOMBIE);
    uthread_reset(task->thread);
    task->state = UTHREAD_ZOMBIE;
  } else if (task->state == UTHREAD_RUNNING) {
    metrics_on_state_change(task, CORO_STATE_RUNNABLE);
    task->state = UTHREAD_RUNNABLE;
  } else if (task->state == UTHREAD_BLOCKED) {
//    assert(false && "Not implemented");
  }
  spinlock_unlock(&task->lock);
}

/**
 * Отметить задачу завершенной.
 */
void sched_finish(struct task* task) {
  task->state = UTHREAD_FINISHED;
  // RUNNING -> ZOMBIE (с точки зрения метрик корутина завершена)
  metrics_on_state_change(task, CORO_STATE_ZOMBIE);
}

void task_yield(struct task* caller) {
  // RUNNING / BLOCKED -> RUNNABLE
  metrics_on_state_change(caller, CORO_STATE_RUNNABLE);
  sched_switch_to_scheduler(caller);
}

void task_exit(struct task* caller) {
  sched_finish(caller);
  task_yield(caller);
}

void task_block(struct task* caller) {
  metrics_on_state_change(caller, CORO_STATE_BLOCKED);
  sched_switch_to_scheduler(caller);
}

void task_unblock(struct task* task) {
  if (task->state == UTHREAD_BLOCKED) {
    metrics_on_state_change(task, CORO_STATE_RUNNABLE);
  }
}

void sched_mark_blocked(struct task* task) {
  // фиксируем время BLOCKED (метрики), само планирование не трогаем
  metrics_on_state_change(task, CORO_STATE_BLOCKED);
}

task_t task_submit(struct task* caller, uthread_routine entry, void* argument) {
  (void)caller;  // Может быть полезно.
  task_t child = sched_submit(*entry, argument);
  return child;
}

task_t sched_try_submit(void (*entry)(), void* argument) {
  for (size_t i = 0; i < SCHED_THREADS_LIMIT; ++i) {
    struct task* task = &tasks[i];

    if (!spinlock_try_lock(&task->lock)) {
      continue;
    }

    if (task->thread == NULL) {
      task->thread = uthread_allocate();
      assert(task->thread != NULL);
      task->state = UTHREAD_ZOMBIE;
    }

    const bool is_submitted = task->state == UTHREAD_ZOMBIE;

    if (is_submitted) {
      uthread_reset(task->thread);
      uthread_set_entry(task->thread, entry);
      uthread_set_arg_0(task->thread, task);
      uthread_set_arg_1(task->thread, argument);
      task->state = UTHREAD_RUNNABLE;
    }

    // метрики: NEW/ZOMBIE -> RUNNABLE
    metrics_on_state_change(task, CORO_STATE_RUNNABLE);

    spinlock_unlock(&task->lock);
    if (is_submitted) {
      return (task_t){.task = task};
    }
  }

  return (task_t){.task = NULL};
}

task_t sched_submit(void (*entry)(), void* argument) {
  for (size_t attempt = 0; attempt < SCHED_NEXT_MAX_ATTEMPTS; ++attempt) {
    task_t handle = sched_try_submit(entry, argument);
    if (handle.task != NULL) {
      return handle;
    }
    SPINLOOP(2 * attempt);
  }

  assert(false && "Can't create a task");
}

void sched_start() {
  for (size_t i = 0; i < SCHED_WORKERS_COUNT; ++i) {
    struct worker* worker = &workers[i];
    enum kthread_status status = kthread_create(&worker->kthread, sched_loop, worker);
    assert(status == KTHREAD_SUCCESS);
  }
}

void sched_wait() {
  for (size_t i = 0; i < SCHED_WORKERS_COUNT; ++i) {
    struct worker* worker = &workers[i];
    enum kthread_status status = kthread_join(&worker->kthread);
    assert(status == KTHREAD_SUCCESS);
  }
}

void sched_print_statistics() {
  printf("\nsched statistics\n");

  size_t tasks_count = 0;
  size_t steps_count = 0;
  for (size_t i = 0; i < SCHED_WORKERS_COUNT; ++i) {
    struct worker* worker = &workers[i];
    tasks_count += worker->statistics.finished;
    steps_count += worker->statistics.steps;
  }

  printf("|- tasks executed %zu\n", tasks_count);
  printf("|- steps done     %zu\n", steps_count);

  for (size_t i = 0; i < SCHED_WORKERS_COUNT; ++i) {
    struct worker* worker = &workers[i];
    printf("|- worker %zu %zu\n", i, kthread_ids[i]);
    printf("   |- steps     %zu\n", worker->statistics.steps);
    printf("   |- finished  %zu\n", worker->statistics.finished);
  }

  // метрики по состояниям
  uint64_t now = sched_now_ns();
  uint64_t total_time[CORO_STATE_COUNT] = {0};
  size_t   count_in_state[CORO_STATE_COUNT] = {0};
  size_t   completed = 0;

  for (size_t i = 0; i < SCHED_THREADS_LIMIT; ++i) {
    struct task* t = &tasks[i];
    if (t->thread == NULL) {
      continue; // этот слот ни разу не использовался — пропускаем
    }

    struct coro_metrics m = g_metrics[i];

    if (m.state >= CORO_STATE_COUNT) {
      continue;
    }

    // досчитаем время в текущем состоянии "как если бы" снимали срез сейчас
    uint64_t local_time[CORO_STATE_COUNT];
    memcpy(local_time, m.time_in_state, sizeof(local_time));
    uint64_t dt = now - m.last_change_ns;
    local_time[m.state] += dt;

    for (int s = 0; s < CORO_STATE_COUNT; ++s) {
      total_time[s] += local_time[s];
    }
    count_in_state[m.state]++;

    if (t->state == UTHREAD_ZOMBIE) {
      completed++;
    }
  }

  printf("|- coro state counts:\n");
  for (int s = 0; s < CORO_STATE_COUNT; ++s) {
    printf("   %-9s : %zu\n", coro_state_name((enum coro_state)s),
           count_in_state[s]);
  }

  printf("|- coro time (sum over all) [ms]:\n");
  for (int s = 0; s < CORO_STATE_COUNT; ++s) {
    double ms = (double)total_time[s] / 1e6;
    printf("   %-9s : %.3f\n", coro_state_name((enum coro_state)s), ms);
  }

  printf("|- completed coroutines : %zu\n", completed);
  printf("|- created coroutines   : %zu\n", g_created_count);

  printf("Task statistics:\n");

  for (size_t i = 0; i < SCHED_THREADS_LIMIT; ++i) {
    struct task* t = &tasks[i];

    // Пропускаем пустые слоты (те, где корутина не создавалась)
    if (t->thread == NULL) {
      continue;
    }

    struct coro_metrics* m = &g_metrics[i];

    double running  = m->time_in_state[CORO_STATE_RUNNING] / 1e6;
    double runnable = m->time_in_state[CORO_STATE_RUNNABLE] / 1e6;
    double blocked  = m->time_in_state[CORO_STATE_BLOCKED] / 1e6;
    double total    = running + runnable + blocked;

    // защита от деления на 0
    if (total < 0.000001) {
      total = 0.000001;
    }

    double pr_run  = (running  / total) * 100.0;
    double pr_rnbl = (runnable / total) * 100.0;
    double pr_blk  = (blocked  / total) * 100.0;

    uint64_t t0 = g_created_times[0];
    printf("  Task %zu:\n", i);
    printf("    Creation time:   %.6f ms\n", (double)(g_created_times[i] - t0) / 1e6);
    printf("    RUNNING time:    %.6f ms (%.2f%%)\n", running,  pr_run);
    printf("    RUNNABLE time:   %.6f ms (%.2f%%)\n", runnable, pr_rnbl);
    printf("    BLOCKED time:    %.6f ms (%.2f%%)\n", blocked,  pr_blk);
    printf("    Total time:      %.6f ms\n", total);
  }

}

void sched_destroy() {
  for (size_t i = 0; i < SCHED_THREADS_LIMIT; ++i) {
    struct task* task = &tasks[i];
    spinlock_lock(&task->lock);
    if (task->thread != NULL) {
      uthread_free(task->thread);
    }
    spinlock_unlock(&task->lock);
  }
}
