#pragma once

#include "coroed/api/task.h"
#include "coroed/api/event.h"
#include "uthread.h"

struct task;

void sched_init();

task_t sched_submit(uthread_routine entry, void* argument);

void sched_start();

void sched_wait();

void sched_print_statistics();

void sched_destroy();

/**
 * Отметить корутину как находящуюся в состоянии BLOCKED
 * (используется SLEEP/EVENT и т.п. для обновления метрик).
 */
void sched_mark_blocked(struct task* task);
