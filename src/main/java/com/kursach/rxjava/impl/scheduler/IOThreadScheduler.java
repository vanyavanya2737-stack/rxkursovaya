package com.kursach.rxjava.impl.scheduler;

import com.kursach.rxjava.Scheduler;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;

public class IOThreadScheduler implements Scheduler {
    ExecutorService executor;
    public IOThreadScheduler() {
        executor = (ThreadPoolExecutor) Executors.newCachedThreadPool();
    }
    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }
}
