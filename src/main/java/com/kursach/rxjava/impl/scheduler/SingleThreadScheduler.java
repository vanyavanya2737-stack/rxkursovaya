package com.kursach.rxjava.impl.scheduler;

import com.kursach.rxjava.Scheduler;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;

public class SingleThreadScheduler implements Scheduler {
    ExecutorService executor;
    public SingleThreadScheduler(){
        executor = Executors.newSingleThreadExecutor();
    }
    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }
}
