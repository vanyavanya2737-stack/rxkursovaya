package com.kursach.rxjava.impl.scheduler;

import com.kursach.rxjava.Scheduler;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class ComputationScheduler implements Scheduler {
    ExecutorService executorService;
    public ComputationScheduler(){
        executorService = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());
    }
    @Override
    public void execute(Runnable task) {
        executorService.execute(task);
    }
}
