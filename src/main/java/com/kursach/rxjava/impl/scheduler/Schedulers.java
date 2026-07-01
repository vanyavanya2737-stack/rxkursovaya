package com.kursach.rxjava.impl.scheduler;

import com.kursach.rxjava.Scheduler;

public class Schedulers {
    public static Scheduler io(){
        return new IOThreadScheduler();
    }
    public static Scheduler computation(){
        return new ComputationScheduler();
    }
    public static Scheduler singleThread(){
        return new SingleThreadScheduler();
    }
}
