package com.kursach.rxjava;

public interface Scheduler {
    void execute(Runnable task);
}
