package com.kursach.rxjava;

public interface Emitter<T> {
    void onNext(T o);
    void onError(Throwable e);
    void onComplete();
}
