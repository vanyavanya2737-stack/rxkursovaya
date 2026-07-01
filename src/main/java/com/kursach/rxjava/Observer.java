package com.kursach.rxjava;

import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

public interface Observer<T> {
    void onNext(T item);
    void onError(Throwable e);
    void onCompleted();
}
