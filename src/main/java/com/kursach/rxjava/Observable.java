package com.kursach.rxjava;

import com.kursach.rxjava.impl.MyObservable;

import java.util.function.Function;
import java.util.function.Predicate;

public interface Observable<T> extends Disposable<T>{
    Observable<T> subscribe(Observer<T> observer);
    <R> Observable<R> map(Function<T, R> mapper);
    Observable<T> filter(Predicate<T> predicate);
    Observable<T> subscribeOn(Scheduler scheduler);
    Observable<T> observeOn(Scheduler scheduler);
    <R> Observable<R> flatMap(Function<T, Observable<R>> mapper);
}
