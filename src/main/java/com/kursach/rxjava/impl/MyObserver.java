package com.kursach.rxjava.impl;

import com.kursach.rxjava.Observer;
import io.reactivex.rxjava3.core.Observable;

import java.util.ArrayList;
import java.util.List;

public class MyObserver<T> implements Observer<T> {
    List<T> list = new ArrayList<>();

    @Override
    public void onNext(T item) {
       list.add(item);
    }


    @Override
    public void onError(Throwable e) {

    }

    @Override
    public void onCompleted() {

    }
}
