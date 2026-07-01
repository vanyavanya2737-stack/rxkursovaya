package com.kursach.rxjava.impl;

import com.kursach.rxjava.*;

import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

public class MyObservable<T> implements Observable<T>, Disposable<T> {
    Consumer<Emitter<T>> consumer;
    Scheduler observableScheduler;
    Scheduler subscribeScheduler;
    CreateEmmiter<T> emitter;
    private MyObservable(Consumer<Emitter<T>> consumer) {
        this.consumer =  consumer;
        this.observableScheduler = null;
    }
    private MyObservable(Consumer<Emitter<T>> consumer, MyObservable<T> observable) {
        this.consumer = consumer;
        this.observableScheduler = observable.observableScheduler;
        this.subscribeScheduler = observable.subscribeScheduler;
    }

    public void realSubscribe(Observer<T> observer, Emitter<T> emitter) {
        try {
            consumer.accept(emitter);
        }catch (Exception e){
            emitter.onError(e);
        }
    }

    @Override
    public Observable<T> subscribe(Observer<T> observer) {
            emitter = new CreateEmmiter<>(observer);
            if (subscribeScheduler != null) {
                subscribeScheduler.execute(() -> realSubscribe(observer, emitter));
            }else{
                realSubscribe(observer, emitter);
            }
        return this;
    }

    @Override
    public <R> Observable<R> map(Function<T, R> mapper) {
        return new MyObservable<>(emitter ->
                this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        try {
                            if (observableScheduler != null) {
                                observableScheduler.execute(() -> emitter.onNext(mapper.apply(item)));
                            }else{
                                emitter.onNext(mapper.apply(item));
                            }
                        }catch (Exception e){
                            onError(e);
                        }
                    }

                    @Override
                    public void onError(Throwable e) {
                        emitter.onError(e);
                    }

                    @Override
                    public void onCompleted() {
                        emitter.onComplete();
                    }
                })
        );
    }

    public <R> Observable<R> flatMap(Function<T,Observable<R>> mapper) {
       return MyObservable.create(emitter -> {
           this.subscribe(new Observer<T>() {

               @Override
               public void onNext(T item) {
                   try {
                       Observable<R> myObservable = mapper.apply(item);
                       myObservable.subscribe(new Observer<R>() {

                           @Override
                           public void onNext(R item) {
                               try {
                                   emitter.onNext(item);
                               }catch (Exception e){
                                   onError(e);
                               }
                           }

                           @Override
                           public void onError(Throwable e) {
                                emitter.onError(e);
                           }

                           @Override
                           public void onCompleted() {

                           }
                       });
                   }catch (Exception e){
                       onError(e);
                   }

               }

               @Override
               public void onError(Throwable e) {
                    emitter.onError(e);
               }

               @Override
               public void onCompleted() {
                    emitter.onComplete();
               }
           });
       });
    }

    public Observable<T> filter(Predicate<T> predicate) {
        return create(emitter ->
                this.subscribe(new Observer<T>() {

                    @Override
                    public void onNext(T item) {
                        try {
                            Runnable runnable = () -> {
                                if (predicate.test(item)) {
                                    emitter.onNext(item);
                                }
                            };
                            if (observableScheduler != null) {
                                observableScheduler.execute(runnable);
                            }else{
                                runnable.run();
                            }
                        }catch (Exception e){
                            onError(e);
                        }
                    }

                    @Override
                    public void onError(Throwable e) {
                        emitter.onError(e);
                    }

                    @Override
                    public void onCompleted() {

                    }
                })
        , this);
    }


    public Observable<T> subscribeOn(Scheduler scheduler) {
        this.subscribeScheduler = scheduler;
        return new MyObservable<>(this.consumer, this);
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        this.observableScheduler = scheduler;
        return new MyObservable<T>(this.consumer, this);
    }

    public static <R> Observable<R> fromArray(R[] array) {
        return create(emitter -> {
            for (R t : array) {
                emitter.onNext(t);
            }
        });
    }
    public static <T> Observable<T> create(Consumer<Emitter<T>> consumer){
        return new MyObservable<>(consumer);
    }

    public static <T> Observable<T> create(Consumer<Emitter<T>> consumer, MyObservable<T> myObservable){
        return new MyObservable<>(consumer, myObservable);
    }

    @Override
    public void dispose() {
        emitter.dispose();
    }

    public static class CreateEmmiter<T> implements Emitter<T>, Disposable<T>{
        private final Observer<T> observer;
        private boolean disposed = false;
        CreateEmmiter(Observer<T> observer){
            this.observer = observer;
        }
        @Override
        public void onNext(T o) {
            if (!disposed) {
                this.observer.onNext(o);
            }
        }

        @Override
        public void onError(Throwable e) {
            this.observer.onError(e);
        }

        @Override
        public void onComplete() {
            this.observer.onCompleted();
        }

        @Override
        public void dispose() {
            disposed = true;
        }
    }

}
