package com.kursach;


import com.kursach.rxjava.Disposable;
import com.kursach.rxjava.Observable;
import com.kursach.rxjava.Observer;
import com.kursach.rxjava.Scheduler;
import com.kursach.rxjava.impl.MyObservable;
import com.kursach.rxjava.impl.scheduler.Schedulers;

/**
 * Hello world!
 *
 */
public class App 
{
    public static void main( String[] args ) throws InterruptedException {
        Observable<String> obs = MyObservable.create(emitter -> {
            String[] data = {"Hello", "World", "Bye"};
            for (String s : data) {
                emitter.onNext(s);
                emitter.onNext(Thread.currentThread().getName());
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
            emitter.onComplete();
        });

        Disposable<String> disposable = obs.subscribeOn(Schedulers.io()).subscribe(new Observer<String>() {
            @Override
            public void onNext(String item) {
                System.out.println("Sub1 " + item);
            }
            @Override public void onError(Throwable e) {}
            @Override public void onCompleted() { System.out.println("onCompleted"); }
        });
        Thread.sleep(990);
        Disposable<String> disposable2 = obs.subscribeOn(Schedulers.computation()).subscribe(new Observer<String>() {
            @Override
            public void onNext(String item) {
                System.out.println("Sub2 " + item);
            }
            @Override public void onError(Throwable e) {}
            @Override public void onCompleted() { System.out.println("onCompleted"); }
        });
        disposable.dispose();
    }
}
