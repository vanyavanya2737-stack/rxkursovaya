package com.kursach.rxjava.impl;

import com.kursach.rxjava.Disposable;
import com.kursach.rxjava.Emitter;
import com.kursach.rxjava.Observable;
import com.kursach.rxjava.Observer;
import com.kursach.rxjava.impl.scheduler.Schedulers;
import org.junit.jupiter.api.*;
import org.mockito.Mock;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

class MyObservableTest {
    @Mock
    private Observable<String> observable;

    private static Observer<String> observer;
    private static Consumer<Emitter<String>> consumer;

    private ByteArrayOutputStream output = new ByteArrayOutputStream();

    @BeforeEach
    void beforeEach() {
        observer = new Observer<String>() {

            @Override
            public void onNext(String item) {
                System.out.print(item);
            }

            @Override
            public void onError(Throwable e) {
                System.out.print("Exception!");
            }

            @Override
            public void onCompleted() {
                System.out.print("onCompleted");
            }
        };
        consumer = (emmitter) -> {
            try {
                List<String> arr = Arrays.asList("Hello", "World");
                for (String s : arr) {
                    Thread.sleep(500);
                    emmitter.onNext(s);
                }
            }catch (Exception e){
                emmitter.onError(e);
            }
        };
        System.setOut(new PrintStream(System.out));
    }

    @BeforeEach
    public void setUpStreams() {
        System.setOut(new PrintStream(output));
    }

    @Test
    public void mulThread(){
        observable = MyObservable.create(emitter -> {
            emitter.onNext(Thread.currentThread().getName());
        });
        observable.subscribeOn(Schedulers.io());
        observable.observeOn(Schedulers.io());
        observable.subscribe(observer);
        try {
            Thread.sleep(500);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        assertEquals("pool-1-thread-1".trim(), output.toString().trim());
    }
    @Test
    @DisplayName("Тестирование подписки")
    void subscribe(){
        observable = spy(MyObservable.create(consumer));
        observable.subscribe(observer);
        verify(observable).subscribe(observer);
        assertEquals("HelloWorld".trim(), output.toString().trim());
    }
    @Test
    @DisplayName("Тестирование изменение данных")
    void map(){
        observable = spy(MyObservable.create(consumer));
        observable.map(String::toUpperCase)
                .subscribe(observer);
        assertEquals("HELLOWORLD".trim(), output.toString().trim());
    }

    @Test
    void flatMap(){
        observable = spy(MyObservable.create(consumer));
        observable.flatMap(word -> MyObservable.fromArray(word.concat("Flat").split("F")))
                .subscribe(observer);
        assertEquals("HellolatWorldlat".trim(), output.toString().trim());
    }

    @Test
    void filter(){
        observable = spy(MyObservable.create(consumer));
        observable.filter(word -> word.contains("World")).subscribe(observer);
        assertEquals("World".trim(), output.toString().trim());
    }

    @Test
    void dispose(){
        observable = spy(MyObservable.create(consumer));
        Disposable<String> disposable = observable.subscribeOn(Schedulers.computation()).subscribe(observer);
        disposable.dispose();
        assertEquals("".trim(), output.toString().trim());
    }

    @Test
    void exception(){
        observable = spy(MyObservable.create(emitter -> {
                    try {
                        emitter.onNext("Hello");
                        emitter.onNext("World");
                    }catch (Exception e){
                        emitter.onError(e);
                    }
                }
                ));
        observable.map(word -> { if (true) throw new RuntimeException(); return word;}).subscribe(observer);
        assertEquals("Exception!Exception!", output.toString().trim());
    }

    @AfterEach
    public void cleanUpStreams() {
        System.setOut(System.out);
    }

}