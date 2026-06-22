package com.pdlayer.rockvil.storage;

import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;

final class RockvilExecutors {
    private static final ExecutorService IO = Executors.newFixedThreadPool(RockvilRocksTuning.JAVA_IO_THREADS, threadFactory());

    private RockvilExecutors() {
    }

    static Executor io() {
        return IO;
    }

    private static ThreadFactory threadFactory() {
        return Thread.ofPlatform()
            .name("Rockvil IO-", 0)
            .daemon(true)
            .factory();
    }
}
