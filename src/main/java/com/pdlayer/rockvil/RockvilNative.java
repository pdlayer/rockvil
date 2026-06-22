package com.pdlayer.rockvil;

import org.rocksdb.RocksDB;

public final class RockvilNative {
    private static volatile boolean loaded;

    private RockvilNative() {
    }

    public static void load() {
        if (loaded) {
            return;
        }
        synchronized (RockvilNative.class) {
            if (!loaded) {
                RocksDB.loadLibrary();
                loaded = true;
            }
        }
    }
}
