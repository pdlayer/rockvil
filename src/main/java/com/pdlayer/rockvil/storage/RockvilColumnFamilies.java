package com.pdlayer.rockvil.storage;

import org.rocksdb.ColumnFamilyHandle;

final class RockvilColumnFamilies {
    final ColumnFamilyHandle metadata;
    final ColumnFamilyHandle records;

    RockvilColumnFamilies(ColumnFamilyHandle metadata, ColumnFamilyHandle records) {
        this.metadata = metadata;
        this.records = records;
    }
}
