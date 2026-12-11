import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.DBOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.LRUCache;
import org.rocksdb.RocksDB;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Small native/JNI and trace-writer smoke, not workload accuracy validation. */
public final class TraceNativeSmoke {
    public static void main(String[] args) throws Exception {
        RocksDB.loadLibrary();
        try (LRUCache cache = new LRUCache(16L * 1024 * 1024)) {
            cache.enableShardsMrc(0.01, 0, 1024 * 1024, 128L * 1024 * 1024);
            if (cache.getShardsMrcHistogram().length <= LRUCache.SHARDS_MRC_HEADER_LENGTH) {
                throw new AssertionError("Missing SHARDS JNI histogram");
            }
        }
        List<ColumnFamilyHandle> handles = new ArrayList<>();
        try (DBOptions options = new DBOptions().setCreateIfMissing(true);
             RocksDB db = RocksDB.open(options, args[0],
                     Collections.singletonList(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY)),
                     handles);
             FlushOptions flush = new FlushOptions().setWaitForFlush(true)) {
            byte[] key = "key".getBytes(StandardCharsets.UTF_8);
            byte[] value = "value".getBytes(StandardCharsets.UTF_8);
            db.put(key, value);
            db.flush(flush);
            if (!java.util.Arrays.equals(value, db.get(key))) {
                throw new AssertionError("RocksDB read mismatch");
            }
            for (ColumnFamilyHandle handle : handles) {
                handle.close();
            }
        }
    }
}
