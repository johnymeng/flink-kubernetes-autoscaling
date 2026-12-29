package a4s.generality;

import java.util.Collections;
import java.util.zip.CRC32C;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.flink.util.Collector;

/**
 * Bounded, fixed-rate workload: a hot working set expands without changing input rate.
 *
 * <p>{@code --access cyclic} (legacy) cycles keys in order and rewrites the payload on every
 * event. {@code --access cache} is a read-mostly cache test: every key in the expanded population
 * is first written once in a load phase at {@code --load-rate}; then events at {@code --rate}
 * select keys uniformly by a deterministic hash, first from the hot population for
 * {@code --hot-seconds}, then from the full population for {@code --expanded-seconds}. Payloads
 * are read (and checksummed) but not rewritten after loading, so block-cache misses dominate the
 * state I/O instead of write amplification.
 */
public final class LocalityWorkload {
    public static void main(String[] args) throws Exception {
        ParameterTool p = ParameterTool.fromArgs(args);
        String access = p.get("access", "cyclic");
        long release = p.getLong("release-epoch-ms");
        int hot = p.getInt("hot-keys", 64), cold = p.getInt("expanded-keys", 4096);
        int bytes = p.getInt("value-bytes", 4096);
        long rate = p.getLong("rate", 1000);
        Input input;
        boolean rewrite;
        if ("cache".equals(access)) {
            long loadRate = p.getLong("load-rate", 5000);
            long hotSeconds = p.getLong("hot-seconds"), expandedSeconds = p.getLong("expanded-seconds");
            if (rate <= 0 || loadRate <= 0 || hotSeconds <= 0 || expandedSeconds <= 0 || hot <= 0
                    || cold < hot || bytes <= 0) {
                throw new IllegalArgumentException("Invalid cache workload parameters");
            }
            input = Input.cache(rate, loadRate, hotSeconds, expandedSeconds, release, hot, cold);
            rewrite = false;
        } else if ("cyclic".equals(access)) {
            long seconds = p.getLong("seconds", 120), phase = p.getLong("phase-seconds", 60);
            if (rate <= 0 || seconds <= 0 || phase <= 0 || phase >= seconds || hot <= 0
                    || cold < hot || bytes <= 0 || rate > Long.MAX_VALUE / seconds) {
                throw new IllegalArgumentException("Invalid bounded workload parameters");
            }
            input = new Input(rate, rate * seconds, rate * phase, release, hot, cold);
            rewrite = true;
        } else {
            throw new IllegalArgumentException("Unknown access pattern " + access);
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.disableOperatorChaining();
        env.addSource(input)
                .name("Deterministic input").uid("locality-input").setParallelism(1)
                .slotSharingGroup("source")
                .keyBy(v -> v.f1)
                .process(new StateAccess(bytes, rewrite ? 0 : cold))
                .name("Keyed locality state").uid("locality-state")
                .setParallelism(p.getInt("parallelism", 1)).setMaxParallelism(128)
                .slotSharingGroup("state")
                .addSink(StreamingFileSink.forRowFormat(new Path(p.getRequired("output-path")),
                        new SimpleStringEncoder<String>("UTF-8"))
                        .withRollingPolicy(OnCheckpointRollingPolicy.build()).build())
                .name("Committed output").uid("locality-output").setParallelism(1)
                .slotSharingGroup("sink");
        env.execute("A4S locality comparison");
    }

    public static final class Input extends RichParallelSourceFunction<Tuple2<Long, Integer>>
            implements CheckpointedFunction {
        private final long rate, total, phase, release, highRate;
        private final int hot, expanded;
        // Cache mode only (loadRate > 0): offsets [0, expanded) load keys in order at loadRate,
        // [expanded, phase) draw from hot keys, [phase, total) draw from all keys, both at rate.
        private final long loadRate;
        private volatile boolean running = true;
        private long next;
        private transient ListState<String> offsets;
        Input(long rate, long total, long phase, long release, int hot, int expanded) {
            this(rate,total,phase,release,hot,expanded,rate);
        }
        Input(long rate,long total,long phase,long release,int hot,int expanded,long highRate) {
            this(rate,total,phase,release,hot,expanded,highRate,0);
        }
        private Input(long rate,long total,long phase,long release,int hot,int expanded,long highRate,long loadRate) {
            this.highRate=highRate; this.rate=rate; this.total=total; this.phase=phase; this.release=release;
            this.hot=hot; this.expanded=expanded; this.loadRate=loadRate;
        }
        static Input cache(long rate, long loadRate, long hotSeconds, long expandedSeconds,
                           long release, int hot, int expanded) {
            long phase = expanded + rate * hotSeconds;
            long total = phase + rate * expandedSeconds;
            return new Input(rate, total, phase, release, hot, expanded, rate, loadRate);
        }
        private String identity() {
            String base = highRate+":"+rate+":"+total+":"+phase+":"+release+":"+hot+":"+expanded;
            return loadRate > 0 ? "cache:" + loadRate + ":" + base : base;
        }
        private long due(long offset) {
            return loadRate > 0 ? cacheEventMillis(offset, loadRate, rate, expanded)
                    : eventMillis(offset, rate, highRate, phase);
        }
        private int key(long offset) {
            return loadRate > 0 ? cacheKey(offset, expanded, phase, hot, expanded)
                    : (int)(offset % (offset < phase ? hot : expanded));
        }
        @Override public void run(SourceContext<Tuple2<Long, Integer>> ctx) throws Exception {
            if (getRuntimeContext().getNumberOfParallelSubtasks()!=1) {
                throw new IllegalStateException("Source parallelism must remain one");
            }
            String gate=System.getenv("FLINK_GENERALITY_RELEASE_GATE_PATH");
            while (running && gate!=null && !new java.io.File(gate).isFile()) Thread.sleep(25);
            while (running && next < total) {
                long due = release + due(next);
                if (System.currentTimeMillis() < due) {
                    Thread.sleep(Math.max(1, Math.min(20, due-System.currentTimeMillis())));
                    continue;
                }
                synchronized (ctx.getCheckpointLock()) {
                    int key = key(next);
                    ctx.collect(Tuple2.of(next, key)); next++;
                }
            }
            // Flush windows and allow checkpoint commits before bounded finish.
            if (running) {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.emitWatermark(new org.apache.flink.streaming.api.watermark.Watermark(Long.MAX_VALUE));
                }
                long grace=Long.parseLong(System.getenv().getOrDefault("FLINK_GENERALITY_FINISH_GRACE_SECONDS", "45"));
                if (grace<0 || grace>300) throw new IllegalArgumentException("Invalid finish grace");
                long end=System.nanoTime()+grace*1_000_000_000L;
                while (running && System.nanoTime()<end) Thread.sleep(25);
            }
        }
        @Override public void cancel() { running=false; }
        @Override public void snapshotState(FunctionSnapshotContext ctx) throws Exception {
            offsets.update(Collections.singletonList(identity()+":"+next));
            System.out.println("LOCALITY_OFFSET snapshot checkpoint="+ctx.getCheckpointId()+" next="+next);
        }
        @Override public void initializeState(FunctionInitializationContext ctx) throws Exception {
            offsets=ctx.getOperatorStateStore().getListState(new ListStateDescriptor<>("input-offset-v1", String.class));
            if (ctx.isRestored()) {
                int entries=0;
                for (String entry: offsets.get()) {
                    if (!entry.startsWith(identity()+":")) throw new IllegalStateException("Input plan changed");
                    next=Long.parseLong(entry.substring(identity().length()+1)); entries++;
                }
                if (entries!=1 || next<0 || next>total) throw new IllegalStateException("Invalid source restore");
                System.out.println("LOCALITY_OFFSET restore checkpoint="+ctx.getRestoredCheckpointId().getAsLong()+" next="+next);
            }
        }
    }

    static long eventMillis(long offset,long low,long high,long phase) {
        long base=offset<phase?0:(phase/low)*1000+(phase%low)*1000/low;
        long local=offset<phase?offset:offset-phase;
        long r=offset<phase?low:high;
        return base+(local/r)*1000+(local%r)*1000/r;
    }

    /** Wall-clock offset (ms after release) for cache mode: load at loadRate, then rate. */
    static long cacheEventMillis(long offset, long loadRate, long rate, long loadEvents) {
        if (offset < loadEvents) {
            return (offset / loadRate) * 1000 + (offset % loadRate) * 1000 / loadRate;
        }
        long base = (loadEvents / loadRate) * 1000 + (loadEvents % loadRate) * 1000 / loadRate;
        long local = offset - loadEvents;
        return base + (local / rate) * 1000 + (local % rate) * 1000 / rate;
    }

    /** splitmix64 finalizer; mirrored exactly by oracle.py. */
    static long mix(long z) {
        z += 0x9e3779b97f4a7c15L;
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }

    static int cacheKey(long offset, long loadEvents, long phase, int hot, int expanded) {
        if (offset < loadEvents) return (int) offset;
        int population = offset < phase ? hot : expanded;
        return (int) Long.remainderUnsigned(mix(offset), population);
    }

    public static final class StateAccess extends KeyedProcessFunction<Integer, Tuple2<Long,Integer>, String> {
        private final int bytes;
        private final int preloadEvents;
        private transient ValueState<byte[]> payload;
        private transient ValueState<Long> count;
        private transient CRC32C checksum;

        StateAccess(int bytes, int preloadEvents) {
            this.bytes = bytes;
            this.preloadEvents = preloadEvents;
        }

        @Override public void open(Configuration c) {
            payload=getRuntimeContext().getState(new ValueStateDescriptor<>("key-payload-v1", byte[].class));
            count=getRuntimeContext().getState(new ValueStateDescriptor<>("key-count-v1", Long.class));
            checksum = new CRC32C();
        }
        @Override public void processElement(Tuple2<Long,Integer> value, Context ctx, Collector<String> out)
                throws Exception {
            byte[] data=payload.value();
            Long previous=count.value();
            long n=previous==null?1:previous+1;
            if (preloadEvents > 0 && value.f0 >= preloadEvents) {
                verifyPayload(data, bytes, value.f1, checksum);
            } else {
                int checksumBytes = preloadEvents > 0 ? Integer.BYTES : 0;
                if (data == null) {
                    data = new byte[Math.addExact(bytes, checksumBytes)];
                }
                // Pseudorandom bytes avoid treating all-zero compressibility as a large working set.
                long seed = value.f0 ^ (0x9e3779b97f4a7c15L * (value.f1 + 1));
                for (int i = 0; i < bytes; i++) {
                    seed ^= seed << 13;
                    seed ^= seed >>> 7;
                    seed ^= seed << 17;
                    data[i] = (byte) seed;
                }
                if (preloadEvents > 0) {
                    int tag = payloadTag(data, bytes, value.f1, checksum);
                    for (int i = 0; i < Integer.BYTES; i++) {
                        data[bytes + i] = (byte) (tag >>> (i * Byte.SIZE));
                    }
                }
                payload.update(data);
            }
            count.update(n);
            out.collect(value.f0+"\t"+value.f1+"\t"+n);
        }

        static int payloadTag(byte[] data, int bytes, int key, CRC32C checksum) {
            checksum.reset();
            checksum.update(data, 0, bytes);
            return (int) checksum.getValue() ^ key;
        }

        static void verifyPayload(byte[] data, int bytes, int key, CRC32C checksum) {
            if (data == null || data.length != bytes + Integer.BYTES) {
                throw new IllegalStateException("Missing or truncated preloaded payload for key " + key);
            }
            int stored = 0;
            for (int i = 0; i < Integer.BYTES; i++) {
                stored |= Byte.toUnsignedInt(data[bytes + i]) << (i * Byte.SIZE);
            }
            if (stored != payloadTag(data, bytes, key, checksum)) {
                throw new IllegalStateException("Corrupt preloaded payload for key " + key);
            }
        }
    }
}
