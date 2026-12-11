package a4s.generality;

import java.util.Collections;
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

/** Bounded, fixed-rate workload: a hot working set expands without changing input rate. */
public final class LocalityWorkload {
    public static void main(String[] args) throws Exception {
        ParameterTool p = ParameterTool.fromArgs(args);
        long rate = p.getLong("rate", 1000), seconds = p.getLong("seconds", 120);
        long phase = p.getLong("phase-seconds", 60), release = p.getLong("release-epoch-ms");
        int hot = p.getInt("hot-keys", 64), cold = p.getInt("expanded-keys", 4096);
        int bytes = p.getInt("value-bytes", 4096);
        if (rate <= 0 || seconds <= 0 || phase <= 0 || phase >= seconds || hot <= 0
                || cold < hot || bytes <= 0 || rate > Long.MAX_VALUE / seconds) {
            throw new IllegalArgumentException("Invalid bounded workload parameters");
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.disableOperatorChaining();
        env.addSource(new Input(rate, rate * seconds, rate * phase, release, hot, cold))
                .name("Deterministic input").uid("locality-input").setParallelism(1)
                .slotSharingGroup("source")
                .keyBy(v -> v.f1)
                .process(new StateAccess(bytes)).name("Keyed locality state").uid("locality-state")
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
        private volatile boolean running = true;
        private long next;
        private transient ListState<String> offsets;
        Input(long rate, long total, long phase, long release, int hot, int expanded) {
            this(rate,total,phase,release,hot,expanded,rate);
        }
        Input(long rate,long total,long phase,long release,int hot,int expanded,long highRate) {
            this.highRate=highRate; this.rate=rate; this.total=total; this.phase=phase; this.release=release;
            this.hot=hot; this.expanded=expanded;
        }
        private String identity() {
            return highRate+":"+rate+":"+total+":"+phase+":"+release+":"+hot+":"+expanded;
        }
        @Override public void run(SourceContext<Tuple2<Long, Integer>> ctx) throws Exception {
            if (getRuntimeContext().getNumberOfParallelSubtasks()!=1) {
                throw new IllegalStateException("Source parallelism must remain one");
            }
            String gate=System.getenv("FLINK_GENERALITY_RELEASE_GATE_PATH");
            while (running && gate!=null && !new java.io.File(gate).isFile()) Thread.sleep(25);
            while (running && next < total) {
                long due = release + eventMillis(next,rate,highRate,phase);
                if (System.currentTimeMillis() < due) {
                    Thread.sleep(Math.max(1, Math.min(20, due-System.currentTimeMillis())));
                    continue;
                }
                synchronized (ctx.getCheckpointLock()) {
                    int key = (int)(next % (next < phase ? hot : expanded));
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

    public static final class StateAccess extends KeyedProcessFunction<Integer, Tuple2<Long,Integer>, String> {
        private final int bytes;
        private transient ValueState<byte[]> payload;
        private transient ValueState<Long> count;
        StateAccess(int bytes) { this.bytes=bytes; }
        @Override public void open(Configuration c) {
            payload=getRuntimeContext().getState(new ValueStateDescriptor<>("key-payload-v1", byte[].class));
            count=getRuntimeContext().getState(new ValueStateDescriptor<>("key-count-v1", Long.class));
        }
        @Override public void processElement(Tuple2<Long,Integer> value, Context ctx, Collector<String> out)
                throws Exception {
            byte[] data=payload.value();
            Long previous=count.value();
            long n=previous==null?1:previous+1;
            if (data==null) data=new byte[bytes];
            // Pseudorandom bytes avoid treating all-zero compressibility as a large working set.
            long seed=value.f0 ^ (0x9e3779b97f4a7c15L * (value.f1+1));
            for (int i=0;i<data.length;i++) {
                seed ^= seed << 13; seed ^= seed >>> 7; seed ^= seed << 17;
                data[i]=(byte)seed;
            }
            payload.update(data); count.update(n);
            out.collect(value.f0+"\t"+value.f1+"\t"+n);
        }
    }
}
