package a4s.generality;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.core.fs.Path;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/** Short-window variant of this repository's Q5 per-auction bid count, not full hot-auction Q5. */
public final class Query5Variant {
    public static void main(String[] args) throws Exception {
        ParameterTool p=ParameterTool.fromArgs(args);
        long rate=p.getLong("rate",1000), seconds=p.getLong("seconds",120);
        long high=p.getLong("high-rate",rate), step=p.getLong("step-seconds",seconds);
        long window=p.getLong("window-seconds",20), slide=p.getLong("slide-seconds",5);
        int auctions=p.getInt("auctions",4096);
        long release=p.getLong("release-epoch-ms");
        if (high<=0 || step<=0 || step>seconds || high>Long.MAX_VALUE/Math.max(1,seconds) || rate<=0 || seconds<=0 || rate>Long.MAX_VALUE/seconds || window<=0 || slide<=0
                || window % slide!=0 || auctions<=0) throw new IllegalArgumentException("Invalid Q5 plan");
        StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();
        // Source and timestamp assignment chain; separate groups isolate state and sink.
        // Fixed source: monotonically increasing logical event time, invariant across replay.
        env.addSource(new LocalityWorkload.Input(rate,Math.addExact(rate*step,high*(seconds-step)),rate*step,release,auctions,auctions,high))
                .name("Deterministic bid identities").uid("q5-variant-input").setParallelism(1)
                .slotSharingGroup("source")
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<Tuple2<Long,Integer>>forMonotonousTimestamps()
                        .withTimestampAssigner((v,t)->LocalityWorkload.eventMillis(v.f0,rate,high,rate*step)))
                .uid("q5-variant-time").setParallelism(1).slotSharingGroup("source")
                .keyBy(v->v.f1)
                .window(SlidingEventTimeWindows.of(Time.seconds(window),Time.seconds(slide)))
                .aggregate(new Count(),new Rows())
                .name("Q5 sliding per-auction bid count").uid("q5-variant-count")
                .setParallelism(p.getInt("parallelism",1)).setMaxParallelism(128)
                .slotSharingGroup("state")
                .addSink(StreamingFileSink.forRowFormat(new Path(p.getRequired("output-path")),
                        new SimpleStringEncoder<String>("UTF-8"))
                        .withRollingPolicy(OnCheckpointRollingPolicy.build()).build())
                .name("Committed Q5 output").uid("q5-variant-output").setParallelism(1)
                .slotSharingGroup("sink");
        env.execute("A4S Q5 short-window count variant");
    }
    public static final class Count implements AggregateFunction<Tuple2<Long,Integer>,Long,Long> {
        @Override public Long createAccumulator() { return 0L; }
        @Override public Long add(Tuple2<Long,Integer> v,Long n) { return n+1; }
        @Override public Long getResult(Long n) { return n; }
        @Override public Long merge(Long a,Long b) { return a+b; }
    }
    public static final class Rows extends ProcessWindowFunction<Long,String,Integer,TimeWindow> {
        @Override public void process(Integer key,Context ctx,Iterable<Long> values,Collector<String> out) {
            out.collect(ctx.window().getStart()+"\t"+ctx.window().getEnd()+"\t"+key+"\t"+values.iterator().next());
        }
    }
}
