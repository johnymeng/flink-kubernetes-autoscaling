package be.uclouvain.gepiciad.nexmark;




import be.uclouvain.gepiciad.sources.Q8ReplaySource;
import org.apache.beam.sdk.nexmark.model.Auction;
import org.apache.beam.sdk.nexmark.model.Person;
import org.apache.flink.api.common.functions.FlatJoinFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.typeutils.GenericTypeInfo;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.TimeCharacteristic;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks;
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.core.fs.Path;
import be.uclouvain.gepiciad.sources.Q8Oracle;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import javax.annotation.Nullable;

public class Query8 {

    private static final Logger logger  = LoggerFactory.getLogger(Query8.class);

    public static void main(String[] args) throws Exception {

        // Checking input parameters
        final ParameterTool params = ParameterTool.fromArgs(args);

        // set up the execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setStateBackend(new EmbeddedRocksDBStateBackend(true));



        env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime);
        env.getConfig().setAutoWatermarkInterval(1000);

        env.getCheckpointConfig().setExternalizedCheckpointCleanup(CheckpointConfig.ExternalizedCheckpointCleanup.DELETE_ON_CANCELLATION);

        if (params.getBoolean("disabledOperatorChaining", false)) {
            env.disableOperatorChaining();
        }
        // enable latency tracking
        //env.getConfig().setLatencyTrackingInterval(5000);

        final int auctionSrcRate = params.getInt("auction-srcRate", 50000);

        final int personSrcRate = params.getInt("person-srcRate", 30000);

        env.setParallelism(params.getInt("p-window", 1));

        logger.debug(String.valueOf(auctionSrcRate));
        String inputPlan = params.get("q8-input-plan");
        boolean replay = inputPlan != null;
        if (replay != params.has("q8-release-epoch-ms")) {
            throw new IllegalArgumentException("Set both q8-input-plan and q8-release-epoch-ms to replay Q8");
        }
        long releaseMillis = params.getLong("q8-release-epoch-ms", 0);

        DataStream<Person> persons = env.addSource(replay
                        ? new Q8ReplaySource.Persons(inputPlan, releaseMillis)
                        : invalidInput())
                .name("Custom Source: Persons").uid("q8-person-source-v1")
                .setParallelism(params.getInt("p-person-source", 1))
                .slotSharingGroup("person")
                .assignTimestampsAndWatermarks(new PersonTimestampAssigner());

        DataStream<Auction> auctions = env.addSource(replay
                        ? new Q8ReplaySource.Auctions(inputPlan, releaseMillis)
                        : invalidInput())
                .name("Custom Source: Auctions").uid("q8-auction-source-v1")
                .setParallelism(params.getInt("p-auction-source", 1))
                .slotSharingGroup("auction")
                .assignTimestampsAndWatermarks(new AuctionTimestampAssigner());

        // SELECT Rstream(P.id, P.name, A.reserve)
        // FROM Person [RANGE 1 HOUR] P, Auction [RANGE 1 HOUR] A
        // WHERE P.id = A.seller;
        DataStream<String> joined =
                persons.join(auctions)
                        .where(new KeySelector<Person, Long>() {
                            @Override
                            public Long getKey(Person p) {
                                return p.id;
                            }
                        }).equalTo(new KeySelector<Auction, Long>() {
                            @Override
                            public Long getKey(Auction a) {
                                return a.seller;
                            }
                        })
                        .window(TumblingEventTimeWindows.of(Time.seconds(params.getInt("window-size", 10))))
                        .apply(new FlatJoinFunction<Person, Auction, String>() {
                            @Override
                            public void join(Person p, Auction a, Collector<String> out) {
                                out.collect(Q8Oracle.row(p, a, params.getInt("window-size", 10)));
                            }
                        });
        joined.getTransformation().setSlotSharingGroup("join");
        ((org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator<String>) joined).uid("q8-join-v1");


        GenericTypeInfo<Object> objectTypeInfo = new GenericTypeInfo<>(Object.class);
        joined.addSink(StreamingFileSink.forRowFormat(
                new Path(params.getRequired("output-path")), new SimpleStringEncoder<String>("UTF-8"))
                .withRollingPolicy(OnCheckpointRollingPolicy.build()).build())
                .name("Checkpoint committed Q8 output").uid("q8-output-v1");

        // execute program
        env.execute("Nexmark Query8");
    }

    private static <T> org.apache.flink.streaming.api.functions.source.SourceFunction<T> invalidInput() {
        throw new IllegalArgumentException("This workload requires a sealed q8-input-plan and release timestamp");
    }

    private static final class PersonTimestampAssigner implements AssignerWithPeriodicWatermarks<Person> {
        private long maxTimestamp = Long.MIN_VALUE;

        @Nullable
        @Override
        public Watermark getCurrentWatermark() {
            return new Watermark(maxTimestamp);
        }

        @Override
        public long extractTimestamp(Person element, long previousElementTimestamp) {
            maxTimestamp = Math.max(maxTimestamp, element.dateTime);
            return element.dateTime;
        }
    }

    private static final class AuctionTimestampAssigner implements AssignerWithPeriodicWatermarks<Auction> {
        private long maxTimestamp = Long.MIN_VALUE;

        @Nullable
        @Override
        public Watermark getCurrentWatermark() {
            return new Watermark(maxTimestamp);
        }

        @Override
        public long extractTimestamp(Auction element, long previousElementTimestamp) {
            maxTimestamp = Math.max(maxTimestamp, element.dateTime);
            return element.dateTime;
        }
    }
}
