import org.apache.flink.configuration.Configuration;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.flink.util.Collector;

import java.nio.file.Files;
import java.util.Collections;

public final class StatefulSmoke {
    public static void main(String[] args) throws Exception {
        String trial = "/ci/shared/" + args[0];
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.setMaxParallelism(16);
        env.disableOperatorChaining();
        env.enableCheckpointing(2000);
        env.addSource(new ControlledSource(trial + "/limit")).name("Input").uid("input")
                .keyBy(value -> value % 8)
                .process(new Count()).name("Keyed count").uid("count")
                .sinkTo(FileSink.forRowFormat(
                                new Path("file://" + trial + "/output"), new SimpleStringEncoder<String>("UTF-8"))
                        .withRollingPolicy(OnCheckpointRollingPolicy.build())
                        .build())
                .name("Committed output").uid("output");
        env.execute("A4S stateful smoke");
    }

    public static final class ControlledSource implements SourceFunction<Integer>, CheckpointedFunction {
        private final String limitFile;
        private volatile boolean running = true;
        private int next;
        private transient ListState<Integer> cursor;

        ControlledSource(String limitFile) {
            this.limitFile = limitFile;
        }

        @Override
        public void run(SourceContext<Integer> context) throws Exception {
            java.nio.file.Path limitPath = java.nio.file.Path.of(limitFile);
            while (running) {
                int limit = Integer.parseInt(Files.readString(limitPath).trim());
                synchronized (context.getCheckpointLock()) {
                    while (running && next < limit) {
                        context.collect(next++);
                    }
                }
                Thread.sleep(100);
            }
        }

        @Override
        public void cancel() {
            running = false;
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            cursor.update(Collections.singletonList(next));
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            cursor = context.getOperatorStateStore().getListState(new ListStateDescriptor<>("next", Integer.class));
            for (int value : cursor.get()) {
                next = value;
            }
        }
    }

    public static final class Count extends KeyedProcessFunction<Integer, Integer, String> {
        private transient ValueState<Integer> count;

        @Override
        public void open(Configuration config) {
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Integer.class));
        }

        @Override
        public void processElement(Integer value, Context context, Collector<String> out) throws Exception {
            Integer previous = count.value();
            int updated = previous == null ? 1 : previous + 1;
            count.update(updated);
            out.collect(value + "," + context.getCurrentKey() + "," + updated);
        }
    }
}
