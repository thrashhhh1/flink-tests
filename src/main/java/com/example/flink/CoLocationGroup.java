package com.example.flink;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class CoLocationGroup {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        DataStream<Long> source1 = env.fromSequence(1, 10);
        DataStream<Long> source2 = env.fromSequence(11, 20);

        DataStream<Long> unifiedStream = source1.union(source2);

        unifiedStream
                .keyBy(new KeySelector<Long, Integer>() {
                    @Override
                    public Integer getKey(Long value) throws Exception {
                        return (int) (value % 2);
                    }
                })
                .map(new RichMapFunction<Long, String>() {
                    @Override
                    public String map(Long value) throws Exception {
                        int subtaskIndex = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
                        return "Sub-tarea ID: " + subtaskIndex + ", Valor: " + value;
                    }
                })
                .name("Processing-Co-located")
                .print();

        env.execute("Ejemplo de CoLocation con keyBy");
    }
}