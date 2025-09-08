package com.example.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class CoLocationGroupHeavy {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        DataStream<Long> unifiedStream = env.fromSource(
                new ContinuousSource(),
                WatermarkStrategy.noWatermarks(),
                "Continuous Source"
        );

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

        env.execute("Ejemplo de CoLocationGroup con keyBy (Pesado)");
    }
}