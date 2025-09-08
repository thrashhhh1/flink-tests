package com.example.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class SlotSharingGroupHeavy {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<Long> source = env.fromSource(
                new ContinuousSource(),
                WatermarkStrategy.noWatermarks(),
                "Continuous Source"
        );


        DataStream<String> processedStream = source
                .map(new HeavyCpuMap())
                .slotSharingGroup("grupo-intensivo");


        processedStream
                .map(value -> value + " -> procesado y finalizado.")
                .print();

        env.execute("Ejemplo de SlotSharingGroup (Pesado)");
    }
}