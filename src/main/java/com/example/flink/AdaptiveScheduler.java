package com.example.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class AdaptiveScheduler {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(128);


        DataStream<Long> source = env.fromSource(
                new ContinuousSource(),
                WatermarkStrategy.noWatermarks(),
                "Fuente Continua"
        );


        DataStream<String> processedStream = source.map(new HeavyCpuMap());

        // se usa el comportamiento por defecto para que el planificador tenga maxima libertad

        processedStream.print();

        env.execute("Demostracion de Adaptive Scheduler");
    }
}