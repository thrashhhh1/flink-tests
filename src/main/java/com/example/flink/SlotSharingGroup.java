package com.example.flink;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;

public class SlotSharingGroup {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<String> source = env.fromElements("incidente_a", "incidente_b", "incidente_c");


        DataStream<String> processedStream = source
                .map(value -> {

                    Thread.sleep(1000);
                    return value.toUpperCase();
                })
                .slotSharingGroup("grupo-intensivo");


        processedStream
                .map(value -> value + "_procesado")
                .print();

        env.execute("Ejemplo de SlotSharingGroup");
    }
}