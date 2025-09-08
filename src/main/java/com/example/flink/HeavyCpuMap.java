package com.example.flink;

import org.apache.flink.api.common.functions.RichMapFunction;

public class HeavyCpuMap extends RichMapFunction<Long, String> {

    @Override
    public String map(Long value) throws Exception {
        double result = 0;
        for (int i = 0; i < 1_000_000; i++) {
            result += Math.sqrt(i);
        }

        int subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();

        return "Sub-tarea " + subtask + " terminó cálculo pesado para el valor " + value;
    }
}