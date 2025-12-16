package effectivemobile;

import effectivemobile.coordinator.Coordinator;
import effectivemobile.function.MapFunction;
import effectivemobile.function.ReduceFunction;
import effectivemobile.model.KeyValue;

import java.util.Arrays;
import java.util.List;

public class Main {

    public static void main(String[] args) throws InterruptedException {
        List<String> inputFiles = Arrays.asList(
                "input1.txt",
                "input2.txt",
                "input3.txt"
        );

        int numWorkers = 4;
        int numReducers = 2;

        // Простейший Map: разбиваем текст на слова
        MapFunction mapFn = (fileName, content) -> {
            List<KeyValue> result = new java.util.ArrayList<>();
            for (String word : content.split("\\W+")) {
                if (!word.isBlank()) {
                    result.add(new KeyValue(word.toLowerCase(), "1"));
                }
            }
            return result;
        };

        ReduceFunction reduceFn = (key, values) -> String.valueOf(values.size());

        Coordinator coordinator = new Coordinator(inputFiles, numWorkers, numReducers, mapFn, reduceFn);
        coordinator.start();

        System.out.println("MapReduce job completed.");
    }
}