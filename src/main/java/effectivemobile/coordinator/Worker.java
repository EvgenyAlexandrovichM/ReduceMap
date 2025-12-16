package effectivemobile.coordinator;

import effectivemobile.function.MapFunction;
import effectivemobile.function.ReduceFunction;
import effectivemobile.model.KeyValue;
import effectivemobile.task.MapTask;
import effectivemobile.task.ReduceTask;
import effectivemobile.task.ShutdownTask;
import effectivemobile.task.Task;
import effectivemobile.io.FileUtils;
import effectivemobile.io.WriterRegistry;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.*;
import java.util.logging.Logger;

public final class Worker implements Runnable {

    private static final Logger log = Logger.getLogger(Worker.class.getName());

    private final String name;
    private final Coordinator coordinator;
    private final MapFunction mapFn;
    private final ReduceFunction reduceFn;

    public Worker(String name, Coordinator coordinator, MapFunction mapFn, ReduceFunction reduceFn) {
        this.name = name;
        this.coordinator = coordinator;
        this.mapFn = mapFn;
        this.reduceFn = reduceFn;
    }

    @Override
    public void run() {
        try {
            while (true) {
                Task task = coordinator.acquireTask();
                if (task instanceof ShutdownTask) {
                    log.info(() -> "[" + name + "] Shutdown received, terminating.");
                    return;
                } else if (task instanceof MapTask mapTask) {
                    try {
                        log.info(() -> "[" + name + "] Starting map task " + mapTask.mapId);
                        processMap(mapTask);
                        coordinator.reportMapCompleted(mapTask.mapId);
                        log.info(() -> "[" + name + "] Completed map task " + mapTask.mapId);
                    } catch (Exception e) {
                        coordinator.reportMapFailed(mapTask, e);
                    }
                } else if (task instanceof ReduceTask reduceTask) {
                    try {
                        log.info(() -> "[" + name + "] Starting reduce task " + reduceTask.reduceId);
                        processReduce(reduceTask);
                        coordinator.reportReducerCompleted(reduceTask.reduceId);
                        log.info(() -> "[" + name + "] Completed reduce task " + reduceTask.reduceId);
                    } catch (Exception e) {
                        coordinator.reportReduceFailed(reduceTask, e);
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warning(() -> "[" + name + "] Worker interrupted.");
        }
    }

    private void processMap(MapTask mapTask) {
        try {
            String content = readFileContent(Path.of(mapTask.fileName));
            List<KeyValue> keyValues = validateKeyValues(mapFn.map(mapTask.fileName, content));

            try (WriterRegistry registry = new WriterRegistry(mapTask.mapId, mapTask.numReducers, coordinator)) {
                for (KeyValue kv : keyValues) {
                    int bucket = Math.floorMod(kv.key.hashCode(), mapTask.numReducers);
                    registry.write(bucket, kv);
                }
            }
        } catch (IOException e) {
            log.severe(() -> "[" + name + "] Map task " + mapTask.mapId + " failed: " + e.getMessage());
            throw new UncheckedIOException(e);
        }
    }

    private void processReduce(ReduceTask reduceTask) {
        try {
            Map<String, List<String>> grouped = groupByKey(reduceTask.inputFiles);

            List<String> keys = new ArrayList<>(grouped.keySet());
            Collections.sort(keys);

            Path out = Path.of("out-" + reduceTask.reduceId + ".txt");
            Path tmp = Path.of("out-" + reduceTask.reduceId + ".tmp");

            try (BufferedWriter bw = Files.newBufferedWriter(
                    tmp, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)) {
                for (String key : keys) {
                    String result = reduceFn.reduce(key, grouped.get(key));
                    bw.write(key + "\t" + result + "\n");
                }
            }
            Files.move(tmp, out, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            log.severe(() -> "[" + name + "] Reduce task " + reduceTask.reduceId + " failed: " + e.getMessage());
            throw new UncheckedIOException(e);
        }
    }

    private String readFileContent(Path path) throws IOException {
        return Files.readString(path);
    }

    private List<KeyValue> validateKeyValues(List<KeyValue> kvs) {
        if (kvs == null) return Collections.emptyList();
        return kvs;
    }

    private Map<String, List<String>> groupByKey(List<Path> files) throws IOException {
        Map<String, List<String>> grouped = new HashMap<>();
        for (Path path : files) {
            if (!Files.exists(path)) continue;
            for (KeyValue kv : FileUtils.readKeyValues(path)) {
                grouped.computeIfAbsent(kv.key, k -> new ArrayList<>()).add(kv.value);
            }
        }
        return grouped;
    }
}
