package effectivemobile.io;

import effectivemobile.coordinator.Coordinator;
import effectivemobile.model.KeyValue;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import java.util.logging.Logger;

public final class WriterRegistry implements AutoCloseable {

    private final static Logger log = Logger.getLogger(WriterRegistry.class.getName());

    private final int mapId;
    private final int numReducers;
    private final Coordinator coordinator;
    private final Map<Integer, Path> finalPaths = new HashMap<>();
    private final Map<Integer, Path> tmpPaths = new HashMap<>();
    private final Map<Integer, BufferedWriter> tmpWriters = new HashMap<>();

    public WriterRegistry(int mapId, int numReducers, Coordinator coordinator) {
        this.mapId = mapId;
        this.numReducers = numReducers;
        this.coordinator = coordinator;
    }

    @Override
    public void close() {
        for (Map.Entry<Integer, BufferedWriter> entry : tmpWriters.entrySet()) {
            int bucket = entry.getKey();
            try {
                entry.getValue().close();
                Path finalPath = finalPaths.get(bucket);
                Path tmpPath = tmpPaths.get(bucket);

                Files.move(tmpPath, finalPath,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
                coordinator.registerIntermediate(bucket, finalPath);
            } catch (IOException e) {
                log.severe("Failed to finalize bucket " + entry.getKey() + ": " + e.getMessage());
            }
        }
    }

    public void write(int bucket, KeyValue kv) throws IOException {
        BufferedWriter bw = tmpWriters.computeIfAbsent(bucket, b -> {
            try {
                Path finalPath = Path.of("mr-" + mapId + "-" + b);
                Path tmpPath = Path.of("mr-" + mapId + "-" + b + ".tmp");
                finalPaths.put(b, finalPath);
                tmpPaths.put(b, tmpPath);
                return Files.newBufferedWriter(
                        tmpPath, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND
                );
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        bw.write(kv.key + "\t" + kv.value + "\n");
    }
}
