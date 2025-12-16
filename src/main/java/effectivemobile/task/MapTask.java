package effectivemobile.task;

import java.util.concurrent.atomic.AtomicInteger;

public final class MapTask implements Task {

    public final int mapId;
    public final String fileName;
    public final int numReducers;
    private final AtomicInteger attempts = new AtomicInteger(0);

    public MapTask(int mapId, String fileName, int numReducers) {
        this.mapId = mapId;
        this.fileName = fileName;
        this.numReducers = numReducers;
    }

    public int incrementAttempts() {
        return attempts.incrementAndGet();
    }

    public int getAttempts() {
        return attempts.get();
    }
}
