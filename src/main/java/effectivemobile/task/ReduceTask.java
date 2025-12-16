package effectivemobile.task;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public final class ReduceTask implements Task {

    public final int reduceId;
    public final List<Path> inputFiles;
    private final AtomicInteger attempts = new AtomicInteger(0);

    public ReduceTask(int reduceId, List<Path> inputFiles) {
        this.reduceId = reduceId;
        this.inputFiles = inputFiles;
    }

    public int incrementAttempts() {
        return attempts.incrementAndGet();
    }

    public int getAttempts() {
        return attempts.get();
    }
}
