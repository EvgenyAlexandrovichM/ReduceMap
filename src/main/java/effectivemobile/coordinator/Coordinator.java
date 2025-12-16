package effectivemobile.coordinator;

import effectivemobile.function.MapFunction;
import effectivemobile.function.ReduceFunction;
import effectivemobile.task.MapTask;
import effectivemobile.task.ReduceTask;
import effectivemobile.task.ShutdownTask;
import effectivemobile.task.Task;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.logging.Logger;

public final class Coordinator {

    private static final Logger log = Logger.getLogger(Coordinator.class.getName());
    private static final int MAX_ATTEMPTS = 3;

    private final List<String> inputFiles;
    private final int numWorkers;
    private final int numReducers;
    private final MapFunction mapFn;
    private final ReduceFunction reduceFn;

    private final BlockingQueue<Task> tasks = new LinkedBlockingQueue<>();
    private final Map<Integer, List<Path>> reducerBuckets = new ConcurrentHashMap<>();

    private CountDownLatch mapLatch;
    private CountDownLatch reduceLatch;

    public Coordinator(List<String> inputFiles, int numWorkers, int numReducers, MapFunction mapFn, ReduceFunction reduceFn) {
        this.inputFiles = inputFiles;
        this.numWorkers = numWorkers;
        this.numReducers = numReducers;
        this.mapFn = mapFn;
        this.reduceFn = reduceFn;
        for (int r = 0; r < numReducers; r++) {
            reducerBuckets.put(r, Collections.synchronizedList(new ArrayList<>()));
        }
    }

    public void start() throws InterruptedException {
        mapLatch = new CountDownLatch(inputFiles.size());
        reduceLatch = new CountDownLatch(numReducers);

        dispatchMapTasks();
        List<Thread> workers = startWorkers();
        log.info("Waiting for map tasks...");
        mapLatch.await();
        log.info("All map tasks completed.");
        dispatchReduceTasks();
        log.info("Waiting for reduce tasks...");
        reduceLatch.await();
        log.info("All reduce tasks completed.");
        shutdownWorkers(workers);
    }

    public Task acquireTask() throws InterruptedException {
        return tasks.take();
    }

    public void reportMapCompleted(int mapId) {
        mapLatch.countDown();
    }

    public void reportReducerCompleted(int reduceId) {
        reduceLatch.countDown();
    }

    public void reportMapFailed(MapTask task, Exception e) {
        int tries = task.incrementAttempts();
        if (tries < MAX_ATTEMPTS) {
            log.warning("Map task " + task.mapId + " failed (" + tries + "): " + e.getMessage() + " retry");
            try {
                tasks.put(task);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        } else {
            log.severe("Map task " + task.mapId + " failed permanently after " + tries + " attempts.");
            mapLatch.countDown();
        }
    }

    public void reportReduceFailed(ReduceTask task, Exception e) {
        int tries = task.incrementAttempts();
        if (tries < MAX_ATTEMPTS) {
            log.warning("Reduce task " + task.reduceId + " failed (" + tries + "): " + e.getMessage() + " retry");
            try {
                tasks.put(task);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        } else {
            log.severe("Reduce task " + task.reduceId + " failed permanently after " + tries + " attempts.");
            reduceLatch.countDown();
        }
    }

    public void registerIntermediate(int reduceId, Path file) {
        reducerBuckets.get(reduceId).add(file);
    }


    private void dispatchMapTasks() throws InterruptedException {
        log.info("Dispatching map tasks...");
        for (int i = 0; i < inputFiles.size(); i++) {
            tasks.put(new MapTask(i, inputFiles.get(i), numReducers));
        }
    }

    private List<Thread> startWorkers() {
        log.info("Starting workers...");
        List<Thread> workers = new ArrayList<>();
        for (int w = 0; w < numWorkers; w++) {
            Thread thread = new Thread(new Worker("worker-" + w, this, mapFn, reduceFn), "worker-" + w);
            workers.add(thread);
            thread.start();
        }
        return workers;
    }

    private void dispatchReduceTasks() throws InterruptedException {
        log.info("Dispatching reduce tasks...");
        for (int r = 0; r < numReducers; r++) {
            List<Path> files = List.copyOf(reducerBuckets.get(r));
            tasks.put(new ReduceTask(r, files));
        }
    }

    private void shutdownWorkers(List<Thread> workers) throws InterruptedException {
        log.info("Shutting down workers...");
        for (int w = 0; w < numWorkers; w++) {
            tasks.put(new ShutdownTask());
        }
        for (Thread t : workers) {
            t.join();
        }
        log.info("All workers terminated");
    }

}
