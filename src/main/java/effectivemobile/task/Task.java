package effectivemobile.task;

public sealed interface Task permits MapTask, ReduceTask, ShutdownTask {
}
