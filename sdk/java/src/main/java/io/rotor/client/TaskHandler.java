package io.rotor.client;

@FunctionalInterface
public interface TaskHandler {
    /**
     * Processes one delivery. If it throws, the task is delivered again when its lease expires.
     *
     * <p>The thread is interrupted, and {@link TaskContext#isCancelled()} turns true, if the lease is lost or runs
     * out, or the consumer gives up waiting for it while stopping.
     */
    TaskResult handle(RotorTask task, TaskContext context) throws Exception;
}
