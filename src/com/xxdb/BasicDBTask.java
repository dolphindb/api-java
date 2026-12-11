package com.xxdb;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.xxdb.data.Entity;

public class BasicDBTask implements DBTask {
	private final String script;
	private final List<Entity> args;
	private final Boolean runCompress;
	private volatile DBConnection conn;
	private volatile Entity result = null;
	private volatile String errMsg = null;
	private volatile TaskStatus status = TaskStatus.PENDING;
	private boolean submitted = false;
	private final CountDownLatch completionLatch = new CountDownLatch(1);
	private final CountDownLatch executionLatch = new CountDownLatch(1);
	private final CountDownLatch executionStartLatch = new CountDownLatch(1);
	private volatile long executionStartNanos;
	private volatile boolean executionStarted;
	private volatile boolean failedDueToNoLiveWorkers;

	public BasicDBTask(String script, List<Entity> args) {
		this(script, args, null);
	}

	public BasicDBTask(String script) {
		this(script, null);
	}

	public BasicDBTask(String script, boolean compress) {
		this(script, null, Boolean.valueOf(compress));
	}

	public BasicDBTask(String script, List<Entity> args, boolean compress) {
		this(script, args, Boolean.valueOf(compress));
	}

	private BasicDBTask(String script, List<Entity> args, Boolean compress) {
		this.runCompress = compress;
		this.script = script;
		this.args = args;
	}

	@Override
	public Entity call() {
		Entity taskResult = null;
		String taskError = null;
		boolean successful = false;
		try {
			if (runCompress == null) {
				if (args != null)
					taskResult = conn.run(script, args);
				else
					taskResult = conn.run(script);
			} else if (args != null) {
				taskResult = conn.run(script, args, runCompress);
			} else {
				taskResult = conn.run(script, false, runCompress);
			}
			successful = true;
		} catch (Exception t) {
			taskError = t.getMessage();
			if (taskError == null) {
				taskError = t.getClass().getName();
			}
		} finally {
			completeExecution(successful, taskResult, taskError);
		}
		return result;
	}

	@Override
	public void setDBConnection(DBConnection conn) {
		markRunning(conn);
	}

	@Override
	public Entity getResult() {
		if (status != TaskStatus.SUCCESS) {
			throw new RuntimeException("Current status is: " + status + "!");
		}
		return result;
	}

	@Override
	public String getErrorMsg() {
		return errMsg;
	}

	@Override
	public boolean isSuccessful() {
		return status == TaskStatus.SUCCESS;
	}

	@Override
	public String getScript() {
		return script;
	}

	@Override
	public boolean isFinished() {
		TaskStatus current = status;
		return current != TaskStatus.PENDING && current != TaskStatus.RUNNING;
	}

	/**
	 * Wait for the task to reach a caller-visible terminal state.
	 * <p>
	 * This method only waits. A timeout here does not put the task into
	 * {@link TaskStatus#TIMED_OUT} or cancel a Server job; the task can remain
	 * {@link TaskStatus#RUNNING} with {@code errMsg == null}. Only
	 * {@code ExclusiveDBConnectionPool.execute(task, timeout)} owns that
	 * transition.
	 *
	 * @param timeOut timeout in milliseconds; non-positive values wait indefinitely
	 */
	public void waitFor(int timeOut) {
		try {
			awaitCompletion(timeOut);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	/**
	 * Return the current task status.
	 */
	public TaskStatus getStatus() {
		return status;
	}

	boolean awaitCompletion(int timeOut) throws InterruptedException {
		if (timeOut > 0) {
			return completionLatch.await(timeOut, TimeUnit.MILLISECONDS);
		}
		completionLatch.await();
		return true;
	}

	boolean awaitCompletionNanos(long timeoutNanos) throws InterruptedException {
		if (timeoutNanos > 0L) {
			return completionLatch.await(timeoutNanos, TimeUnit.NANOSECONDS);
		}
		return completionLatch.getCount() == 0;
	}

	boolean awaitExecution(long timeOut, TimeUnit unit) throws InterruptedException {
		if (timeOut > 0) {
			return executionLatch.await(timeOut, unit);
		}
		executionLatch.await();
		return true;
	}

	/**
	 * Wait until a worker starts this task, or until the task reaches a terminal
	 * state without starting. Queue time is not part of {@code execute(task, timeout)}.
	 */
	boolean awaitExecutionStart() throws InterruptedException {
		executionStartLatch.await();
		return true;
	}

	boolean awaitExecutionStartNanos(long timeoutNanos) throws InterruptedException {
		if (timeoutNanos > 0L) {
			return executionStartLatch.await(timeoutNanos, TimeUnit.NANOSECONDS);
		}
		return executionStartLatch.getCount() == 0;
	}

	long executionStartNanos() {
		return executionStartNanos;
	}

	boolean hasExecutionStarted() {
		return executionStarted;
	}

	synchronized boolean markRunning(DBConnection connection) {
		if (status != TaskStatus.PENDING) {
			return false;
		}
		conn = connection;
		executionStartNanos = System.nanoTime();
		executionStarted = true;
		status = TaskStatus.RUNNING;
		executionStartLatch.countDown();
		return true;
	}

	synchronized boolean markTimedOut(String message) {
		if (status != TaskStatus.PENDING && status != TaskStatus.RUNNING) {
			return false;
		}
		result = null;
		errMsg = message;
		status = TaskStatus.TIMED_OUT;
		completionLatch.countDown();
		executionStartLatch.countDown();
		return true;
	}

	boolean markFailed(String message) {
		return markFailed(message, false);
	}

	boolean markFailedNoLiveWorkers(String message) {
		return markFailed(message, true);
	}

	private synchronized boolean markFailed(String message, boolean noLiveWorkers) {
		if (status != TaskStatus.PENDING && status != TaskStatus.RUNNING) {
			return false;
		}
		result = null;
		errMsg = message;
		if (noLiveWorkers) {
			failedDueToNoLiveWorkers = true;
		}
		status = TaskStatus.FAILED;
		completionLatch.countDown();
		executionStartLatch.countDown();
		return true;
	}

	boolean isFailedDueToNoLiveWorkers() {
		return failedDueToNoLiveWorkers;
	}

	/**
	 * Count down the execution latch when a queued task is removed without
	 * {@link #call()}. Same latch as {@link #markExecutionFinished()}; the names
	 * record why the worker is done with the task.
	 */
	void markExecutionSkipped() {
		executionLatch.countDown();
		executionStartLatch.countDown();
	}

	/**
	 * Count down the execution latch after {@link #call()} returns, including
	 * abort-induced failures.
	 */
	void markExecutionFinished() {
		executionLatch.countDown();
	}

	boolean isPending() {
		return status == TaskStatus.PENDING;
	}

	synchronized boolean reserveSubmission() {
		if (submitted || status != TaskStatus.PENDING) {
			return false;
		}
		submitted = true;
		return true;
	}

	synchronized void releaseSubmission() {
		if (status == TaskStatus.PENDING) {
			submitted = false;
		}
	}

	/**
	 * Retained for source and binary compatibility. Completion is owned by the
	 * task state machine; calling this method before a terminal state must not
	 * make a pending task appear complete.
	 */
	public void finish() {
		if (isFinished()) {
			completionLatch.countDown();
		}
	}

	private synchronized void completeExecution(boolean successful, Entity taskResult, String taskError) {
		if (status != TaskStatus.PENDING && status != TaskStatus.RUNNING) {
			return;
		}
		if (successful) {
			result = taskResult;
			errMsg = null;
			status = TaskStatus.SUCCESS;
		} else {
			result = null;
			errMsg = taskError;
			status = TaskStatus.FAILED;
		}
		completionLatch.countDown();
		executionStartLatch.countDown();
	}

	public enum TaskStatus {
		PENDING,
		RUNNING,
		SUCCESS,
		FAILED,
		TIMED_OUT
	}
}
