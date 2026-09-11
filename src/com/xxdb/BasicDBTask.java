package com.xxdb;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import com.xxdb.data.BasicStringVector;
import com.xxdb.data.Entity;

public class BasicDBTask implements DBTask {
	private String script;
	private List<Entity> args;
	private DBConnection conn;
	private Entity result = null;
	private volatile String errMsg = null;
	private volatile TaskStatus status = TaskStatus.PENDING;
	private CountDownLatch latch;
	private boolean started = false;

	public BasicDBTask(String script, List<Entity> args) {
		this.script = script;
		this.args = args;
		latch = new CountDownLatch(1);
	}

	public BasicDBTask(String script) {
		this(script, null);
	}

	@Override
	public Entity call() {
		synchronized (this) {
			if (status != TaskStatus.PENDING) {
				return result;
			}
			started = true;
		}
		try {
			if (args != null)
				result = conn.run(script, args);
			else
				result = conn.run(script);
			synchronized (this) {
				status = TaskStatus.SUCCESS;
			}
		} catch (Exception t) {
			synchronized (this) {
				result = null;
				errMsg = errMsg == null ? t.getMessage() : t.getMessage() + "; " + errMsg;
				status = TaskStatus.FAILED;
			}
		} finally {
			finish();
		}
		return result;
	}

	@Override
	public void setDBConnection(DBConnection conn) {
		this.conn = conn;
	}

	@Override
	public Entity getResult() {
		if (status != TaskStatus.SUCCESS) {
			throw new RuntimeException("Current status is: " + status + "!");
		} else {
			return result;
		}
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
		return status != TaskStatus.PENDING;
	}

	public void waitFor(int timeOut) {
		try {
			if (timeOut > 0) {
				boolean completed = latch.await(timeOut, TimeUnit.MILLISECONDS);
				if (!completed) {
					cancelAfterTimeout(timeOut);
				}
			} else {
				latch.await();
			}
		} catch (Exception e) {
			e.printStackTrace();
		}
	}

	synchronized boolean startTaskIfPending(DBConnection connection) {
		if (status != TaskStatus.PENDING || started) {
			return false;
		}
		setDBConnection(connection);
		started = true;
		return true;
	}

	synchronized boolean isCancelledBeforeExecution() {
		return !started && status == TaskStatus.FAILED;
	}

	private synchronized void cancelAfterTimeout(int timeOut) {
		if (status != TaskStatus.PENDING) {
			return;
		}
		if (!started) {
			errMsg = "Timed out after " + timeOut + " ms waiting for completion; task cancelled before execution.";
			status = TaskStatus.FAILED;
			latch.countDown();
			return;
		}
		DBConnection connection = null;
		try {
			connection = createCancellationConnection();
			connection.connect(conn.getHostName(), conn.getPort(), conn.getUserId(), conn.getPwd());
			String sessionId = conn.getSessionID();
			BasicStringVector bs = (BasicStringVector) connection.run(
					"exec rootJobId from getConsoleJobs() where sessionId = " + sessionId);
			List<Entity> arguments = new ArrayList<>();
			arguments.add(bs);
			connection.run("cancelConsoleJob", arguments);
		} catch (Exception e) {
			String message = "Cancellation failed: "
					+ (e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
			errMsg = errMsg == null ? message : errMsg + "; " + message;
		} finally {
			if (connection != null) {
				connection.close();
			}
		}
	}

	DBConnection createCancellationConnection() {
		return new DBConnection(false, false, false, false, true);
	}

	public void finish() {
		latch.countDown();
	}

	private enum TaskStatus {
		PENDING,
		SUCCESS,
		FAILED
	}
}
