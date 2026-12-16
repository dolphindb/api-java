package com.xxdb.restart;

import com.xxdb.DBConnection;
import com.xxdb.data.*;
import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ResourceBundle;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static java.lang.Thread.sleep;
import static org.junit.Assert.*;

public class DBConnectionTest {
    private DBConnection conn;
    static ResourceBundle bundle = ResourceBundle.getBundle("com/xxdb/setup/settings");
    static String HOST = bundle.getString("HOST");
    static int PORT = Integer.parseInt(bundle.getString("PORT"));
    static int CONTROLLER_PORT = Integer.parseInt(bundle.getString("CONTROLLER_PORT"));
    static String[] ipports = bundle.getString("SITES").split(",");

    @Before
    public void setUp() throws IOException {
        conn = new DBConnection(false,false,true);
        try {
            if (!conn.connect(HOST, PORT, "admin", "123456")) {
                throw new IOException("Failed to connect to dolphindb server");
            }
        } catch (IOException ex) {
            ex.printStackTrace();
        }
    }

    @After
    public void tearDown() throws Exception {
        conn.close();
    }
    @Test
    public void Test_connect_EnableHighAvailability_false() throws IOException, InterruptedException {
        DBConnection conn = new DBConnection();
        conn.connect(HOST,CONTROLLER_PORT,"admin","123456",null,false);
        DBConnection conn1 = new DBConnection();
        conn1.connect(HOST,PORT,"admin","123456",null,false);
        BasicString nodeAliasTmp = (BasicString)conn1.run("getNodeAlias()");
        String nodeAlias = nodeAliasTmp.getString();
        try{
            conn.run("stopDataNode(\""+nodeAlias+"\")");
        }catch(Exception ex)
        {
            System.out.println(ex);
        }
        sleep(6000);
        //DBConnection conn1 = new DBConnection();
        conn1.connect(HOST,PORT,"admin","123456",null,false);
        String e = null;
        try{
            conn1.run("a=1;\n a");
        }catch(Exception ex)
        {
            e = ex.getMessage();
            System.out.println(ex);
        }
        assertNotNull(e);
        try{
            conn.run("startDataNode(\""+nodeAlias+"\")");
        }catch(Exception ex)
        {
            System.out.println(ex);
        }
        sleep(3000);
        conn1.connect(HOST,PORT,"admin","123456",null,false);
        conn1.run("a=1;\n a");
        assertEquals(true, conn1.isConnected());
        conn1.close();
    }
    @Test
    public void Test_connect_EnableHighAvailability_true() throws IOException, InterruptedException {
        DBConnection conn = new DBConnection();
        conn.connect(HOST,CONTROLLER_PORT,"admin","123456",null,false);
        DBConnection conn1 = new DBConnection();
        conn1.connect(HOST,PORT,"admin","123456",null,true);
        BasicString nodeAliasTmp = (BasicString)conn1.run("getNodeAlias()");
        String nodeAlias = nodeAliasTmp.getString();
        try{
            conn.run("stopDataNode(\""+nodeAlias+"\")");
        }catch(Exception ex)
        {
            System.out.println(ex);
        }
        sleep(6000);
        conn1.run("a=1;\n a");
        //The connection switches to a different node to execute the code
        try{
            conn.run("startDataNode(\""+nodeAlias+"\")");
        }catch(Exception ex)
        {
            System.out.println(ex);
        }
        sleep(3000);
        assertEquals(true, conn1.isConnected());
    }
    //@Test //AJ-287
    public void Test_getConnection_highAvailability_false() throws SQLException, ClassNotFoundException, IOException {
        String script = "def restart(n)\n" +
                "{\n" +
                "try{\n" +
                "stopDataNode(\""+HOST+":"+PORT+"\");\n" +
                "}catch(ex)\n"+
                "{print(ex)}\n"+
                "sleep(n);\n"+
                "try{\n" +
                "stopDataNode(\""+HOST+":"+PORT+"\");\n" +
                "}catch(ex)\n"+
                "{print(ex)}\n"+
                "}\n" +
                "submitJob(\"restart\",\"restart\",restart,1000);";
        conn = new DBConnection(false, false, false);
        conn.connect(HOST, CONTROLLER_PORT, "admin", "123456",null,false,null,true);
        conn.run(script);
        DBConnection conn1 = new DBConnection(false, false, false);
        conn1.connect(HOST, PORT, "admin", "123456",null,false,null,true);
        conn1.close();
        conn.close();
    }

    @Test
    public void Test_connect_EnableHighAvailability_true_1() throws IOException, InterruptedException {
        DBConnection conn1 = new DBConnection();
        conn1.connect(HOST,PORT,"admin","123456",null,true);
        conn.connect(HOST, CONTROLLER_PORT, "admin", "123456");
        BasicString nodeAliasTmp = (BasicString)conn1.run("getNodeAlias()");
        String nodeAlias = nodeAliasTmp.getString();
        try{
            conn.run("stopDataNode(\""+nodeAlias+"\")");
        }catch(Exception ex)
        {
            System.out.println(ex);
        }
        sleep(6000);
        System.out.println("-----------------------------------");
        conn1.run("a=1;\n a");
        //The connection switches to a different node to execute the code
        try{
            conn.run("startDataNode(\""+nodeAlias+"\")");
        }catch(Exception ex)
        {
            System.out.println(ex);
        }
        sleep(3000);
        assertEquals(true, conn1.isConnected());
    }
    @Test
    public void Test_reConnect_true() throws IOException, InterruptedException {
        DBConnection conn1 = new DBConnection();
        conn1.connect(HOST,PORT,"admin","123456",null,false,null,true);
        conn.connect(HOST, CONTROLLER_PORT, "admin", "123456");
        BasicString nodeAliasTmp = (BasicString)conn1.run("getNodeAlias()");
        String nodeAlias = nodeAliasTmp.getString();
        try{
            conn.run("stopDataNode(\""+nodeAlias+"\")");
        }catch(Exception ex)
        {
            System.out.println(ex);
        }
        sleep(6000);
        //conn1.run("a=1;\n a");
        //The connection switches to a different node to execute the code
        try{
            conn.run("stopDataNode(\""+HOST+":"+PORT+"\")");
        }catch(Exception ex)
        {
            System.out.println(ex);
        }
        sleep(3000);

        class MyThread extends Thread {
            @Override
            public void run() {
                try {
                    conn1.connect(HOST,PORT,"admin","123456",null,false,null,true);
                } catch (Exception e) {
                    // 捕获异常并打印错误信息
                    System.err.println(e.getMessage());
                }
            }
        }
        class MyThread1 extends Thread {
            @Override
            public void run() {
                try {
                    conn.run("startDataNode(\""+HOST+":"+PORT+"\")");
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
        }
        MyThread thread = new MyThread();
        thread.start();
        Thread.sleep(3000);
        MyThread1 thread1 = new MyThread1();
        thread1.start();
        thread1.join();
        Thread.sleep(8000);
        conn1.run("a=1;\n a");
        assertEquals(true, conn1.isConnected());
    }
    @Test //reConnect is not valid
    public void Test_reConnect_false() throws IOException, InterruptedException {
        DBConnection conn1 = new DBConnection();
        conn1.connect(HOST,PORT,"admin","123456",null,false,null,false);
        BasicString nodeAliasTmp = (BasicString)conn1.run("getNodeAlias()");
        String nodeAlias = nodeAliasTmp.getString();
        try{
            conn.run("stopDataNode(\""+nodeAlias+"\")");
        }catch(Exception ex)
        {
            System.out.println(ex);
        }
        sleep(6000);
        conn1.run("a=1;\n a");
        //The connection switches to a different node to execute the code
        try{
            conn.run("startDataNode(\""+nodeAlias+"\")");
        }catch(Exception ex)
        {
            System.out.println(ex);
        }
        sleep(3000);
        assertEquals(true, conn1.isConnected());
    }

    //    @Test
//    public void test_node_disConnect() throws IOException, InterruptedException {
//        DBConnection contr = new DBConnection();
//        contr.connect("192.168.0.69",28920,"admin","123456");
//        List<DBTask> tasks = new ArrayList<>();
//        ExclusiveDBConnectionPool pool = new ExclusiveDBConnectionPool(HOST,18921, "admin", "123456", 20, false, true);
//        class MyThread extends Thread {
//            @Override
//            public void run() {
//                while (true) {
//                    try {
//                        // 创建任务
//                        BasicDBTask task = new BasicDBTask("1..10");
//                        // 执行任务
//                        pool.execute(task);
//                        BasicIntVector data = null;
//                        if (task.isSuccessful()) {
//                            data = (BasicIntVector)task.getResult();
//                        } else {
//                            throw new Exception(task.getErrorMsg());
//                        }
//                        System.out.print(data.getString()+"\n");
//
//                        // 等待1秒
//                        Thread.sleep(1000);
//                    } catch (Exception e) {
//                        // 捕获异常并打印错误信息
//                        System.err.println("Error executing task: " + e.getMessage());
//                    }
//                }
//            }
//        }
//        class MyThread1 extends Thread {
//            @Override
//            public void run() {
//                while (true) {
//                    try {
//                        contr.run("try{stopDataNode('"+HOST+":18921')}catch(ex){}");
//                        contr.run("try{stopDataNode('"+HOST+":18922')}catch(ex){}");
//                        contr.run("try{stopDataNode('"+HOST+":18923')}catch(ex){}");
//                        Thread.sleep(1000);
//                        contr.run("try{stopDataNode('"+HOST+":18924')}catch(ex){}");
//                        Thread.sleep(5000);
//                        contr.run("try{startDataNode('"+HOST+":18921')}catch(ex){}");
//                        contr.run("try{startDataNode('"+HOST+":18922')}catch(ex){}");
//                        contr.run("try{startDataNode('"+HOST+":18923')}catch(ex){}");
//                        contr.run("try{startDataNode('"+HOST+":18924')}catch(ex){}");
//                        Thread.sleep(5000);
//                    } catch (Exception e) {
//                        // 捕获异常并打印错误信息
//                        System.err.println(e.getMessage());
//                    }
//                }
//            }
//        }
//
//        MyThread thread = new MyThread();
//        MyThread1 thread1 = new MyThread1();
//        thread.start();
//        Thread.sleep(5000);
//        thread1.start();
//        thread.join();
//    }

    @Ignore
    public void test_Disconnection_dfs() throws Exception {
        String HOST = "192.168.0.69";
        int PORT = 18921;
        String[] ha_site = new String[]{"192.168.0.69:18922", "192.168.0.69:18923", "192.168.0.69:18924"};
        DBConnection connection = new DBConnection(false, false, false);
        connection.connect(HOST, PORT, "admin", "123456",
                "", true, ha_site);
        connection.run("\n" +
                "dbPath = \"dfs://tableUpsert_test1\"\n" +
                "if(existsDatabase(dbPath)){\n" +
                "\tdropDatabase(dbPath)\n" +
                "}\n" +
                "t = table(take(1..10, 100) as id, 1..100 as id2, 100..1 as value)\n" +
                "db  = database(dbPath, RANGE,1 50 10000)\n" +
                "pt = db.createPartitionedTable(t,`pt,`id).append!(t)");
        BasicTable bt = (BasicTable) connection.run("table( take(1000,3000000) as id, 1..3000000 as id2, 1..3000000 as value);");
        List<Entity> values = new ArrayList<>();
        values.add(bt);
        System.out.println("---------------------------------Read data end------------------------------------");
        Thread.sleep(5000);
        System.out.println("Start Write!!!!!!!!!!!!!!!!!");//这句话出现后进行断网操作
        for (int i = 0; i < 100; i++) {
            connection.run("tableInsert{loadTable(\"dfs://tableUpsert_test1\",\"pt\")}", values);
            System.out.println("数据插入" + i + "次");
        }
        System.out.println("End Write!!!!!!!!!!!!!!!!!!!");
        BasicTable res = (BasicTable) connection.run("select count(*) from loadTable(\"dfs://tableUpsert_test1\",\"pt\")");
        //assertEquals(300000100,res.rows());
        System.out.println("The result is: \n" + res.getString());
        connection.close();
    }

    @Ignore//(timeout = 12000)
    public void test_DBConnection_run_NotLeader() throws Exception {
        DBConnection connection = new DBConnection();
        DBConnection.ConnectConfig connectConfig = DBConnection.ConnectConfig.builder()
                .hostName(HOST)
                .port(PORT)
                .userId("admin")
                .password("123456")
                .enableHighAvailability(true)
                .highAvailabilitySites(ipports)
                .build();
        connection.connect(connectConfig);
        System.out.println("!!!!!!!!!!!!!!!!makeExceptionResponse!!!!!!!!!!!!!!!!!");
        connection.run("makeExceptionResponse(\"NotLeader\",\"192.168.0.69:8804:dnode3\")");
        //切换到对应节点上面
        connection.close();
    }

    @Ignore//(timeout = 12000)
    public void test_DBConnection_run_UnknownLeader() throws Exception {
        DBConnection connection = new DBConnection();
        DBConnection.ConnectConfig connectConfig = DBConnection.ConnectConfig.builder()
                .hostName(HOST)
                .port(PORT)
                .userId("admin")
                .password("123456")
                .enableHighAvailability(true)
                .highAvailabilitySites(ipports)
                .build();
        connection.connect(connectConfig);
        System.out.println("!!!!!!!!!!!!!!!!makeExceptionResponse!!!!!!!!!!!!!!!!!");
        connection.run("makeExceptionResponse(\"UnknownLeader\",\"test\")");
        connection.close();
    }

    @Test(timeout = 120000)
    public void test_DBConnection_upload_retry_accumulate_disconnect() throws Exception {
        DBConnection conn = new DBConnection();
        conn.connect(HOST,CONTROLLER_PORT,"admin","123456",null,false);
        DBConnection conn1 = new DBConnection();
        DBConnection.ConnectConfig connectConfig = DBConnection.ConnectConfig.builder()
                .hostName(HOST)
                .port(PORT)
                .userId("admin")
                .password("123456")
                .enableHighAvailability(true)
                .highAvailabilitySites(ipports)
                .build();
        conn1.connect(connectConfig);
        BasicString nodeAliasTmp = (BasicString)conn1.run("getNodeAlias()");
        String nodeAlias = nodeAliasTmp.getString();

        Map<String, Entity> map = new HashMap<>();
        BasicTable t1 = (BasicTable)conn.run("table(1..10000000 as id,string(1..10000000) as sym,string(1..10000000) as sym1)");
        map.put("a", t1);
        map.put("b", t1);
        map.put("c", t1);

        class MyThread extends Thread {
            @Override
            public void run() {
                try {
                    long seconds = System.currentTimeMillis() / 1000;
                    System.out.println("秒时间戳: " + seconds);
                    conn1.upload(map);
                    long seconds1 = System.currentTimeMillis() / 1000;
                    System.out.println("秒时间戳: " + seconds1);
                    System.out.println("秒时间戳: " + (seconds1-seconds));
                } catch (Exception ex) {
                    // 捕获异常并打印错误信息
                    System.err.println( ex.getMessage());
                }
            }
        }
        class MyThread1 extends Thread {
            @Override
            public void run() {
                try{
                    conn.run("stopDataNode(\""+nodeAlias+"\")");
                    sleep(6000);
                }catch(Exception ex)
                {
                System.out.println(ex.getMessage());
                }
            }
        }
        MyThread thread = new MyThread();
        MyThread1 thread1 = new MyThread1();
        thread.start();
        thread1.start();
        thread.join();
        thread1.join();
        assertEquals(t1.getString(), ((BasicTable)conn1.run("a")).getString());
        assertEquals(t1.getString(), ((BasicTable)conn1.run("b")).getString());
        assertEquals(t1.getString(), ((BasicTable)conn1.run("c")).getString());
        try{
            conn.run("startDataNode(\""+nodeAlias+"\")");
        }catch(Exception ex)
        {
            System.out.println(ex);
        }
        sleep(3000);
        conn1.close();
    }

    // ======================= AJ-1046 ChunkResolutionException 有界重试 =======================

    private static class TimedRun {
        private final CountDownLatch done = new CountDownLatch(1);
        volatile Throwable error;
        volatile Entity result;
        volatile long elapsedMs;
        Thread thread;
    }

    private TimedRun asyncRun(final Callable<Entity> call) {
        final TimedRun run = new TimedRun();
        Thread thread = new Thread(new Runnable() {
            @Override
            public void run() {
                long start = System.nanoTime();
                try {
                    run.result = call.call();
                } catch (Throwable t) {
                    run.error = t;
                } finally {
                    run.elapsedMs = (System.nanoTime() - start) / 1_000_000L;
                    run.done.countDown();
                }
            }
        });
        run.thread = thread;
        thread.start();
        return run;
    }

    private DBConnection connectHA() throws IOException {
        DBConnection connection = new DBConnection();
        DBConnection.ConnectConfig connectConfig = DBConnection.ConnectConfig.builder()
                .hostName(HOST)
                .port(PORT)
                .userId("admin")
                .password("123456")
                .enableHighAvailability(true)
                .highAvailabilitySites(ipports)
                .build();
        connection.connect(connectConfig);
        return connection;
    }

    private DBConnection connectReconnectNonHA() throws IOException {
        DBConnection connection = new DBConnection();
        DBConnection.ConnectConfig connectConfig = DBConnection.ConnectConfig.builder()
                .hostName(HOST)
                .port(PORT)
                .userId("admin")
                .password("123456")
                .enableHighAvailability(false)
                .reconnect(true)
                .build();
        connection.connect(connectConfig);
        return connection;
    }

    @Test(timeout = 15000)
    public void test_DBConnection_run_ChunkResolution_nonHA_noRetry() throws Exception {
        // AJ-1046：普通非 HA、非 reconnect 连接（nodes_ 为空）不自动重放，直接抛原始异常，快速返回。
        long start = System.nanoTime();
        try {
            conn.run("makeExceptionResponse(\"ChunkResolutionException\",\"test\")");
            fail("Expected the ChunkResolutionException to be thrown directly on a non-HA connection.");
        } catch (IOException e) {
            long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
            assertTrue("expect original message, actual=" + e.getMessage(),
                    e.getMessage() != null && e.getMessage().contains("ChunkResolutionException"));
            assertTrue("non-HA must not retry, elapsed=" + elapsedMs, elapsedMs < 5000);
        }
    }

    @Test(timeout = 30000)
    public void test_DBConnection_run_ChunkResolution_reconnectTrue_nonHA_entersRetry() throws Exception {
        // AJ-1046：reconnect=true（非 HA）wire identity 门槛放宽到 !nodes_.isEmpty()，应进入有界重试，
        // 而不是像纯直连那样立即抛错。用“3 秒内仍未结束 + close 能及时终止”来验证已进入重试。
        final DBConnection connection = connectReconnectNonHA();
        try {
            TimedRun run = asyncRun(new Callable<Entity>() {
                public Entity call() throws Exception {
                    return connection.run("makeExceptionResponse(\"ChunkResolutionException\",\"test\")");
                }
            });
            assertFalse("reconnect=true (non-HA) should enter bounded retry, not fail fast",
                    run.done.await(3000, TimeUnit.MILLISECONDS));
        } finally {
            connection.close();
        }
    }

    @Test(timeout = 30000)
    public void test_DBConnection_run_functionArgs_ChunkResolution_entersRetry() throws Exception {
        // AJ-1046：函数调用（function + 参数）路径共用该策略，应进入有界重试。
        final DBConnection connection = connectHA();
        try {
            final List<Entity> args = new ArrayList<Entity>();
            args.add(new BasicString("ChunkResolutionException"));
            args.add(new BasicString("test"));
            TimedRun run = asyncRun(new Callable<Entity>() {
                public Entity call() throws Exception {
                    return connection.run("makeExceptionResponse", args);
                }
            });
            assertFalse("function/args path should enter bounded retry, not fail fast",
                    run.done.await(3000, TimeUnit.MILLISECONDS));
        } finally {
            connection.close();
        }
    }

    @Test(timeout = 30000)
    public void test_DBConnection_run_fetchSize_ChunkResolution_entersRetry() throws Exception {
        // AJ-1046：带 fetchSize 的初始分块请求路径共用该策略，应进入有界重试。
        final DBConnection connection = connectHA();
        try {
            TimedRun run = asyncRun(new Callable<Entity>() {
                public Entity call() throws Exception {
                    return connection.run("makeExceptionResponse(\"ChunkResolutionException\",\"test\")",
                            null, 4, 64, 8192, false, "", true, false);
                }
            });
            assertFalse("fetchSize initial chunk path should enter bounded retry, not fail fast",
                    run.done.await(3000, TimeUnit.MILLISECONDS));
        } finally {
            connection.close();
        }
    }

    @Test(timeout = 20000)
    public void test_DBConnection_run_ChunkInRecovery_HA_notRetried() throws Exception {
        // AJ-1046：非目标异常 <ChunkInRecovery> 不进入重试，快速抛出原始异常。
        DBConnection connection = connectHA();
        long start = System.nanoTime();
        try {
            connection.run("makeExceptionResponse(\"ChunkInRecovery\",\"test\")");
            fail("Expected the ChunkInRecoveryException to be thrown, not retried.");
        } catch (IOException e) {
            long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
            assertTrue("expect original message, actual=" + e.getMessage(),
                    e.getMessage() != null && e.getMessage().contains("ChunkInRecovery"));
            assertTrue("ChunkInRecovery must not enter retry, elapsed=" + elapsedMs, elapsedMs < 5000);
        } finally {
            connection.close();
        }
    }

    @Test(timeout = 20000)
    public void test_DBConnection_run_scriptContainingTag_notRetried() throws Exception {
        // AJ-1046：脚本/结果正文里出现标签字符串（非异常响应头）不进入重试，正常返回。
        DBConnection connection = connectHA();
        long start = System.nanoTime();
        try {
            BasicString result = (BasicString) connection.run("\"<ChunkResolutionException>not an error\"");
            long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
            assertEquals("<ChunkResolutionException>not an error", result.getString());
            assertTrue("plain string containing the tag must not trigger retry, elapsed=" + elapsedMs,
                    elapsedMs < 5000);
        } finally {
            connection.close();
        }
    }

    @Test(timeout = 30000)
    public void test_DBConnection_run_ChunkResolution_interruptStopsRetry() throws Exception {
        // AJ-1046：重试等待可被 Thread.interrupt() 及时终止。
        final DBConnection connection = connectHA();
        try {
            TimedRun run = asyncRun(new Callable<Entity>() {
                public Entity call() throws Exception {
                    return connection.run("makeExceptionResponse(\"ChunkResolutionException\",\"test\")");
                }
            });
            assertFalse("should be retrying before interrupt", run.done.await(2000, TimeUnit.MILLISECONDS));
            run.thread.interrupt();
            assertTrue("interrupt should stop retry promptly", run.done.await(5000, TimeUnit.MILLISECONDS));
            assertNotNull(run.error);
        } finally {
            connection.close();
        }
    }

    @Test(timeout = 30000)
    public void test_DBConnection_run_ChunkResolution_closeStopsRetry() throws Exception {
        // AJ-1046：重试等待期间调用 close() 可及时终止，不残留后台等待。
        final DBConnection connection = connectHA();
        TimedRun run = asyncRun(new Callable<Entity>() {
            public Entity call() throws Exception {
                return connection.run("makeExceptionResponse(\"ChunkResolutionException\",\"test\")");
            }
        });
        assertFalse("should be retrying before close", run.done.await(2000, TimeUnit.MILLISECONDS));
        connection.close();
        assertTrue("close should stop retry promptly", run.done.await(5000, TimeUnit.MILLISECONDS));
        assertNotNull(run.error);
    }
}
