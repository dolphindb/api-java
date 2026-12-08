package com.xxdb;

import com.xxdb.comm.ErrorCodeInfo;
import com.xxdb.data.*;
import com.xxdb.io.Double2;
import com.xxdb.io.Long2;
import com.xxdb.multithreadedtablewriter.MultithreadedTableWriter;
import com.xxdb.route.AutoFitTableUpsert;
import com.xxdb.route.PartitionedTableAppender;
import junit.framework.Assert;
import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;

import java.io.IOException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.ResourceBundle;

import static com.xxdb.Prepare.PrepareUser_authMode;
import static com.xxdb.Prepare.checkData;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class ConnectionPoolTest {
    private static String dburl="dfs://demohash";
    private static String tableName="pt";
    private static DBConnectionPool pool = null;
    private static PartitionedTableAppender appender;
    private static DBConnection conn;
    static ResourceBundle bundle = ResourceBundle.getBundle("com/xxdb/setup/settings");
    static String HOST = bundle.getString("HOST");
    static int PORT = Integer.parseInt(bundle.getString("PORT"));
    static String[] ipports = bundle.getString("SITES").split(",");

    @Before
    public void setUp() throws IOException {
       conn = new DBConnection();
       conn.connect(HOST,PORT,"admin","123456",false);
       conn.run("share_table = exec name from objs(true) where shared=1\n" +
                "\tfor(t in share_table){\n" +
                "\t\ttry{clearTablePersistence(objByName(t))}catch(ex){}\n" +
                "\t\tundef(t, SHARED);\t\n" +
                "\t}");
    }
    @After
    public void tearDown() throws Exception {
    try{
        conn.run("if(existsDatabase(\"dfs://demohash\")){\n" +"\tdropDatabase(\"dfs://demohash\")\n" +                "}");
    }catch(Exception e){}
    try{
        conn.close();
    }catch(Exception e){}

    }

    //ExclusiveDBConnectionPool(String host, int port, String uid, String pwd, int count, boolean loadBalance, boolean enableHighAvailability)
    //ExclusiveDBConnectionPool(String host, int port, String uid, String pwd, int count, boolean loadBalance, boolean enableHighAvailability, String[] haSites, String initialScript,boolean compress, boolean useSSL, boolean usePython)
   // @Test(expected = RuntimeException.class)
    public void test_DBConnectionPool_host_error() throws IOException {
                DBConnectionPool pool1 = new ExclusiveDBConnectionPool("1",PORT,"admin","123456",5,false,false);
    }

    //@Test(expected = RuntimeException.class)
    public void test_DBConnectionPool_host_null() throws IOException {
        DBConnectionPool pool1 = new ExclusiveDBConnectionPool(null,PORT,"admin","123456",5,false,false);
    }

    //@Test(expected = RuntimeException.class)
    public void test_DBConnectionPool_port_error() throws IOException {
        DBConnectionPool pool1 = new ExclusiveDBConnectionPool(HOST,1,"admin","123456",5,false,false);
    }

    @Test(expected = RuntimeException.class)
    public void test_DBConnectionPool_uid_error() throws IOException {
        DBConnectionPool pool1 = new ExclusiveDBConnectionPool(HOST,PORT,"error","123456",5,false,false);
    }

    @Test(expected = RuntimeException.class)
    public void test_DBConnectionPool_uid_null() throws IOException {
        DBConnectionPool pool1 = new ExclusiveDBConnectionPool(HOST,PORT,null,"123456",5,false,false);
    }

    @Test(expected = RuntimeException.class)
    public void test_DBConnectionPool_password_error() throws IOException {
        DBConnectionPool pool1 = new ExclusiveDBConnectionPool(HOST,PORT,"admin","error",5,false,false);
    }

    @Test(expected = RuntimeException.class)
    public void test_DBConnectionPool_password_null() throws IOException {
        DBConnectionPool pool1 = new ExclusiveDBConnectionPool(HOST,PORT,"admin",null,5,false,false);
    }

    @Test(expected = RuntimeException.class)
    public void test_DBConnectionPool_count_0() throws IOException {
        DBConnectionPool pool1 = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456",0,false,false);
    }

    @Test(expected = RuntimeException.class)
    public void test_DBConnectionPool_count_minus() throws IOException {
        DBConnectionPool pool1 = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456",-1,false,false);
    }

    @Test
    public void test_DBConnectionPool_count_nomal() throws IOException {
        conn.run("t = streamTable(10:0,`a`b,[INT,INT]);" +
                "share t as t1");
        DBConnectionPool pool1 = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456",10,false,false);
        assertEquals(10,pool1.getConnectionCount());
        List<DBTask> tasks = new ArrayList<>();
        for (int i = 0; i < 100; i++){
            BasicDBTask task = new BasicDBTask("insert into t1 values(1,1);");
            tasks.add(task);
        }
        pool1.execute(tasks);
        BasicInt a = (BasicInt)conn.run("exec count(*) from t1");
        assertEquals(100,a.getInt());
        pool1.shutdown();
    }

    @Test
    public void test_DBConnectionPool_count_1() throws IOException {
        conn.run("t = streamTable(10:0,`a`b,[INT,INT]);" +
                "share t as t1");
        DBConnectionPool pool1 = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456",1,false,false);
        assertEquals(1,pool1.getConnectionCount());
        List<DBTask> tasks = new ArrayList<>();
        long startTime = System.currentTimeMillis();
        for (int i = 0; i < 10; i++){
            BasicDBTask task = new BasicDBTask("sleep(1000);");
            tasks.add(task);
        }
        pool1.execute(tasks);
        long completeTime1 = System.currentTimeMillis();
        long tcompleteTime = completeTime1 - startTime;
        assertEquals(true,tcompleteTime>10000);
        pool1.shutdown();
    }

    @Test
    public void test_DBConnectionPool_user_authMode_scram() throws Exception {
        PrepareUser_authMode("scramUser","123456","scram");
        conn.run("if(existsDatabase(\"dfs://testArrayVector\")){\n" +
                "dropDatabase(\"dfs://testArrayVector\")\n" +
                "}\n" +
                "db=database(\"dfs://testArrayVector\",RANGE,int(1..10),,\"TSDB\")\n" +
                "t = table(1000000:0,`sym`tradeDate`volume`valueTrade,[INT,DATETIME,INT[],DOUBLE])\n" +
                "pt = db.createPartitionedTable(t,`pt,`sym,,`tradeDate)");
        conn.run("grant(\"scramUser\", DB_OWNER, \"dfs://test*\");\n grant(\"scramUser\", DB_MANAGE);\n grant(\"scramUser\", TABLE_READ,\"*\");\n grant(\"scramUser\", TABLE_WRITE,\"dfs://testArrayVector/pt\");");
        ExclusiveDBConnectionPool pool = new ExclusiveDBConnectionPool(HOST,PORT,"scramUser","123456",3,false,false);
        PartitionedTableAppender appender = new PartitionedTableAppender("dfs://testArrayVector","pt","sym",pool);
        List<String> colNames = new ArrayList<>();
        colNames.add("sym");
        colNames.add("tradesDate");
        colNames.add("volume");
        colNames.add("valueTrade");
        List<Vector> cols = new ArrayList<>();
        BasicIntVector biv = new BasicIntVector(new int[]{1,2,3});
        cols.add(biv);
        BasicDateTimeVector bdtv = new BasicDateTimeVector(new int[]{10,20,30});
        cols.add(bdtv);
        List<Vector> value = new ArrayList<>();
        value.add(new BasicIntVector(new int[]{1,2,3}));
        value.add(new BasicIntVector(new int[]{4,5,6,7,8}));
        value.add(new BasicIntVector(new int[]{9,10,11,13,17,21}));
        BasicArrayVector bav = new BasicArrayVector(value);
        cols.add(bav);
        BasicDoubleVector bdv = new BasicDoubleVector(new double[]{1.1,3.6,7.9});
        cols.add(bdv);
        BasicTable bt = new BasicTable(colNames,cols);
        int x = appender.append(bt);
        BasicTable res = (BasicTable) conn.run("select * from loadTable(\"dfs://testArrayVector\",\"pt\");");
        assertEquals(3,res.rows());
        assertEquals(Entity.DATA_TYPE.DT_INT_ARRAY,res.getColumn(2).getDataType());
        System.out.println(res.getColumn(2).getString());
        pool.shutdown();
    }

    @Test
    public void test_countLessThanZero() throws IOException{
        try {
            pool = new ExclusiveDBConnectionPool(HOST, PORT, "admin", "123456", 0, true, true);
        }catch(RuntimeException re){
            assertEquals("The thread count can not be less than 0",re.getMessage());
        }
    }

    @Test
    public void test_loadBalanceFalse() throws Exception {
        String script = "\n" +
                "t = table(nanotimestamp(1..10)  as date,1..10 as sym)\n" +
                "db2=database(\"\",RANGE,0 2 4 6 8 10)\n" +
                "db1=database(\"\",RANGE,month(2020.01M)+0..100*5)\n" +
                "if(existsDatabase(\"dfs://demohash\")){\n" +
                "\tdropDatabase(\"dfs://demohash\")\n" +
                "}\n" +
                "db =database(\"dfs://demohash\",COMPO,[db2,db1])\n" +
                "pt = db.createPartitionedTable(t,`pt,`sym`date)";
        conn.run(script);
        pool = new ExclusiveDBConnectionPool(HOST, PORT, "admin", "123456", 3, false, true);
        appender = new PartitionedTableAppender(dburl, tableName, "date", pool);
        List<String> colNames = new ArrayList<String>(2);
        colNames.add("date");
        colNames.add("sym");
        List<Vector> cols = new ArrayList<Vector>(2);
        BasicNanoTimestampVector date = new BasicNanoTimestampVector(10000);
        for (int i =0 ;i<10000;i+=4) {
            date.setNanoTimestamp(i, LocalDateTime.of(2020, 01, 01, 02, 05, 00, 000000000));
            date.setNanoTimestamp(i+1, LocalDateTime.of(2020, 02, 01, 03, 05, 22, 000000000));
            date.setNanoTimestamp(i+2, LocalDateTime.of(2020, 03, 01, 04, 05, 06, 000000000));
            date.setNanoTimestamp(i+3, LocalDateTime.of(2020, 04, 01, 05, 05, 50, 000000000));
        }
        cols.add(date);
        BasicIntVector sym = new BasicIntVector(10000);
        for (int i =0 ;i<10000;i++) {
            sym.setInt(i, 1);
        }
        cols.add(sym);
        for (int i =0 ;i<1000;i++) {
            int m = appender.append(new BasicTable(colNames, cols));
            assertEquals(10000,m);
        }
        BasicInt re = (BasicInt) conn.run("pt= loadTable(\"dfs://demohash\",`pt)\n" +
                "exec count(*) from pt");
        assertEquals(10000000,re.getInt());
        BasicTable table = (BasicTable)conn.run("select * from loadTable(\"dfs://demohash\",`pt)");
        assertEquals(date.getString(),table.getColumn("date").getString());
        assertEquals(sym.getString(),table.getColumn("sym").getString());
        pool.shutdown();
    }

    @Test
    public void test_DBConnectionPool_haSite() throws Exception {
        ExclusiveDBConnectionPool tmp_pool = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456", 10, true, true, ipports,null,true,false,false);
        conn.run("db_path = \"dfs://test_DBConnectionPool_haSite\";\n" +
                "if(existsDatabase(db_path)){\n" +
                "        dropDatabase(db_path)\n" +
                "}\n" +
                "db = database(db_path, VALUE, 1..100);\n" +
                "t = table(10:0,`id`sym`price`nodePort,[INT,SYMBOL,DOUBLE,INT])\n" +
                "pt1 = db.createPartitionedTable(t,`pt1,`id)");
        List<DBTask> tasks = new ArrayList<>();
        for (int i = 0; i < 100; i++){
            BasicDBTask task = new BasicDBTask("t = table(int(take("+i+",100)) as id,rand(`a`b`c`d,100) as sym,int(rand(100,100)) as price,take(getNodePort(),100) as node);"+
                    "pt = loadTable(\"dfs://test_DBConnectionPool_haSite\",`pt1);"+
                    "pt.append!(t)");
            tasks.add(task);
        }
        tmp_pool.execute(tasks);
        tmp_pool.waitForThreadCompletion();
        BasicInt re = (BasicInt) conn.run("int(exec count(*) from loadTable(\"dfs://test_DBConnectionPool_haSite\",`pt1))");
        assertEquals(10000,re.getInt());
        BasicIntVector nodes_port_re = (BasicIntVector) conn.run("exec nodePort from loadTable(\"dfs://test_DBConnectionPool_haSite\",`pt1) group by nodePort order by nodePort");
        BasicIntVector nodes_port_ex = (BasicIntVector) conn.run("exec value from pnodeRun(getNodePort) order by value");
        for(int i = 0;i<nodes_port_re.rows();i++){
            assertEquals(nodes_port_re.getInt(i),nodes_port_ex.getInt(i));
        }
        tmp_pool.shutdown();
    }

    @Test
    public void test_DBConnectionPool_haSite_ha_false() throws Exception {
        DBConnectionPool tmp_pool = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456", 10, true, false, ipports,null,true,false,false);
        conn.run("db_path = \"dfs://test_DBConnectionPool_haSite\";\n" +
                "if(existsDatabase(db_path)){\n" +
                "        dropDatabase(db_path)\n" +
                "}\n" +
                "db = database(db_path, VALUE, 1..100);\n" +
                "t = table(10:0,`id`sym`price`nodePort,[INT,SYMBOL,DOUBLE,INT])\n" +
                "pt1 = db.createPartitionedTable(t,`pt1,`id)");
        List<DBTask> tasks = new ArrayList<>();
        for (int i = 0; i < 100; i++){
            BasicDBTask task = new BasicDBTask("t = table(int(take("+i+",100)) as id,rand(`a`b`c`d,100) as sym,int(rand(100,100)) as price,take(getNodePort(),100) as node);"+
                    "pt = loadTable(\"dfs://test_DBConnectionPool_haSite\",`pt1);"+
                    "pt.append!(t)");
            tasks.add(task);
        }
        tmp_pool.execute(tasks);
        tmp_pool.waitForThreadCompletion();
        BasicInt re = (BasicInt) conn.run("int(exec count(*) from loadTable(\"dfs://test_DBConnectionPool_haSite\",`pt1))");
        assertEquals(10000,re.getInt());
        BasicIntVector nodes_port_re = (BasicIntVector) conn.run("exec nodePort from loadTable(\"dfs://test_DBConnectionPool_haSite\",`pt1) group by nodePort order by nodePort");
        BasicIntVector nodes_port_ex = (BasicIntVector) conn.run("exec value from pnodeRun(getNodePort) order by value");
        for(int i = 0;i<nodes_port_re.rows();i++){
            assertEquals(nodes_port_re.getInt(i),nodes_port_ex.getInt(i));
        }
        tmp_pool.shutdown();
    }


    @Test
    public void test_DBConnectionPool_haSite_loadBalance_false() throws Exception {
        DBConnectionPool tmp_pool = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456", 10, false, false, ipports,null,true,false,false);
        conn.run("db_path = \"dfs://test_DBConnectionPool_haSite\";\n" +
                "if(existsDatabase(db_path)){\n" +
                "        dropDatabase(db_path)\n" +
                "}\n" +
                "db = database(db_path, VALUE, 1..100);\n" +
                "t = table(10:0,`id`sym`price`nodePort,[INT,SYMBOL,DOUBLE,INT])\n" +
                "pt1 = db.createPartitionedTable(t,`pt1,`id)");
        List<DBTask> tasks = new ArrayList<>();
        for (int i = 0; i < 100; i++){
            BasicDBTask task = new BasicDBTask("t = table(int(take("+i+",100)) as id,rand(`a`b`c`d,100) as sym,int(rand(100,100)) as price,take(getNodePort(),100) as node);"+
                    "pt = loadTable(\"dfs://test_DBConnectionPool_haSite\",`pt1);"+
                    "pt.append!(t)");
            tasks.add(task);
        }
        tmp_pool.execute(tasks);
        tmp_pool.waitForThreadCompletion();
        BasicInt re = (BasicInt) conn.run("int(exec count(*) from loadTable(\"dfs://test_DBConnectionPool_haSite\",`pt1))");
        assertEquals(10000,re.getInt());
        BasicIntVector nodes_port_re = (BasicIntVector) conn.run("exec nodePort from loadTable(\"dfs://test_DBConnectionPool_haSite\",`pt1) group by nodePort order by nodePort");
        BasicInt nodes_port_ex = (BasicInt) conn.run("getNodePort()");
        for(int i = 0;i<nodes_port_re.rows();i++){
            assertEquals(nodes_port_ex.getInt(),nodes_port_re.getInt(i));
        }
        tmp_pool.shutdown();
    }

    @Test(expected = ArithmeticException.class)
    public void test_DBConnectionPool_haSite_zero() throws Exception {
        String[] tmp_null = {};
        DBConnectionPool tmp_pool = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456", 10, true, true,tmp_null,null,true,false,false);
    }

    @Test
    public void test_DBConnectionPool_haSite_null() throws Exception {
        DBConnectionPool tmp_pool = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456", 10, true, true, null,null,true,false,false);
        conn.run("db_path = \"dfs://test_DBConnectionPool_haSite\";\n" +
                "if(existsDatabase(db_path)){\n" +
                "        dropDatabase(db_path)\n" +
                "}\n" +
                "db = database(db_path, VALUE, 1..100);\n" +
                "t = table(10:0,`id`sym`price`nodePort,[INT,SYMBOL,DOUBLE,INT])\n" +
                "pt1 = db.createPartitionedTable(t,`pt1,`id)");
        List<DBTask> tasks = new ArrayList<>();
        for (int i = 0; i < 100; i++){
            BasicDBTask task = new BasicDBTask("t = table(int(take("+i+",100)) as id,rand(`a`b`c`d,100) as sym,int(rand(100,100)) as price,take(getNodePort(),100) as node);"+
                    "pt = loadTable(\"dfs://test_DBConnectionPool_haSite\",`pt1);"+
                    "pt.append!(t)");
            tasks.add(task);
        }
        tmp_pool.execute(tasks);
        tmp_pool.waitForThreadCompletion();
        BasicInt re = (BasicInt) conn.run("int(exec count(*) from loadTable(\"dfs://test_DBConnectionPool_haSite\",`pt1))");
        assertEquals(10000,re.getInt());
        BasicIntVector nodes_port_re = (BasicIntVector) conn.run("exec nodePort from loadTable(\"dfs://test_DBConnectionPool_haSite\",`pt1) group by nodePort order by nodePort");
        BasicIntVector nodes_port_ex = (BasicIntVector) conn.run("exec port from rpc(getControllerAlias(),getClusterPerf) where mode= 0 or mode =4 order by port");
        for(int i = 0;i<nodes_port_re.rows();i++){
            assertEquals(nodes_port_re.getInt(i),nodes_port_ex.getInt(i));
        }
        tmp_pool.shutdown();
    }

    @Test
    public void test_DBConnectionPool_execute_sync() throws Exception {
        DBConnectionPool tmp_pool = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456", 5,false,false);
        List<DBTask> tasks = new ArrayList<>();
        for (int i = 0; i < 20; i++){
            BasicDBTask task = new BasicDBTask("sleep(1000)");
            tasks.add(task);
        }
        long startTime = System.currentTimeMillis();
        tmp_pool.execute(tasks);
        long completeTime1 = System.currentTimeMillis();
        long tcompleteTime = completeTime1 - startTime;
        assertEquals(true,tcompleteTime>4000);
        for (int i = 0; i < 10; i++){
            assertEquals(true,tasks.get(i).isSuccessful());
        }
        tmp_pool.shutdown();
    }

    public class pool_test implements Runnable {
        private DBConnectionPool pool;
        private List<DBTask> tasks;
        public pool_test(DBConnectionPool pool,List<DBTask> tasks) {
            this.pool = pool;
            this.tasks = tasks;
        }
        @Override
        public void run() {
            pool.execute(tasks);
        }
    }
    @Test
    public void test_DBConnectionPool_task_async() throws Exception {
        DBConnectionPool pool_task_async = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456", 4,false,false);
        List<DBTask> tasks = new ArrayList<>();
        for (int i = 0; i < 20; i++){
            BasicDBTask task = new BasicDBTask("sleep(1000)");
            tasks.add(task);
        }
        Thread thread1 = new Thread(new pool_test(pool_task_async,tasks));
        thread1.start();
        long startTime = System.currentTimeMillis();
        for (int i = 0; i < 20; i++){
            assertEquals(false,tasks.get(i).isSuccessful());
        }
        thread1.join();
        pool_task_async.waitForThreadCompletion();
        pool_task_async.shutdown();
        long completeTime1 = System.currentTimeMillis();
        long tcompleteTime = completeTime1 - startTime;
//        System.out.println("@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@");
//        System.out.println(startTime);
//        System.out.println(completeTime1);
//        System.out.println(tcompleteTime);
//        System.out.println("@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@");
        assertEquals(true,tcompleteTime>5000);
        thread1.interrupt();
        pool_task_async.shutdown();
    }

    @Test
    public void test_pool_execute_decimal_arrayvector() throws Exception {
        ExclusiveDBConnectionPool pool = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456",3,false,false);
        String script=("\n" +
                "t = table(1000:0, `col0`col1`col2`col3`col4`col5`col6, [DECIMAL32(0)[],DECIMAL32(1)[],DECIMAL32(3)[],DECIMAL64(0)[],DECIMAL64(1)[],DECIMAL64(4)[],DECIMAL64(8)[]])\n" +
                "share t as ptt;\n"+
                "col0=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "col1=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "col2=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "col3=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "col4=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "col5=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "col6=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "t.tableInsert(col0,col1,col2,col3,col4,col5,col6)\n"+
                "\n" );
        List<DBTask> tasks = new ArrayList<>();
        BasicDBTask task = new BasicDBTask(script);
        tasks.add(task);
        pool.execute(tasks);
        pool.waitForThreadCompletion();
        BasicTable res = (BasicTable) conn.run("ptt");
        assertEquals(7,res.columns());
        assertEquals(2,res.rows());
        assertEquals("[[1,3,100000],[-1,0,0]]",res.getColumn(0).getString());
        assertEquals("[[1.0,3.0,100000.0],[-1.0,0.0,0.1]]",res.getColumn(1).getString());
        assertEquals("[[1.000,3.000,100000.000],[-1.000,0.000,0.123]]",res.getColumn(2).getString());
        assertEquals("[[1,3,100000],[-1,0,0]]",res.getColumn(3).getString());
        assertEquals("[[1.0,3.0,100000.0],[-1.0,0.0,0.1]]",res.getColumn(4).getString());
        assertEquals("[[1.0000,3.0000,100000.0000],[-1.0000,0.0000,0.1235]]",res.getColumn(5).getString());
        assertEquals("[[1.00000000,3.00001000,100000.00000000],[-1.00000000,0.00000000,0.12345679]]",res.getColumn(6).getString());
        pool.shutdown();
    }

    @Test
    public void test_pool_execute_decimal_arrayvector_compress_true() throws Exception {
        ExclusiveDBConnectionPool pool = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456",3,false,false,null,"",true,false,false);
        String script=("\n" +
                "t = table(1000:0, `col0`col1`col2`col3`col4`col5`col6, [DECIMAL32(0)[],DECIMAL32(1)[],DECIMAL32(3)[],DECIMAL64(0)[],DECIMAL64(1)[],DECIMAL64(4)[],DECIMAL64(8)[]])\n" +
                "share t as ptt;\n"+
                "col0=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "col1=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "col2=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "col3=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "col4=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "col5=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "col6=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n"+
                "t.tableInsert(col0,col1,col2,col3,col4,col5,col6)\n"+
                "\n" );
        List<DBTask> tasks = new ArrayList<>();
        BasicDBTask task = new BasicDBTask(script);
        tasks.add(task);
        pool.execute(tasks);
        pool.waitForThreadCompletion();
        BasicTable res = (BasicTable) conn.run("ptt");
        assertEquals(7,res.columns());
        assertEquals(2,res.rows());
        assertEquals("[[1,3,100000],[-1,0,0]]",res.getColumn(0).getString());
        assertEquals("[[1.0,3.0,100000.0],[-1.0,0.0,0.1]]",res.getColumn(1).getString());
        assertEquals("[[1.000,3.000,100000.000],[-1.000,0.000,0.123]]",res.getColumn(2).getString());
        assertEquals("[[1,3,100000],[-1,0,0]]",res.getColumn(3).getString());
        assertEquals("[[1.0,3.0,100000.0],[-1.0,0.0,0.1]]",res.getColumn(4).getString());
        assertEquals("[[1.0000,3.0000,100000.0000],[-1.0000,0.0000,0.1235]]",res.getColumn(5).getString());
        assertEquals("[[1.00000000,3.00001000,100000.00000000],[-1.00000000,0.00000000,0.12345679]]",res.getColumn(6).getString());
        pool.shutdown();
    }
    @Test
    public void test_pool_execute_decimal128_arrayvector() throws Exception {
        ExclusiveDBConnectionPool pool = new ExclusiveDBConnectionPool(HOST, PORT, "admin", "123456", 3, false, false);
        String script = ("\n" +
                "t = table(1000:0, `col0`col1`col2`col3`col4, [DECIMAL128(0)[],DECIMAL128(4)[],DECIMAL128(10)[],DECIMAL128(19)[],DECIMAL128(37)[]])\n" +
                "share t as ptt;\n" +
                "col0=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n" +
                "col1=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n" +
                "col2=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n" +
                "col3=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n" +
                "col4=[[1,3.0000000000000000000000000000001,0.9999999999999999999999999999999999999],[-3.0000000000000000000000000000001,0,0.123456789]]\n" +
                "t.tableInsert(col0,col1,col2,col3,col4)\n" +
                "\n");
        List<DBTask> tasks = new ArrayList<>();
        BasicDBTask task = new BasicDBTask(script);
        tasks.add(task);
        pool.execute(tasks);
        pool.waitForThreadCompletion();
        BasicTable res = (BasicTable) conn.run("ptt");
        assertEquals(5, res.columns());
        assertEquals(2, res.rows());
        assertEquals("[[1,3,100000],[-1,0,0]]",res.getColumn(0).getString());
        assertEquals("[[1.0000,3.0000,100000.0000],[-1.0000,0.0000,0.1235]]",res.getColumn(1).getString());
        assertEquals("[[1.0000000000,3.0000100000,100000.0000000000],[-1.0000000000,0.0000000000,0.1234567890]]",res.getColumn(2).getString());
        assertEquals("[[1.0000000000000000000,3.0000100000000000000,99999.9999999999849005056],[-1.0000000000000000000,0.0000000000000000000,0.1234567890000000000]]",res.getColumn(3).getString());
        assertEquals("[[1.0000000000000000000000000000000000000,3.0000000000000000000000000000000000000,1.0000000000000000000000000000000000000],[-3.0000000000000000000000000000000000000,0.0000000000000000000000000000000000000,0.1234567889999999866557890289987485696]]",res.getColumn(4).getString());
        pool.shutdown();
    }
    @Test
    public void test_pool_execute_decimal128_arrayvector_compress_true() throws Exception {
        ExclusiveDBConnectionPool pool = new ExclusiveDBConnectionPool(HOST, PORT, "admin", "123456", 3, false, false);
        String script = ("\n" +
                "t = table(1000:0, `col0`col1`col2`col3`col4, [DECIMAL128(0)[],DECIMAL128(4)[],DECIMAL128(10)[],DECIMAL128(19)[],DECIMAL128(37)[]])\n" +
                "share t as ptt;\n" +
                "col0=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n" +
                "col1=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n" +
                "col2=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n" +
                "col3=[[1,3.00001,99999.99999999999],[-1,0,0.123456789]]\n" +
                "col4=[[1,3.0000000000000000000000000000001,0.9999999999999999999999999999999999999],[-3.0000000000000000000000000000001,0,0.123456789]]\n" +
                "t.tableInsert(col0,col1,col2,col3,col4)\n" +
                "\n");
        List<DBTask> tasks = new ArrayList<>();
        BasicDBTask task = new BasicDBTask(script);
        tasks.add(task);
        pool.execute(tasks);
        pool.waitForThreadCompletion();
        BasicTable res = (BasicTable) conn.run("ptt");
        assertEquals(5, res.columns());
        assertEquals(2, res.rows());
        assertEquals("[[1,3,100000],[-1,0,0]]",res.getColumn(0).getString());
        assertEquals("[[1.0000,3.0000,100000.0000],[-1.0000,0.0000,0.1235]]",res.getColumn(1).getString());
        assertEquals("[[1.0000000000,3.0000100000,100000.0000000000],[-1.0000000000,0.0000000000,0.1234567890]]",res.getColumn(2).getString());
        assertEquals("[[1.0000000000000000000,3.0000100000000000000,99999.9999999999849005056],[-1.0000000000000000000,0.0000000000000000000,0.1234567890000000000]]",res.getColumn(3).getString());
        assertEquals("[[1.0000000000000000000000000000000000000,3.0000000000000000000000000000000000000,1.0000000000000000000000000000000000000],[-3.0000000000000000000000000000000000000,0.0000000000000000000000000000000000000,0.1234567889999999866557890289987485696]]",res.getColumn(4).getString());
        pool.shutdown();
    }
    @Test
    public void test_pool_execute_timeout_10000() throws Exception {
        ExclusiveDBConnectionPool connectionPool = new ExclusiveDBConnectionPool(HOST, PORT,
                "admin", "123456", 3, false, true,
                ipports,"", false, false, false);
        long start = System.nanoTime();
        connectionPool.execute(new BasicDBTask("sleep(10000);sleep(10000);"), 10000);
        long end = System.nanoTime();
        System.out.println((end - start) / 1000000);
        assertEquals(true,(end - start) / 1000000>=10000);
        connectionPool.waitForThreadCompletion();
        connectionPool.shutdown();
    }
    @Test
    public void test_pool_execute_timeout_5000() throws Exception {
        ExclusiveDBConnectionPool connectionPool = new ExclusiveDBConnectionPool(HOST, PORT,
                "admin", "123456", 3, false, true,
                ipports,"", false, false, false);
        long start = System.nanoTime();
        connectionPool.execute(new BasicDBTask("sleep(10000);"), 5000);
        long end = System.nanoTime();
        System.out.println((end - start) / 1000000);
        assertEquals(true,(end - start) / 1000000<=6000);
        connectionPool.waitForThreadCompletion();
        connectionPool.shutdown();
    }
    //@Test
    public void test_pool_execute_timeout_negative() throws Exception {
        ExclusiveDBConnectionPool connectionPool = new ExclusiveDBConnectionPool(HOST, PORT,
                "admin", "123456", 3, false, true,
                ipports,"", false, false, false);
        long start = System.nanoTime();
        connectionPool.execute(new BasicDBTask("sleep(10000);"), -1);
        long end = System.nanoTime();
        System.out.println((end - start) / 1000000);
        assertEquals(true,(end - start) / 1000000>=10000);
        connectionPool.waitForThreadCompletion();
        connectionPool.shutdown();
    }
    //@Test
    public void test_pool_execute_timeout_listTask() throws Exception {
        ExclusiveDBConnectionPool connectionPool = new ExclusiveDBConnectionPool(HOST, PORT,
                "admin", "123456", 3, false, true,
                ipports,"", false, false, false);
        long start = System.nanoTime();
        List<DBTask> tasks = new ArrayList<>();
        for (int i = 0; i < 100; i++){
            BasicDBTask task = new BasicDBTask("sleep(10000);");
            tasks.add(task);
        }
        //connectionPool.execute(tasks,-1);
        long end = System.nanoTime();
        System.out.println((end - start) / 1000000);
        assertEquals(true,(end - start) / 1000000>=10000);
        connectionPool.waitForThreadCompletion();
        connectionPool.shutdown();
    }
    @Test
    public void test_pool_BasicDBTask_timeout_greater_than_script_runTime() throws Exception {
        ExclusiveDBConnectionPool connectionPool = new ExclusiveDBConnectionPool(HOST, PORT,
                "admin", "123456", 3, true, true,
                ipports,"", false, false, false);
        long start = System.nanoTime();
        BasicDBTask bt = new BasicDBTask("t1 = now();\n do {if(t1 + 10 * 1000 < now())\n break} \n while(true);");
        connectionPool.execute(bt,20000);
        long end = System.nanoTime();
        System.out.println((end - start) / 1000000);
        assertEquals(true,(end - start) / 1000000>=10000);
        assertEquals(true,(end - start) / 1000000<=10100);
        connectionPool.waitForThreadCompletion();
        connectionPool.shutdown();
    }
    @Test
    public void test_pool_BasicDBTask_timeout_less_than_script_runTime() throws Exception {
        ExclusiveDBConnectionPool connectionPool = new ExclusiveDBConnectionPool(HOST, PORT,
                "admin", "123456", 3, true, true,
                ipports,"", false, false, false);
        long start = System.nanoTime();
        BasicDBTask bt = new BasicDBTask("t111 = now();\n do {if(t111 + 10 * 1000 < now())\n break} \n while(true);");
        connectionPool.execute(bt,5000);
        long end = System.nanoTime();
        System.out.println((end - start) / 1000000);
        assertEquals(true,(end - start) / 1000000>=5000);
        assertEquals(true,(end - start) / 1000000<=6100);
        connectionPool.waitForThreadCompletion();
        connectionPool.shutdown();
    }
    @Test
    public void test_pool_BasicDBTask_timeout_less_than_script_runTime_0() throws Exception {
        ExclusiveDBConnectionPool connectionPool = new ExclusiveDBConnectionPool(HOST, PORT,
                "admin", "123456", 3, true, true,
                ipports,"", false, false, false);
        long start = System.nanoTime();
        BasicDBTask bt = new BasicDBTask("t1111 = now();\n do {if(t1111 + 10 * 1000 < now())\n break} \n while(true);");
        connectionPool.execute(bt,0);
        long end = System.nanoTime();
        System.out.println((end - start) / 1000000);
        assertEquals(true,(end - start) / 1000000>=10000);
        assertEquals(true,(end - start) / 1000000<=10100);
        connectionPool.waitForThreadCompletion();
        connectionPool.shutdown();
    }
    @Test
    public void test_pool_BasicDBTask_timeout_less_than_script_runTime_1() throws Exception {
        ExclusiveDBConnectionPool connectionPool = new ExclusiveDBConnectionPool(HOST, PORT,
                "admin", "123456", 3, true, true,
                ipports,"", false, false, false);
        long start = System.nanoTime();
        BasicDBTask bt = new BasicDBTask("t1 = now();\n do {if(t1 + 10 * 1000 < now())\n break} \n while(true);");
        connectionPool.execute(bt,1);
        long end = System.nanoTime();
        System.out.println((end - start) / 1000000);
        assertEquals(true,(end - start) / 1000000<=100);
        connectionPool.waitForThreadCompletion();
        connectionPool.shutdown();
    }
    @Test
    public void test_pool_BasicDBTask_timeout_equal_script_runTime() throws Exception {
        ExclusiveDBConnectionPool connectionPool = new ExclusiveDBConnectionPool(HOST, PORT,
                "admin", "123456", 3, true, true,
                ipports,"", false, false, false);
        long start = System.nanoTime();
        BasicDBTask bt = new BasicDBTask("t1111 = now();\n do {if(t1111 + 10 * 1000 < now())\n break} \n while(true);");
        connectionPool.execute(bt,10000);
        long end = System.nanoTime();
        System.out.println((end - start) / 1000000);
        assertEquals(true,(end - start) / 1000000>=10000);
        assertEquals(true,(end - start) / 1000000<=10100);
        connectionPool.waitForThreadCompletion();
        connectionPool.shutdown();
    }

    @Test(timeout = 120000)
    public void test_ChunkInTransaction_insert() throws Exception {
        String script = "dbName = \"dfs://test_ChunkInTransaction\"\n" +
                "if(exists(dbName)){\n" +
                "\tdropDatabase(dbName)\t\n" +
                "}\n" +
                "db=database(dbName, VALUE,1..6)\n" +
                "t=table(1:0, `volume`valueTrade, [INT, DOUBLE])\n" +
                " ;share t as t1;\tcreatePartitionedTable(dbHandle=db, table=t, tableName=`pt, partitionColumns=[\"volume\"])\n";
        conn.run(script);
        ExclusiveDBConnectionPool pool = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456",3,false,false);
        PartitionedTableAppender appender = new PartitionedTableAppender("dfs://test_ChunkInTransaction","pt","volume", pool);
        PartitionedTableAppender appender1 = new PartitionedTableAppender("dfs://test_ChunkInTransaction","pt","volume", pool);

        List<String> colNames = Arrays.asList("volume", "valueTrade");
        BasicIntVector volume = new BasicIntVector(new int[]{1, 2, 3, 4, 5, 6, 7, 8, 9, 10});
        BasicDoubleVector valueTrade = new BasicDoubleVector(Arrays.asList(1.0, 2.9, 3.9, 4.9, 5.9, 6.7, 7.7, 8.7, 9.7, 10.7));
        List<Vector> cols = Arrays.asList(volume, valueTrade);
        BasicTable table = new BasicTable(colNames, cols);

        class MyThread1 extends Thread {
            @Override
            public void run() {
                try {
                    int rows = appender.append(table);
                    System.out.println("rows：" + rows);
                } catch (Exception e) {
                    // 捕获异常并打印错误信息
                    System.err.println( e.getMessage());
                }
            }
        }
        final String[] re = {null};

        class MyThread2 extends Thread {
            @Override
            public void run() {
                try {
                    int rows1 = appender1.append(table);
                    System.out.println("rows1：" + rows1);
                } catch (Exception e) {
                    // 捕获异常并打印错误信息
                    System.err.println(e.getMessage());
                    re[0] = e.getMessage();

                }
            }
        }

        MyThread1 thread1 = new MyThread1();
        MyThread2 thread2 = new MyThread2();
        thread1.start();
        Thread.sleep(5);
        thread2.start();
        thread1.join();
        thread2.join();
        System.out.println(re[0].toString());
        assertEquals(true, re[0].toString().contains("is currently locked and in use"));
        pool.shutdown();
    }

    @Test
    public void test_DBConnectionPool_count_minimumPoolSize_maximumPoolSize() throws IOException, InterruptedException {
        conn.run("t = streamTable(10:0,`a`b,[INT,INT]);" +
                "share t as t1");
        ExclusiveDBConnectionPool pool1 = new ExclusiveDBConnectionPool(HOST,PORT,"admin","123456",10,false,false);
        assertEquals(10,pool1.getConnectionCount());
        assertEquals(10,pool1.getMinimumPoolSize());
        assertEquals(10,pool1.getMaximumPoolSize());
        assertEquals(10,pool1.getCurrentConnectionCount());
        assertEquals(0,pool1.getActiveConnectionsCount());
        assertEquals(10,pool1.getIdleConnectionsCount());
        assertEquals(600000,pool1.getIdleTimeout());
        List<DBTask> tasks = new ArrayList<>();
        for (int i = 0; i < 100; i++){
            BasicDBTask task = new BasicDBTask("sleep(1000);insert into t1 values(1,1);");
            tasks.add(task);
        }
        Thread threads1 = new Thread(() -> {
            pool1.execute(tasks);
        });
        threads1.start();
        Thread.sleep(10);
        assertEquals(10,pool1.getCurrentConnectionCount());
        assertEquals(10,pool1.getActiveConnectionsCount());
        assertEquals(0,pool1.getIdleConnectionsCount());
        threads1.join();
        assertEquals(10,pool1.getCurrentConnectionCount());
        assertEquals(0,pool1.getActiveConnectionsCount());
        assertEquals(10,pool1.getIdleConnectionsCount());
        BasicInt a = (BasicInt)conn.run("exec count(*) from t1");
        assertEquals(100,a.getInt());
//        等待10分钟不会自动关闭释放连接
//        Thread.sleep(600010);
//        assertEquals(10,pool1.getCurrentConnectionCount());
//        System.out.println("pool1.getConnectionCount():" + pool1.getConnectionCount());
//        System.out.println("pool1.getActiveConnectionsCount():" + pool1.getActiveConnectionsCount());
//        System.out.println("pool1.getIdleConnectionsCount():" + pool1.getIdleConnectionsCount());
        pool1.shutdown();
    }

    @Test(timeout = 30000)
    public void Test_ExclusiveDBConnectionPool_MinimumPoolSize_equal_MaximumPoolSize() throws Exception {
        ExclusiveDBConnectionPool pool = new ExclusiveDBConnectionPool(HOST, PORT, "admin", "123456", 5,5, 10000,false, false);
        assertEquals(5,pool.getCurrentConnectionCount());
        assertEquals(0,pool.getActiveConnectionsCount());
        assertEquals(5,pool.getIdleConnectionsCount());
        assertEquals(10000, pool.getIdleTimeout());
        List<DBTask> tasks = new ArrayList<>();
        for (int i = 0; i < 5; i++){
            BasicDBTask task = new BasicDBTask("sleep(1000);");
            tasks.add(task);
        }
        Thread threads1 = new Thread(() -> {
            pool.execute(tasks);
        });
        threads1.start();
        Thread.sleep(900);

        assertEquals(5,pool.getCurrentConnectionCount());
        assertEquals(5,pool.getActiveConnectionsCount());
        assertEquals(0,pool.getIdleConnectionsCount());
        threads1.join();

        assertEquals(5,pool.getCurrentConnectionCount());
        assertEquals(0,pool.getActiveConnectionsCount());
        assertEquals(5,pool.getIdleConnectionsCount());
        Thread.sleep(10100);
        assertEquals(5,pool.getCurrentConnectionCount());
        assertEquals(0,pool.getActiveConnectionsCount());
        assertEquals(5,pool.getIdleConnectionsCount());
        pool.shutdown();
    }

    @Test(timeout = 40000)
    public void Test_ExclusiveDBConnectionPool_MinimumPoolSize_less_MaximumPoolSize() throws Exception {
        ExclusiveDBConnectionPool pool = new ExclusiveDBConnectionPool(HOST, PORT, "admin", "123456", 5, 10, 10000, false, false);
        assertEquals(5,pool.getCurrentConnectionCount());
        assertEquals(0,pool.getActiveConnectionsCount());
        assertEquals(5,pool.getIdleConnectionsCount());
        List<DBTask> tasks = new ArrayList<>();
        for (int i = 0; i < 10; i++){
            BasicDBTask task = new BasicDBTask("sleep(7000);");
            tasks.add(task);
        }
        Thread threads1 = new Thread(() -> {
            pool.execute(tasks);
        });
        threads1.start();
        Thread.sleep(6000);
        assertEquals(10,pool.getCurrentConnectionCount());
        assertEquals(10,pool.getActiveConnectionsCount());
        assertEquals(0,pool.getIdleConnectionsCount());
        threads1.join();
        assertEquals(10,pool.getCurrentConnectionCount());
        assertEquals(0,pool.getActiveConnectionsCount());
        assertEquals(10,pool.getIdleConnectionsCount());
        Thread.sleep(10100);
        //closeIdleConnections_Auto
        assertEquals(5,pool.getCurrentConnectionCount());
        assertEquals(0,pool.getActiveConnectionsCount());
        assertEquals(5,pool.getIdleConnectionsCount());
        pool.shutdown();
    }

    private long poolRunCost(boolean compress, boolean runCompress, int rows) throws Exception {
        ExclusiveDBConnectionPool pool = new ExclusiveDBConnectionPool(
                HOST, PORT, "admin", "123456", 3,
                false, false, null, null, compress, false, false);

        String script = String.format("table(take(1.0, %d) as x, take(2024.01.01, %d) as d)", rows, rows);
        pool.execute(new BasicDBTask(script));
        // 取多次最小值，抗 GC 与网络抖动
        long best = Long.MAX_VALUE;
        for (int r = 0; r < 5; r++) {
            long t0 = System.nanoTime();
            pool.execute(new BasicDBTask(script,runCompress));
            best = Math.min(best, System.nanoTime() - t0);
        }
        System.out.println("compress=" + compress + "," + "runCompress=" + runCompress + ", cost=" + best / 1_000_000 + " ms");
        pool.shutdown();
        return best;
    }

    @Test
    public void Test_DBConnectionPool_Compress() throws Exception {
        long best1 = poolRunCost(false,false, 5_000_000);
        long best2 = poolRunCost(false,true, 5_000_000);
        long best3 = poolRunCost(true,false, 5_000_000);
        long best4 = poolRunCost(true,true, 5_000_000);
        assertEquals(true,best1 > best2);
        assertEquals(true,best3 > best4);
    }

    @Ignore
    public void test_DBConnectionPool_execute_NotLeader() throws IOException, InterruptedException {
        ExclusiveDBConnectionPool pool =
                new ExclusiveDBConnectionPool(HOST, PORT, "admin", "123456", 1, false, true);
        BasicDBTask task = new BasicDBTask("makeExceptionResponse(\"NotLeader\",\"192.168.0.69:8804:dnode3\")");
        pool.execute(task);
        pool.shutdown();
    }

    @Ignore
    public void test_DBConnectionPool_execute_UnknownLeader() throws IOException, InterruptedException {
        ExclusiveDBConnectionPool pool =
                new ExclusiveDBConnectionPool(HOST, PORT, "admin", "123456", 1, false, true);
        BasicDBTask task = new BasicDBTask("makeExceptionResponse(\"UnknownLeader\",\"test\")");
        pool.execute(task);
        pool.shutdown();
    }

    @Ignore//指定了sites
    public void test_DBConnectionPool_execute_UnknownLeader_1() throws IOException, InterruptedException {
        ExclusiveDBConnectionPool pool =
                new ExclusiveDBConnectionPool(HOST, PORT, "admin", "123456", 1, false, true,ipports,null,false,false,false);
        BasicDBTask task = new BasicDBTask("makeExceptionResponse(\"UnknownLeader\",\"test\")");
        pool.execute(task);
        pool.shutdown();
    }
    @Test
    public void test_DBConnectionPool_execute_timeout() throws IOException, InterruptedException {
        ExclusiveDBConnectionPool pool =
                new ExclusiveDBConnectionPool(HOST, PORT, "admin", "123456", 1, false, false);
        BasicDBTask task = new BasicDBTask("sleep(3000); sleep(3000);1");
        pool.execute(task, 200);
        assertEquals(true, task.isFinished());
        assertEquals(false, task.isSuccessful());
        assertEquals(true, task.getErrorMsg().contains("DolphinDB task timed out"));
        BasicDBTask task1 = new BasicDBTask("sleep(1000); 1");
        pool.execute(task1, 1200);//不超时
        assertEquals(true, task1.isFinished());
        assertEquals(true, task1.isSuccessful());
        assertEquals(null, task1.getErrorMsg());
        BasicDBTask task2 = new BasicDBTask("sleep(1000); 1");
        pool.execute(task2, 200);//超时
        assertEquals(true, task2.isFinished());
        assertEquals(false, task2.isSuccessful());
        assertEquals(true, task2.getErrorMsg().contains("DolphinDB task timed out"));
        Thread.sleep(5500);
        assertEquals(true, task.isFinished());
        assertEquals(false, task.isSuccessful());
        assertEquals(true, task1.isFinished());
        assertEquals(true, task1.isSuccessful());
        assertEquals(true, task2.isFinished());
        assertEquals(false, task2.isSuccessful());
    }
    @Test
    public void test_DBConnectionPool_execute_totalTimeoutMs() throws IOException, InterruptedException {
        ExclusiveDBConnectionPool pool =
                new ExclusiveDBConnectionPool(HOST, PORT, "admin", "123456", 1, false, false);
        BasicDBTask task = new BasicDBTask("sleep(3000); sleep(3000);1");
        pool.execute(task, 2000,2000);
        System.out.println(task.isFinished());
        System.out.println(task.isSuccessful());
        System.out.println(task.getErrorMsg());
        BasicDBTask task1 = new BasicDBTask("sleep(1000); 1");
        pool.execute(task1, 1200,1200);//不超时,排队时间超时
        Thread.sleep(1200);
        assertEquals(true, task.isFinished());
        assertEquals(false, task.isSuccessful());
        assertEquals(true, task1.isFinished());
        assertEquals(true, task1.isSuccessful());
    }
}

