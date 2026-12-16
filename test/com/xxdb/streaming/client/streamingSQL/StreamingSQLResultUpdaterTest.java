package com.xxdb.streaming.client.streamingSQL;

import com.xxdb.DBConnection;
import com.xxdb.data.*;
import com.xxdb.data.Vector;
import org.junit.*;
import org.junit.rules.TestName;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static com.xxdb.Prepare.*;
import static com.xxdb.Prepare.checkData;
import static com.xxdb.streaming.client.streamingSQL.StreamingSQLClientTest.writer_data;
import static com.xxdb.streaming.client.streamingSQL.StreamingSQLClientTest.writerdata_array;
import static java.lang.Thread.sleep;

public class StreamingSQLResultUpdaterTest {
    private static String T1;
    private static String T2;
    @Rule
    public TestName testName = new TestName();
    public static DBConnection conn;
    public static DBConnection conn1;
    static ResourceBundle bundle = ResourceBundle.getBundle("com/xxdb/setup/settings");
    static String HOST = bundle.getString("HOST");
    static int PORT = Integer.parseInt(bundle.getString("PORT"));

    @BeforeClass
    public static void setUp() throws IOException {
        try {clear_env_1();}catch (Exception e){}
    }

    @Before
    public void clear() throws IOException {
        String[] names = uniqueSqlTableNames(testName.getMethodName());
        T1 = names[0];
        T2 = names[1];
        conn = new DBConnection();
        try {
            if (!conn.connect(HOST, PORT, "admin", "123456")) {
                throw new IOException("Failed to connect to dolphindb server");
            }
        } catch (IOException ex) {
            ex.printStackTrace();
        }
        clearStreamingSQL(conn);
    }

    @After
    public void after() throws IOException, InterruptedException {
        try {clear_env();}catch (Exception e){}
        conn.close();
    }

    public static void Preparedata(String dataType) throws IOException {
        String script = "share keyedTable(`id, 1:0, `id`time`value, [SYMBOL, TIMESTAMP, "+dataType +"]) as " + T1 + ";\n" +
                "share keyedTable(`id, 1:0, `id`time`value, [SYMBOL, TIMESTAMP, "+dataType +"]) as " + T2 + ";";
        conn.run(script);
        DBConnection conn = new DBConnection();
        conn.connect(HOST,PORT,"admin","123456");
        conn.run(script);
    }

    public static void wait(BasicTable bt) throws InterruptedException {
        int count = 0;
        int count1= 0;
        int count2= 1;
        sleep(1000);
        while (!(count1==count2)&&count<=100)
        {
            count=count++;
            count1 = bt.rows();
            System.out.println("count1:"+bt.rows());
            sleep(1000);
            count2 = bt.rows();
            System.out.println("count2:"+bt.rows());
        }
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update() throws IOException, InterruptedException {
        Preparedata("DOUBLE");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, " + T1 + ".value+" + T2 + ".value as value FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".time = " + T2 + ".time order by id, value";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1,1,1);
        writer_data(100,"" + T1 + "","double");
        writer_data(100,"" + T2 + "","double");
        sleep(1000);
        System.out.println(bt.getString());
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex, bt);
        //update
        conn.run("update " + T1 + " set value = value+10");
        conn.run("update " + T2 + " set value = value+10.4");
        sleep(1000);
        BasicTable ex1 = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex1, bt);
        //update
        conn.run("update " + T1 + " set value = NULL where id in(`A+string(1..10))");
        conn.run("update " + T2 + " set value = NULL where id in(`A+string(1..20))");
        sleep(500);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_allDateType() throws IOException, InterruptedException {
        Preparedata_keyTable(100, T1, T2);
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, " + T1 + ".boolv, " + T1 + ".charv, " + T1 + ".shortv, " + T1 + ".intv, " + T1 + ".longv, " + T1 + ".doublev, " + T1 + ".floatv, " + T1 + ".datev, " + T1 + ".monthv, " + T1 + ".timev, " + T1 + ".minutev, " + T1 + ".secondv, " + T1 + ".datetimev, " + T1 + ".timestampv, " + T1 + ".nanotimev, " + T1 + ".nanotimestampv, " + T1 + ".stringv, " + T1 + ".datehourv, " + T1 + ".uuidv, " + T1 + ".ippaddrv, " + T1 + ".INT128v, " + T1 + ".blobv, " + T1 + ".pointv, " + T1 + ".complexv, " + T1 + ".decimal32v, " + T1 + ".decimal64v, " + T1 + ".decimal128v, " + T1 + ".intv+" + T2 + ".intv as value  FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".tv = " + T2 + ".tv order by id, boolv,charv,shortv,intv,longv";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1,1,1);
        sleep(1000);
        System.out.println(bt.getString());
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.getString());
        checkData(ex, bt);
        //update
        conn.run("update " + T1 + " set boolv=true, charv='1', shortv=1, intv=1, longv=1, doublev=1.0, floatv=1.0, datev=date(now()), monthv=month(now()), timev=time(now()), minutev=minute(now()), secondv=second(now()), datetimev=datetime(now()), timestampv=timestamp(now()), nanotimev=nanotime(now()), nanotimestampv=nanotimestamp(now()), stringv=\"erere\", datehourv=datehour(now()), uuidv=uuid(\"5d212a78-cc48-e3b1-4235-b4d91473ee87\"), ippaddrv=ipaddr(\"192.168.100.10\"), int128v=int128(\"e1671797c52e15f763380b45e841ec32\"), blobv=\"blobbbbbbb@@@##$%^&*()!\", pointv=point(1,1), complexv=complex(1,1), decimal32v=decimal32(1,1), decimal64v=decimal64(1,1), decimal128v=decimal128 (1,1) where  id in(`A+string(1..30))");
        conn.run("update " + T2 + " set boolv=true, charv='1', shortv=1, intv=1, longv=1, doublev=1.0, floatv=1.0, datev=date(now()), monthv=month(now()), timev=time(now()), minutev=minute(now()), secondv=second(now()), datetimev=datetime(now()), timestampv=timestamp(now()), nanotimev=nanotime(now()), nanotimestampv=nanotimestamp(now()), stringv=\"erere\", datehourv=datehour(now()), uuidv=uuid(\"5d212a78-cc48-e3b1-4235-b4d91473ee87\"), ippaddrv=ipaddr(\"192.168.100.10\"), int128v=int128(\"e1671797c52e15f763380b45e841ec32\"), blobv=\"blobbbbbbb@@@##$%^&*()!\", pointv=point(1,1), complexv=complex(1,1), decimal32v=decimal32(1,1), decimal64v=decimal64(1,1), decimal128v=decimal128 (1,1) where  id in(`A+string(20..30))");
        sleep(500);
        BasicTable ex1 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex1, bt);
        //update
        conn.run("update " + T1 + " set boolv=NULL, charv=NULL, shortv=NULL, intv=NULL, longv=NULL, doublev=NULL, floatv=NULL, datev=NULL, monthv=NULL, timev=NULL, minutev=NULL, secondv=NULL, datetimev=NULL, timestampv=NULL, nanotimev=NULL, nanotimestampv=NULL, stringv=NULL, datehourv=NULL, uuidv=NULL, ippaddrv=NULL, INT128v=NULL, blobv=NULL, pointv=NULL, complexv=NULL, decimal32v=NULL, decimal64v=NULL, decimal128v=NULL where  id in(`A+string(1..10))");
        conn.run("update " + T2 + " set boolv=NULL, charv=NULL, shortv=NULL, intv=NULL, longv=NULL, doublev=NULL, floatv=NULL, datev=NULL, monthv=NULL, timev=NULL, minutev=NULL, secondv=NULL, datetimev=NULL, timestampv=NULL, nanotimev=NULL, nanotimestampv=NULL, stringv=NULL, datehourv=NULL, uuidv=NULL, ippaddrv=NULL, INT128v=NULL, blobv=NULL, pointv=NULL, complexv=NULL, decimal32v=NULL, decimal64v=NULL, decimal128v=NULL where  id in(`A+string(1..20))");
        sleep(1000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);

        //update
        conn.run("update " + T1 + " set boolv=true, charv='1', shortv=1, intv=1, longv=1, doublev=1.0, floatv=1.0, datev=date(now()), monthv=month(now()), timev=time(now()), minutev=minute(now()), secondv=second(now()), datetimev=datetime(now()), timestampv=timestamp(now()), nanotimev=nanotime(now()), nanotimestampv=nanotimestamp(now()), stringv=\"erere\", datehourv=datehour(now()), uuidv=uuid(\"5d212a78-cc48-e3b1-4235-b4d91473ee87\"), ippaddrv=ipaddr(\"192.168.100.10\"), int128v=int128(\"e1671797c52e15f763380b45e841ec32\"), blobv=\"blobbbbbbb@@@##$%^&*()!\", pointv=point(1,1), complexv=complex(1,1), decimal32v=decimal32(1,1), decimal64v=decimal64(1,1), decimal128v=decimal128 (1,1) where  id in(`A+string(30..31))");
        conn.run("update " + T2 + " set boolv=true, charv='1', shortv=1, intv=1, longv=1, doublev=1.0, floatv=1.0, datev=date(now()), monthv=month(now()), timev=time(now()), minutev=minute(now()), secondv=second(now()), datetimev=datetime(now()), timestampv=timestamp(now()), nanotimev=nanotime(now()), nanotimestampv=nanotimestamp(now()), stringv=\"erere\", datehourv=datehour(now()), uuidv=uuid(\"5d212a78-cc48-e3b1-4235-b4d91473ee87\"), ippaddrv=ipaddr(\"192.168.100.10\"), int128v=int128(\"e1671797c52e15f763380b45e841ec32\"), blobv=\"blobbbbbbb@@@##$%^&*()!\", pointv=point(1,1), complexv=complex(1,1), decimal32v=decimal32(1,1), decimal64v=decimal64(1,1), decimal128v=decimal128 (1,1) where  id in(`A+string(32..33))");
        sleep(1000);
        BasicTable ex3 = (BasicTable)conn.run(sqlStr1);
        checkData(ex3, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_bool() throws IOException, InterruptedException {
        Preparedata("BOOL[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","bool");
        writerdata_array(100,5,"" + T2 + "","bool");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_char() throws IOException, InterruptedException {
        Preparedata("CHAR[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","char");
        writerdata_array(100,5,"" + T2 + "","char");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_short() throws IOException, InterruptedException {
        Preparedata("SHORT[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","short");
        writerdata_array(100,5,"" + T2 + "","short");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_int() throws IOException, InterruptedException {
        Preparedata("INT[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","int");
        writerdata_array(100,5,"" + T2 + "","int");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_same_rows_many_times() throws IOException, InterruptedException {
        Preparedata("INT[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","int");
        writerdata_array(100,5,"" + T2 + "","int");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value ;\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value ;");
        sleep(2000);
        BasicTable ex1 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex1, bt);
        //update  如果整列更新成空值， server 也会有问题 ，先不管
//        conn.run("insert into " + T1 + " values (`A601,2025.08.26sqlt12:36:23.639,);\n" +
//                "tmptt =(exec * FROM " + T1 + " where id = `A601 limit 1)[0];\n" +
//                "update " + T1 + " set  value=tmptt.value ;\n" +
//                "update " + T2 + " set  value=tmptt.value ;");
//        Thread.sleep(2000);
//        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
//        System.out.println(bt.getString());
//        checkData(ex2, bt);

        conn.run("tmptt =(exec * FROM " + T1 + " where id = `A20 limit 1)[0];\n" +
                "update " + T1 + " set  value=tmptt.value ;\n" +
                "update " + T2 + " set  value=tmptt.value ;");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);

        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_long() throws IOException, InterruptedException {
        Preparedata("LONG[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","long");
        writerdata_array(100,5,"" + T2 + "","long");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_double() throws IOException, InterruptedException {
        Preparedata("DOUBLE[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","double");
        writerdata_array(100,5,"" + T2 + "","double");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_float() throws IOException, InterruptedException {
        Preparedata("FLOAT[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","float");
        writerdata_array(100,5,"" + T2 + "","float");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_date() throws IOException, InterruptedException {
        Preparedata("DATE[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","date");
        writerdata_array(100,5,"" + T2 + "","date");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_month() throws IOException, InterruptedException {
        Preparedata("MONTH[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","month");
        writerdata_array(100,5,"" + T2 + "","month");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_time() throws IOException, InterruptedException {
        Preparedata("TIME[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","time");
        writerdata_array(100,5,"" + T2 + "","time");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_minute() throws IOException, InterruptedException {
        Preparedata("MINUTE[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","minute");
        writerdata_array(100,5,"" + T2 + "","minute");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_second() throws IOException, InterruptedException {
        Preparedata("SECOND[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","second");
        writerdata_array(100,5,"" + T2 + "","second");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_datetime() throws IOException, InterruptedException {
        Preparedata("DATETIME[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","datetime");
        writerdata_array(100,5,"" + T2 + "","datetime");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_timestamp() throws IOException, InterruptedException {
        Preparedata("TIMESTAMP[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","timestamp1");
        writerdata_array(100,5,"" + T2 + "","timestamp1");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_nanotime() throws IOException, InterruptedException {
        Preparedata("NANOTIME[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","nanotime");
        writerdata_array(100,5,"" + T2 + "","nanotime");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_nanotimestamp() throws IOException, InterruptedException {
        Preparedata("NANOTIMESTAMP[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","nanotimestamp");
        writerdata_array(100,5,"" + T2 + "","nanotimestamp");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_uuid() throws IOException, InterruptedException {
        Preparedata("UUID[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","uuid");
        writerdata_array(100,5,"" + T2 + "","uuid");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_datehour() throws IOException, InterruptedException {
        Preparedata("DATEHOUR[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","datehour");
        writerdata_array(100,5,"" + T2 + "","datehour");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_ipaddr() throws IOException, InterruptedException {
        Preparedata("IPADDR[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","ipaddr");
        writerdata_array(100,5,"" + T2 + "","ipaddr");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_int128() throws IOException, InterruptedException {
        Preparedata("INT128[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","int128");
        writerdata_array(100,5,"" + T2 + "","int128");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_complex() throws IOException, InterruptedException {
        Preparedata("COMPLEX[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","complex");
        writerdata_array(100,5,"" + T2 + "","complex");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_point() throws IOException, InterruptedException {
        Preparedata("POINT[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","point");
        writerdata_array(100,5,"" + T2 + "","point");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_decimal32() throws IOException, InterruptedException {
        Preparedata("DECIMAL32(2)[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        Assert.assertEquals(0, bt.rows());
        writerdata_array(100,5,"" + T1 + "","decimal32");
        writerdata_array(100,5,"" + T2 + "","decimal32");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_decimal64() throws IOException, InterruptedException {
        Preparedata("DECIMAL64(7)[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","decimal64");
        writerdata_array(100,5,"" + T2 + "","decimal64");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_array_decimal128() throws IOException, InterruptedException {
        Preparedata("DECIMAL128(19)[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " INNER JOIN  " + T2 + " ON " + T1 + ".id=" + T2 + ".id  order by id, time\n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","decimal128");
        writerdata_array(100,5,"" + T2 + "","decimal128");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(1..5));\n" +
                "update " + T2 + " set  " + T1 + ".value=tmptt.value where id in(`A+string(2..10));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_allDateType_array() throws IOException, InterruptedException {
        Preparedata_array_keyTable(500, 5, T1, T2);
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, tv, " + T1 + ".cbool, " + T1 + ".cchar, " + T1 + ".cshort, " + T1 + ".cint, " + T1 + ".clong, " + T1 + ".cdouble, " + T1 + ".cfloat, " + T1 + ".cdate, " + T1 + ".cmonth, " + T1 + ".ctime, " + T1 + ".cminute, " + T1 + ".csecond, " + T1 + ".cdatetime, " + T1 + ".ctimestamp, " + T1 + ".cnanotime, " + T1 + ".cnanotimestamp, " + T1 + ".cdatehour, " + T1 + ".cuuid, " + T1 + ".cipaddr, " + T1 + ".cint128, " + T1 + ".cpoint, " + T1 + ".ccomplex, " + T1 + ".cdecimal32, " + T1 + ".cdecimal64, " + T1 + ".cdecimal128, rowSum(" + T1 + ".cint) as value FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".tv = " + T2 + ".tv order by id, tv";

        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1,1,1);
        sleep(500);
        System.out.println(bt.getString());
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".cbool=tmptt.cbool, cchar=tmptt.cchar, cshort=tmptt.cshort, cint=tmptt.cint, clong=tmptt.clong, cdouble=tmptt.cdouble, cfloat=tmptt.cfloat, cdate=tmptt.cdate, cmonth=tmptt.cmonth, ctime=tmptt.ctime, cminute=tmptt.cminute, csecond=tmptt.csecond, cdatetime=tmptt.cdatetime, ctimestamp=tmptt.ctimestamp, cnanotime=tmptt.cnanotime, cnanotimestamp=tmptt.cnanotimestamp, cdatehour=tmptt.cdatehour, cuuid=tmptt.cuuid, cipaddr=tmptt.cipaddr, cint128=tmptt.cint128, cpoint=tmptt.cpoint, ccomplex=tmptt.ccomplex, cdecimal32=tmptt.cdecimal32, cdecimal64=tmptt.cdecimal64, cdecimal128=tmptt.cdecimal128 where id in(`A+string(1..25));\n" +
                "update " + T2 + " set  " + T1 + ".cbool=tmptt.cbool, cchar=tmptt.cchar, cshort=tmptt.cshort, cint=tmptt.cint, clong=tmptt.clong, cdouble=tmptt.cdouble, cfloat=tmptt.cfloat, cdate=tmptt.cdate, cmonth=tmptt.cmonth, ctime=tmptt.ctime, cminute=tmptt.cminute, csecond=tmptt.csecond, cdatetime=tmptt.cdatetime, ctimestamp=tmptt.ctimestamp, cnanotime=tmptt.cnanotime, cnanotimestamp=tmptt.cnanotimestamp, cdatehour=tmptt.cdatehour, cuuid=tmptt.cuuid, cipaddr=tmptt.cipaddr, cint128=tmptt.cint128, cpoint=tmptt.cpoint, ccomplex=tmptt.ccomplex, cdecimal32=tmptt.cdecimal32, cdecimal64=tmptt.cdecimal64, cdecimal128=tmptt.cdecimal128 where id in(`A+string(20..30));");
        sleep(1000);
        BasicTable ex1 = (BasicTable)conn.run(sqlStr1);
//        System.out.println(bt.getString());
//        System.out.println(ex1.getString());
        checkData(ex1, bt);
//        update
        conn.run("insert into " + T1 + " values (`A601,2025.08.26T12:36:23.639,,,,,,,,,,,,,,,,,,,,,,,,,);\n" +
                "tmptt =(exec * FROM " + T1 + "  where id = `A601 limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".cbool=tmptt.cbool, cchar=tmptt.cchar, cshort=tmptt.cshort, cint=tmptt.cint, clong=tmptt.clong, cdouble=tmptt.cdouble, cfloat=tmptt.cfloat, cdate=tmptt.cdate, cmonth=tmptt.cmonth, ctime=tmptt.ctime, cminute=tmptt.cminute, csecond=tmptt.csecond, cdatetime=tmptt.cdatetime, ctimestamp=tmptt.ctimestamp, cnanotime=tmptt.cnanotime, cnanotimestamp=tmptt.cnanotimestamp, cdatehour=tmptt.cdatehour, cuuid=tmptt.cuuid, cipaddr=tmptt.cipaddr, cint128=tmptt.cint128, cpoint=tmptt.cpoint, ccomplex=tmptt.ccomplex, cdecimal32=tmptt.cdecimal32, cdecimal64=tmptt.cdecimal64, cdecimal128=tmptt.cdecimal128 where id in(`A+string(30..35));\n" +
                "update " + T2 + " set  " + T1 + ".cbool=tmptt.cbool, cchar=tmptt.cchar, cshort=tmptt.cshort, cint=tmptt.cint, clong=tmptt.clong, cdouble=tmptt.cdouble, cfloat=tmptt.cfloat, cdate=tmptt.cdate, cmonth=tmptt.cmonth, ctime=tmptt.ctime, cminute=tmptt.cminute, csecond=tmptt.csecond, cdatetime=tmptt.cdatetime, ctimestamp=tmptt.ctimestamp, cnanotime=tmptt.cnanotime, cnanotimestamp=tmptt.cnanotimestamp, cdatehour=tmptt.cdatehour, cuuid=tmptt.cuuid, cipaddr=tmptt.cipaddr, cint128=tmptt.cint128, cpoint=tmptt.cpoint, ccomplex=tmptt.ccomplex, cdecimal32=tmptt.cdecimal32, cdecimal64=tmptt.cdecimal64, cdecimal128=tmptt.cdecimal128 where id in(`A+string(40..45));");
        sleep(2000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        System.out.println(ex2.getString());
        checkData(ex2, bt);
//        update
        conn.run("tmptt =(exec * FROM " + T1 + " where id = `A100 limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".cbool=tmptt.cbool, cchar=tmptt.cchar, cshort=tmptt.cshort, cint=tmptt.cint, clong=tmptt.clong, cdouble=tmptt.cdouble, cfloat=tmptt.cfloat, cdate=tmptt.cdate, cmonth=tmptt.cmonth, ctime=tmptt.ctime, cminute=tmptt.cminute, csecond=tmptt.csecond, cdatetime=tmptt.cdatetime, ctimestamp=tmptt.ctimestamp, cnanotime=tmptt.cnanotime, cnanotimestamp=tmptt.cnanotimestamp, cdatehour=tmptt.cdatehour, cuuid=tmptt.cuuid, cipaddr=tmptt.cipaddr, cint128=tmptt.cint128, cpoint=tmptt.cpoint, ccomplex=tmptt.ccomplex, cdecimal32=tmptt.cdecimal32, cdecimal64=tmptt.cdecimal64, cdecimal128=tmptt.cdecimal128 where id in(`A+string(55..60));\n" +
                "update " + T2 + " set  " + T1 + ".cbool=tmptt.cbool, cchar=tmptt.cchar, cshort=tmptt.cshort, cint=tmptt.cint, clong=tmptt.clong, cdouble=tmptt.cdouble, cfloat=tmptt.cfloat, cdate=tmptt.cdate, cmonth=tmptt.cmonth, ctime=tmptt.ctime, cminute=tmptt.cminute, csecond=tmptt.csecond, cdatetime=tmptt.cdatetime, ctimestamp=tmptt.ctimestamp, cnanotime=tmptt.cnanotime, cnanotimestamp=tmptt.cnanotimestamp, cdatehour=tmptt.cdatehour, cuuid=tmptt.cuuid, cipaddr=tmptt.cipaddr, cint128=tmptt.cint128, cpoint=tmptt.cpoint, ccomplex=tmptt.ccomplex, cdecimal32=tmptt.cdecimal32, cdecimal64=tmptt.cdecimal64, cdecimal128=tmptt.cdecimal128 where id in(`A+string(60..75));");
        sleep(1000);
        BasicTable ex3 = (BasicTable)conn.run(sqlStr1);
        checkData(ex3, bt);
        System.out.println(bt.getString());
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    //@Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_update_allDateType_array_big_data() throws IOException, InterruptedException {
        Preparedata_array_keyTable(500, 5, T1, T2);
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, tv, " + T1 + ".cbool, " + T1 + ".cchar, " + T1 + ".cshort, " + T1 + ".cint, " + T1 + ".clong, " + T1 + ".cdouble, " + T1 + ".cfloat, " + T1 + ".cdate, " + T1 + ".cmonth, " + T1 + ".ctime, " + T1 + ".cminute, " + T1 + ".csecond, " + T1 + ".cdatetime, " + T1 + ".ctimestamp, " + T1 + ".cnanotime, " + T1 + ".cnanotimestamp, " + T1 + ".cdatehour, " + T1 + ".cuuid, " + T1 + ".cipaddr, " + T1 + ".cint128, " + T1 + ".cpoint, " + T1 + ".ccomplex, " + T1 + ".cdecimal32, " + T1 + ".cdecimal64, " + T1 + ".cdecimal128, rowSum(" + T1 + ".cint) as value FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".tv = " + T2 + ".tv order by id, tv";

        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1,1,1);
        sleep(500);
        System.out.println(bt.getString());
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //update
        conn.run("tmptt =(exec * FROM " + T1 + " limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".cbool=tmptt.cbool, cchar=tmptt.cchar, cshort=tmptt.cshort, cint=tmptt.cint, clong=tmptt.clong, cdouble=tmptt.cdouble, cfloat=tmptt.cfloat, cdate=tmptt.cdate, cmonth=tmptt.cmonth, ctime=tmptt.ctime, cminute=tmptt.cminute, csecond=tmptt.csecond, cdatetime=tmptt.cdatetime, ctimestamp=tmptt.ctimestamp, cnanotime=tmptt.cnanotime, cnanotimestamp=tmptt.cnanotimestamp, cdatehour=tmptt.cdatehour, cuuid=tmptt.cuuid, cipaddr=tmptt.cipaddr, cint128=tmptt.cint128, cpoint=tmptt.cpoint, ccomplex=tmptt.ccomplex, cdecimal32=tmptt.cdecimal32, cdecimal64=tmptt.cdecimal64, cdecimal128=tmptt.cdecimal128 ;\n" +
                "update " + T2 + " set  " + T1 + ".cbool=tmptt.cbool, cchar=tmptt.cchar, cshort=tmptt.cshort, cint=tmptt.cint, clong=tmptt.clong, cdouble=tmptt.cdouble, cfloat=tmptt.cfloat, cdate=tmptt.cdate, cmonth=tmptt.cmonth, ctime=tmptt.ctime, cminute=tmptt.cminute, csecond=tmptt.csecond, cdatetime=tmptt.cdatetime, ctimestamp=tmptt.ctimestamp, cnanotime=tmptt.cnanotime, cnanotimestamp=tmptt.cnanotimestamp, cdatehour=tmptt.cdatehour, cuuid=tmptt.cuuid, cipaddr=tmptt.cipaddr, cint128=tmptt.cint128, cpoint=tmptt.cpoint, ccomplex=tmptt.ccomplex, cdecimal32=tmptt.cdecimal32, cdecimal64=tmptt.cdecimal64, cdecimal128=tmptt.cdecimal128 ;");
        sleep(20000);
        BasicTable ex1 = (BasicTable)conn.run(sqlStr1);
        System.out.println("------预期-----:"+ex1.rows());
        checkData(ex1, bt);
//        update
        conn.run("insert into " + T1 + " values (`A11601,2025.08.26sqlt12:36:23.639,,,,,,,,,,,,,,,,,,,,,,,,,);\n" +
                "tmptt =(exec * FROM " + T1 + "  where id = `A11601 limit 1)[0];\n" +
                "update " + T1 + " set  " + T1 + ".cbool=tmptt.cbool, cchar=tmptt.cchar, cshort=tmptt.cshort, cint=tmptt.cint, clong=tmptt.clong, cdouble=tmptt.cdouble, cfloat=tmptt.cfloat, cdate=tmptt.cdate, cmonth=tmptt.cmonth, ctime=tmptt.ctime, cminute=tmptt.cminute, csecond=tmptt.csecond, cdatetime=tmptt.cdatetime, ctimestamp=tmptt.ctimestamp, cnanotime=tmptt.cnanotime, cnanotimestamp=tmptt.cnanotimestamp, cdatehour=tmptt.cdatehour, cuuid=tmptt.cuuid, cipaddr=tmptt.cipaddr, cint128=tmptt.cint128, cpoint=tmptt.cpoint, ccomplex=tmptt.ccomplex, cdecimal32=tmptt.cdecimal32, cdecimal64=tmptt.cdecimal64, cdecimal128=tmptt.cdecimal128 ;\n" +
                "update " + T2 + " set  " + T1 + ".cbool=tmptt.cbool, cchar=tmptt.cchar, cshort=tmptt.cshort, cint=tmptt.cint, clong=tmptt.clong, cdouble=tmptt.cdouble, cfloat=tmptt.cfloat, cdate=tmptt.cdate, cmonth=tmptt.cmonth, ctime=tmptt.ctime, cminute=tmptt.cminute, csecond=tmptt.csecond, cdatetime=tmptt.cdatetime, ctimestamp=tmptt.ctimestamp, cnanotime=tmptt.cnanotime, cnanotimestamp=tmptt.cnanotimestamp, cdatehour=tmptt.cdatehour, cuuid=tmptt.cuuid, cipaddr=tmptt.cipaddr, cint128=tmptt.cint128, cpoint=tmptt.cpoint, ccomplex=tmptt.ccomplex, cdecimal32=tmptt.cdecimal32, cdecimal64=tmptt.cdecimal64, cdecimal128=tmptt.cdecimal128 ;");
        sleep(20000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(bt.getString());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }


    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_delete() throws IOException, InterruptedException {
        Preparedata("DOUBLE");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, " + T1 + ".value+" + T2 + ".value as value FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".time = " + T2 + ".time order by id, value";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1,1,1);
        writer_data(100,"" + T1 + "","double");
        writer_data(100,"" + T2 + "","double");
        sleep(500);
        System.out.println(bt.getString());
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex, bt);
        //delete
        conn.run("delete from " + T1 + " where value<0");
        conn.run("delete from " + T2 + " where value<10");
        sleep(500);
        BasicTable ex1 = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex1, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_delete_allDateType() throws IOException, InterruptedException {
        Preparedata_keyTable(100, T1, T2);
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, " + T1 + ".boolv, " + T1 + ".charv, " + T1 + ".shortv, " + T1 + ".intv, " + T1 + ".longv, " + T1 + ".doublev, " + T1 + ".floatv, " + T1 + ".datev, " + T1 + ".monthv, " + T1 + ".timev, " + T1 + ".minutev, " + T1 + ".secondv, " + T1 + ".datetimev, " + T1 + ".timestampv, " + T1 + ".nanotimev, " + T1 + ".nanotimestampv, " + T1 + ".stringv, " + T1 + ".datehourv, " + T1 + ".uuidv, " + T1 + ".ippaddrv, " + T1 + ".INT128v, " + T1 + ".blobv, " + T1 + ".pointv, " + T1 + ".complexv, " + T1 + ".decimal32v, " + T1 + ".decimal64v, " + T1 + ".decimal128v, " + T1 + ".intv+" + T2 + ".intv as value  FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".tv = " + T2 + ".tv order by id, boolv,charv,shortv,intv,longv";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1,1,1);
        sleep(500);
        System.out.println(bt.getString());
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //delete
        conn.run("delete from " + T1 + " where id in(`A+string(1..11))");
        conn.run("delete from " + T2 + " where id in(`A+string(12..20))");
        sleep(500);
        BasicTable ex1 = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex1, bt);
        //delete
        conn.run("delete from " + T1 + " where id in(`A+string(22..30))");
        conn.run("delete from " + T2 + " where id in(`A+string(22..35))");
        sleep(500);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex2, bt);

        conn.run("delete from " + T1 + " where id in(`A+string(30..50))");
        sleep(500);
        BasicTable ex3 = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex3, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_delete_array() throws IOException, InterruptedException {
        Preparedata("BOOL[]");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " FULL JOIN " + T2 + " ON " + T1 + ".id=" + T2 + ".id \n" ;
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1);
        writerdata_array(100,5,"" + T1 + "","bool");
        writerdata_array(100,5,"" + T2 + "","bool");
        sleep(1000);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //delete
        conn.run("delete from " + T1 + " where id in(`A+string(1..5))");
        conn.run("delete from " + T2 + " where id in(`A+string(3..10))");
        sleep(1000);
        Map<String, Entity> map = new HashMap<String, Entity>();
        map.put("bt_tmp", bt);
        conn.upload(map);
        Entity ex1 = conn.run("res1 = select * from bt_tmp order by id;\n" +
                "ex1 = SELECT id, time, " + T1 + ".value, rowSum(value) FROM " + T1 + " FULL JOIN " + T2 + " ON " + T1 + ".id=" + T2 + ".id order by id; \n" +
                "assert 1, each(eqObj, res1.values(), ex1.values())");
        System.out.println(ex1.getString());
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_delete_allDateType_array() throws IOException, InterruptedException {
        Preparedata_array_keyTable(500, 5, T1, T2);
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, " + T1 + ".cbool, " + T1 + ".cchar, " + T1 + ".cshort, " + T1 + ".cint, " + T1 + ".clong, " + T1 + ".cdouble, " + T1 + ".cfloat, " + T1 + ".cdate, " + T1 + ".cmonth, " + T1 + ".ctime, " + T1 + ".cminute, " + T1 + ".csecond, " + T1 + ".cdatetime, " + T1 + ".ctimestamp, " + T1 + ".cnanotime, " + T1 + ".cnanotimestamp, " + T1 + ".cdatehour, " + T1 + ".cuuid, " + T1 + ".cipaddr, " + T1 + ".cint128, " + T1 + ".cpoint, " + T1 + ".ccomplex, " + T1 + ".cdecimal32, " + T1 + ".cdecimal64, " + T1 + ".cdecimal128, rowSum(" + T1 + ".cint) as value FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".tv = " + T2 + ".tv order by id, tv";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1,1,1);
        sleep(500);
        System.out.println(bt.getString());
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        checkData(ex, bt);
        //delete
        conn.run("delete from " + T1 + " where id in(`A+string(1..11))");
        conn.run("delete from " + T2 + " where id in(`A+string(12..20))");
        sleep(1000);
        BasicTable ex1 = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex1, bt);
        //delete
        conn.run("delete from " + T1 + " where id in(`A+string(22..30))");
        conn.run("delete from " + T2 + " where id in(`A+string(22..35))");
        sleep(1000);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex2, bt);

        conn.run("delete from " + T1 + " where id in(`A+string(30..50))");
        sleep(1000);
        BasicTable ex3 = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex3, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_append() throws IOException, InterruptedException {
        Preparedata("DOUBLE");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, " + T1 + ".value+" + T2 + ".value as value FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".time = " + T2 + ".time order by id, value";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1,1,1);
        //append
        writer_data(100,"" + T1 + "","double");
        writer_data(100,"" + T2 + "","double");
        sleep(500);
        System.out.println(bt.getString());
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex, bt);
        //append
        writer_data(1000,"" + T1 + "","double");
        writer_data(1000,"" + T2 + "","double");
        sleep(1000);
        BasicTable ex1 = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex1, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    @Test//客户真实sql
    public void test_StreamingSQLClient_subscribeStreamingSQL_real() throws IOException, InterruptedException {
        String script1 = "\n" +
                "login(`admin, `123456)\n" +
                "def clearAll(){\n" +
                "    login(`admin, `123456)\n" +
                "    lastUser = `admin\n" +
                "    res = getStreamingSQLStatus()\n" +
                "    for(sqlStream in res){\n" +
                "        if(sqlStream.user == 'guest') \n" +
                "            try{logout(lastUser)}catch(ex){}\n" +
                "        else{\n" +
                "            login(sqlStream.user, `123456)\n" +
                "            lastUser = sqlStream.user\n" +
                "        }\n" +
                "        try{unsubscribeStreamingSQL(, sqlStream.queryId)}catch(ex){}\n" +
                "        revokeStreamingSQL(sqlStream.queryId)\n" +
                "    }\n" +
                "    assert \"clearAll 1\", size(getStreamingSQLStatus()) == 0\n" +
                "\n" +
                "    res = listStreamingSQLTables()\n" +
                "    for(table in res){\n" +
                "        if(table.users=='guest') try{logout(lastUser)}catch(ex){}\n" +
                "        else{\n" +
                "            login(table.users, `123456)\n" +
                "            lastUser = table.users\n" +
                "        }\n" +
                "        try{\n" +
                "            revokeStreamingSQLTable(table.tableName)\n" +
                "            undef(table.tableName,SHARED)\n" +
                "        }catch(ex){}\n" +
                "    }\n" +
                "    assert \"clearAll 2\", size(listStreamingSQLTables()) == 0\n" +
                "}\n" +
                "def writeDataMultiCols(mutable tb, colNames, colTypes, n=100, writeTimes=500, keyNum=10000){\n" +
                "    runs = 0\n" +
                "\tdo{\n" +
                "        res = table(n:n, colNames, colTypes)\n" +
                "        for(i in 0..(size(colNames)-1)){\n" +
                "            t = colTypes[i]\n" +
                "            name = colNames[i]\n" +
                "            date_time = datetime(now()) + 1..n\n" +
                "            if(t==INT){\n" +
                "                res[name] = rand(rand(1000,10) join NULL, n)\n" +
                "            }else if(t==SHORT){\n" +
                "                res[name] = short(rand(-100..1000,n))\n" +
                "            }else if(t==LONG){\n" +
                "                res[name] = long(rand(-1000..100000,n))\n" +
                "            }else if(t==FLOAT){\n" +
                "                res[name] = float(rand(10000.0,n))\n" +
                "            }else if(t==DOUBLE){\n" +
                "                res[name] = rand(rand(200.0,10) join NULL, n)\n" +
                "            }else if(t==STRING){\n" +
                "                res[name] = rand(take(`ID+string(1..keyNum), keyNum), n)\n" +
                "            }else if(t==SYMBOL){\n" +
                "                res[name] = rand(take(`ID+string(1..keyNum), keyNum), n)\n" +
                "            }else if(t==TIMESTAMP){\n" +
                "                res[name] = take(now(), n)\n" +
                "            }\n" +
                "        }\n" +
                "        tb.append!(res)\n" +
                "        sleep(1000)\n" +
                "        runs += 1\n" +
                "        print(runs)\n" +
                "\t}while(runs < writeTimes)\n" +
                "}\n" +
                "\n" +
                "def waitsubworker(){\n" +
                "    print(\"wait until stream log finish\")\n" +
                "    do{\n" +
                "        sleep(500)\n" +
                "        ct = exec count(*) as ct from getStreamingStat().subWorkers where queueDepth>0\n" +
                "        if(ct==0){\n" +
                "            break;\n" +
                "        }\n" +
                "    }while(true)\n" +
                "    print(\"stream log finished!\")\n" +
                "}\n" +
                "\n" +
                "clearAll()\n" +
                "sleep(1000)\n" +
                "go;" +
                "\n" +
                "// 最优报价表\n" +
                "bestBondQuotation_colnames = `SecurityID`DisplayListedMarket`BondName`ContributorID`ContributorName`BidVolume`BidYield`AskVolume`AskYield`MultiBidVolume`MultiAskVolume`BidPriceDesc`AskPriceDesc`MarketDataTime`SecurityCode`IC`TIMESTAMP\n" +
                "bestBondQuotation_coltypes = [SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,DOUBLE,DOUBLE,DOUBLE,DOUBLE,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,TIMESTAMP]\n" +
                "\n" +
                "// 债券属性表\n" +
                "bondFilter_colnames = `SEC_INNER_CODE`BOND_CODE`ISSUER_ID`PROVINCE_NAME`CMBOND_FLAG`SUBDT_DEBT_FLAG`PERPETUAL_FLAG`ISSUER_TYPE`CUSTODIAN_SITE`ISSUER_RATING`BOND_RATING`RESIDUAL_MATURITY`EXER_RESIDUAL_MATURITY`INT_RATE_TYPE`INDUS_PH_TYPE`DISCOUNT_FLAG`SUBDT_PERPETUAL_FLAG`LOWEST_ISSUER_RATING_1Y`BOND_TYPE`BOND_LV1_TYPE_NAME`BOND_LV2_TYPE_NAME`STATE_SHARE_FLAG`BANK_BUSS_TYPE`BOND_MATURITY_DATE`IN_LIB_FLAG`CSI_YTM`CSI_EXER_YIELD`CCDC_YTM`CCDC_EXER_YIELD`CCDC_RCMD_YIELD`CSI_RCMD_YIELD`RESD_MATURITY_DESC`RESD_MATURITY_D`BOND_EXTER_RATING`ISSUER_EXTER_RATING`CBRC_IMPLICIT_RATING`CCDC_EXER_DURATION`BOND_NAME`GOV_BOND_FLAG`CDB_BOND_FLAG`ADBC_BOND_FLAG`EXIMB_BOND_FLAG`LOCAL_GOV_BOND_FLAG`GEN_BOND_FLAG`SPCL_BOND_FLAG`RATE_BOND_FLAG`CREDIT_BOND_FLAG`ST_FINC_BILL_FLAG`SST_FINC_BILL_FLAG`MTN_FLAG`ENT_BOND_FLAG`CMCL_BOND_FLAG`CMCL_SUBDT_BOND_FLAG`CMCL_MIXED_BOND_FLAG`SEC_COMPANY_BOND_FLAG`SEC_ST_FINC_BILL_FLAG`SEC_SUBDT_BOND_FLAG`POLICY_SUBDT_BOND_FLAG`NBFI_BOND_FLAG`SPCL_FINC_BOND_FLAG`HUIJIN_BOND_FLAG`LARGE_PUB_BOND_FLAG`SMALL_PUB_BOND_FLAG`PVT_BOND_FLAG`PPN_FLAG`ABS_FLAG`RAILWAY_BOND_FLAG`OTHER_BOND_FLAG`IBNCD_FLAG`SOSB_IBNCD_FLAG`SOLCB_IBNCD_FLAG`AAA_ISSUER_IBNCD_FLAG`AA_PLUS_ISSUER_IBNCD_FLAG`AA_ISSUER_IBNCD_FLAG`OTH_FINC_INST_CRE_BOND_FLAG`TERM_DESC`ISSUER_INNER_RATING`BOND_INNER_RATING`CLOSE_PRICE`PUB_BOND_AVAIL_INVEST_QUOTA`PENS_BOND_AVAIL_INVEST_QUOTA`SB_BOND_AVAIL_INVEST_QUOTA`AVAIL_INVEST_QUOTA_TOTAL`T_MINUS1_CCDC_YTM`T_MINUS1_CCDC_EXER_YIELD`T_MINUS1_CSI_YTM`T_MINUS1_CSI_EXER_YIELD`LEAVE_DAYS`TIMESTAMP\n" +
                "bondFilter_coltypes = [SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,DOUBLE,DOUBLE,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,DATE,SYMBOL,DOUBLE,DOUBLE,DOUBLE,DOUBLE,DOUBLE,DOUBLE,SYMBOL,DOUBLE,SYMBOL,SYMBOL,SYMBOL,DOUBLE,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,SYMBOL,DOUBLE,DOUBLE,DOUBLE,DOUBLE,DOUBLE,DOUBLE,DOUBLE,DOUBLE,DOUBLE,INT,TIMESTAMP]\n" +
                "\n" +
                "// 最优报价表\n" +
                "share keyedTable(`SecurityCode,10000:0,bestBondQuotation_colnames,bestBondQuotation_coltypes) as bestBondQuotation\n" +
                "// 债券属性表\n" +
                "share keyedTable(`bond_Code,10000:0,bondFilter_colnames,bondFilter_coltypes) as bondFilter\n" +
                "go;" +
                "// init data\n" +
                "jid1 = submitJob(\"write1\", \"\", writeDataMultiCols, bestBondQuotation, bestBondQuotation_colnames, bestBondQuotation_coltypes, 50000, 10)\n" +
                "jid2 = submitJob(\"write2\", \"\", writeDataMultiCols, bondFilter, bondFilter_colnames, bondFilter_coltypes, 50000, 10)" +
                "go\n";

        conn.run(script1);
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("bestBondQuotation");
        streamingSQLClient.declareStreamingSQLTable("bondFilter");
        String sqlStr1 = "select " + T1 + ".*,\n" +
                "    case\n" +
                "        when " + T1 + ".BidYield != null then round((" + T1 + ".BidYield - " + T2 + ".csi_ytm) * 100, 2)\n" +
                "        else null\n" +
                "    end as 'bidSubCsiYtm',\n" +
                "    case\n" +
                "        when " + T1 + ".BidYield != null then round((" + T1 + ".BidYield - " + T2 + ".csi_exer_yield) * 100, 2)\n" +
                "        else null\n" +
                "    end as 'bidSubCsiExerYield',\n" +
                "    case\n" +
                "        when " + T1 + ".BidYield != null then round((" + T1 + ".BidYield - " + T2 + ".csi_rcmd_yield) * 100, 2)\n" +
                "        else null\n" +
                "    end as 'bidSubCsiRcmdYield',\n" +
                "    case\n" +
                "        when " + T1 + ".BidYield != null then round((" + T1 + ".BidYield - " + T2 + ".ccdc_ytm) * 100, 2)\n" +
                "        else null\n" +
                "    end as 'bidSubCcdcYtm',\n" +
                "    case\n" +
                "        when " + T1 + ".BidYield != null then round((" + T1 + ".BidYield - " + T2 + ".ccdc_exer_yield) * 100, 2)\n" +
                "        else null\n" +
                "    end as 'bidSubCcdcExerYield',\n" +
                "    case\n" +
                "        when " + T1 + ".BidYield != null then round((" + T1 + ".BidYield - " + T2 + ".ccdc_rcmd_yield) * 100, 2)\n" +
                "        else null\n" +
                "    end as 'bidSubCcdcRcmdYield',\n" +
                "    case\n" +
                "        when " + T1 + ".AskYield != null then round((" + T2 + ".csi_ytm - " + T1 + ".AskYield) * 100, 2)\n" +
                "        else null\n" +
                "    end as 'csiYtmSubOfr',\n" +
                "    case\n" +
                "        when " + T1 + ".AskYield != null then round((" + T2 + ".csi_exer_yield - " + T1 + ".AskYield) * 100, 2)\n" +
                "        else null\n" +
                "    end as 'csiExerYieldSubOfr',\n" +
                "    case\n" +
                "        when " + T1 + ".AskYield != null then round((" + T2 + ".csi_rcmd_yield - " + T1 + ".AskYield) * 100, 2)\n" +
                "        else null\n" +
                "    end as 'csiRcmdYieldSubOfr',\n" +
                "    case\n" +
                "        when " + T1 + ".AskYield != null then round((" + T2 + ".ccdc_ytm - " + T1 + ".AskYield) * 100, 2)\n" +
                "        else null\n" +
                "    end as 'ccdcYtmSubOfr',\n" +
                "    case\n" +
                "        when " + T1 + ".AskYield != null then round((" + T2 + ".ccdc_exer_yield - " + T1 + ".AskYield) * 100, 2)\n" +
                "        else null\n" +
                "    end as 'ccdcExerYieldSubOfr',\n" +
                "    case\n" +
                "        when " + T1 + ".AskYield != null then round((" + T2 + ".ccdc_rcmd_yield - " + T1 + ".AskYield) * 100, 2)\n" +
                "        else null\n" +
                "    end as 'ccdcRcmdYieldSubOfr',\n" +
                "    " + T2 + ".csi_ytm as csiYtm,\n" +
                "    " + T2 + ".csi_exer_yield as csiExerYield,\n" +
                "    " + T2 + ".csi_rcmd_yield as csiRcmdYield,\n" +
                "    " + T2 + ".ccdc_ytm as ccdcYtm,\n" +
                "    " + T2 + ".ccdc_exer_yield as ccdcExerYield,\n" +
                "    " + T2 + ".ccdc_rcmd_yield as ccdcRcmdYield,\n" +
                "    " + T2 + ".resd_maturity_desc as resdMaturityDesc\n" +
                "    from\n" +
                "        bestBondQuotation " + T1 + "\n" +
                "        left join bondFilter " + T2 + " on " + T2 + ".bond_Code = " + T1 + ".SecurityCode\n" +
                "    where\n" +
                "        " + T2 + ".RESD_MATURITY_D > 90\n" +
                "    order by\n" +
                "         " + T1 + ".SecurityID, " + T1 + ".DisplayListedMarket, " + T1 + ".ContributorName, " + T1 + ".BidYield desc nulls last;";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1,1,1);
        conn.run("getJobReturn(jid1, true)\n" +
                "getJobReturn(jid2, true)\n" +
                "waitsubworker();\n" +
                "go;");
        int count = 0;
        int count1= 0;
        int count2= 1;
        while (!(count1==count2)&&count<=100)
        {
            count=count++;
            count1 = bt.rows();
            System.out.println("coun1:"+bt.rows());
            sleep(1000);
            count2 = bt.rows();
            System.out.println("coun2:"+bt.rows());
        }
        BasicTable ex1 = (BasicTable)conn.run(sqlStr1);
        System.out.println("------预期-----:"+ex1.rows());
        checkData(ex1, bt);
        System.out.println(bt.rows());
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_listener_null() throws IOException, InterruptedException {
        Preparedata("DOUBLE");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, " + T1 + ".value+" + T2 + ".value as value FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".time = " + T2 + ".time order by id, value";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1,1,1,null);
        writer_data(100,"" + T1 + "","double");
        writer_data(100,"" + T2 + "","double");
        sleep(1000);
        System.out.println(bt.getString());
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex, bt);
        //update
        conn.run("update " + T1 + " set value = value+10");
        conn.run("update " + T2 + " set value = value+10.4");
        sleep(1000);
        BasicTable ex1 = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex1, bt);
        //update
        conn.run("update " + T1 + " set value = NULL where id in(`A+string(1..10))");
        conn.run("update " + T2 + " set value = NULL where id in(`A+string(1..20))");
        sleep(500);
        BasicTable ex2 = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex2, bt);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_listener_insert() throws Exception {
        Preparedata("DOUBLE");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, " + T1 + ".value+" + T2 + ".value as value FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".time = " + T2 + ".time order by id, value";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        final List<UpdateEvent> receivedEvents = Collections.synchronizedList(new ArrayList<>());
        UpdateListener listener = new UpdateListener() {
            @Override
            public void onUpdate(UpdateEvent event) {
                if (event != null && event.getChangeRecords() != null && !event.getChangeRecords().isEmpty()) {
                    System.out.println("event.getChangeRecords().size()：" + event.getChangeRecords().size());
                    receivedEvents.add(event);
                }
            }
        };

        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1, 1, 1, listener);
        writer_data(10,"" + T1 + "","double");
        writer_data(10,"" + T2 + "","double");
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        sleep(1000);
        checkData(ex, bt);
        checkReceivedEvents(conn, id1, ex, receivedEvents);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_listener_update() throws Exception {
        Preparedata("DOUBLE");
        writer_data(10,"" + T1 + "","double");
        writer_data(10,"" + T2 + "","double");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, " + T1 + ".value+" + T2 + ".value as value FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".time = " + T2 + ".time order by id, value";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        final List<UpdateEvent> receivedEvents = Collections.synchronizedList(new ArrayList<>());
        UpdateListener listener = new UpdateListener() {
            @Override
            public void onUpdate(UpdateEvent event) {
                if (event != null && event.getChangeRecords() != null && !event.getChangeRecords().isEmpty()) {
                    System.out.println("event.getChangeRecords().size()：" + event.getChangeRecords().size());
                    receivedEvents.add(event);
                }
            }
        };
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1,1,1,listener);

        //update
        conn.run("update " + T1 + " set value = value+10");
        conn.run("update " + T2 + " set value = value+10.4");
        sleep(1000);
        int total1 = 0;
        for (UpdateEvent event : receivedEvents) {
            total1 += event.getChangeRecords().size();
        }
        BasicTable tableLog1 = (BasicTable)conn.run("select * from " + id1);
        Assert.assertEquals(tableLog1.rows(), total1);

        //update
        conn.run("update " + T1 + " set value = NULL where id in(`A+string(1..10))");
        conn.run("update " + T2 + " set value = NULL where id in(`A+string(1..20))");
        sleep(2000);

        checkReceivedEvents(conn, id1, bt, receivedEvents);
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_listener_delete() throws Exception {
        Preparedata("DOUBLE");
        writer_data(100,"" + T1 + "","double");
        writer_data(100,"" + T2 + "","double");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, " + T1 + ".value+" + T2 + ".value as value FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".time = " + T2 + ".time order by id, value";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        System.out.println("id1:"+id1);
        final List<UpdateEvent> receivedEvents = Collections.synchronizedList(new ArrayList<>());
        UpdateListener listener = new UpdateListener() {
            @Override
            public void onUpdate(UpdateEvent event) {
                if (event != null && event.getChangeRecords() != null && !event.getChangeRecords().isEmpty()) {
                    receivedEvents.add(event);
                }
            }
        };
        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1,1,1,listener);
        //delete
        conn.run("delete from " + T1 + " where value<0");
        conn.run("delete from " + T2 + " where value<10");
        sleep(2000);

        BasicTable tableLog = (BasicTable)conn.run("select * from " + id1);
        System.out.println(tableLog.rows());

        int total = 0;
        BasicByteVector logType = new BasicByteVector(0);
        BasicIntVector lineNo = new BasicIntVector(0);
        BasicTimestampVector logTimestamp = new BasicTimestampVector(0);
        BasicStringVector id = new BasicStringVector(0);
        BasicDoubleVector value = new BasicDoubleVector(0);

        BasicIntVector lineNo1 = new BasicIntVector(0);
        BasicStringVector rowData1 = new BasicStringVector(0);
        BasicDoubleVector rowData2 = new BasicDoubleVector(0);
        for (UpdateEvent event : receivedEvents) {
            total += event.getChangeRecords().size();

            Assert.assertEquals(id1, event.getQueryId());
            Assert.assertEquals(bt.getString(), event.getTable().getString());
            Assert.assertTrue(event.getAppliedAtMillis() > 0);

            for(int i=0;i<event.getChangeRecords().size();i++){
                rowData1.Append((Scalar) event.getChangeRecords().get(i).getRowData().get(0));
                rowData2.Append((Scalar) event.getChangeRecords().get(i).getRowData().get(1));
                lineNo1.add(event.getChangeRecords().get(i).getLineNo());
                Assert.assertTrue(event.getChangeRecords().get(i).getType()!= ChangeType.UNKNOWN);
            }

            for(int i=0;i<event.getRawMessages().size();i++){
                System.out.println("每一个批次对应的行数："+event.getRawMessages().get(i).getEntity(0).rows());
                logType.Append((BasicByteVector)event.getRawMessages().get(i).getEntity(0));
                lineNo.Append((BasicIntVector)event.getRawMessages().get(i).getEntity(1));
                logTimestamp.Append((BasicTimestampVector)event.getRawMessages().get(i).getEntity(2));
                //id.Append((Vector)event.getRawMessages().get(i).getEntity(3));
                value.Append((BasicDoubleVector)event.getRawMessages().get(i).getEntity(4));
            }
        }

        Assert.assertEquals(tableLog.rows(), total);
        for(int i=0;i<tableLog.rows();i++){
            Assert.assertEquals(tableLog.getColumn(0).getString(i), logType.getString(i));
            Assert.assertEquals(tableLog.getColumn(1).getString(i), lineNo.getString(i));
            Assert.assertEquals(tableLog.getColumn(2).getString(i), logTimestamp.getString(i));
            //Assert.assertEquals(tableLog.getColumn(3).getString(i), id.getString(i));
            Assert.assertEquals(tableLog.getColumn(4).getString(i), value.getString(i));

            Assert.assertEquals(tableLog.getColumn(1).getString(i), lineNo1.getString(i));
            Assert.assertEquals(tableLog.getColumn(3).getString(i), rowData1.getString(i));
            Assert.assertEquals(tableLog.getColumn(4).getString(i), rowData2.getString(i));
        }
        streamingSQLClient.unsubscribeStreamingSQL(id1);
    }
    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_listener_onUpdate() throws IOException, InterruptedException {
        Preparedata("DOUBLE");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, " + T1 + ".value+" + T2 + ".value as value FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".time = " + T2 + ".time order by id, value";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        final CountDownLatch latch = new CountDownLatch(1);
        final AtomicReference<UpdateEvent> eventRef = new AtomicReference<>();
        UpdateListener listener = new UpdateListener() {
            @Override
            public void onUpdate(UpdateEvent event) {
                if (event != null && event.getChangeRecords() != null && !event.getChangeRecords().isEmpty()) {
                    latch.countDown();
                    throw new RuntimeException("模拟 onUpdate 抛异常");
                }
            }

            @Override
            public void onError(String queryId, Throwable mockError)  {
                System.out.println("-------------------------------------");
                System.out.println(queryId);
                System.out.println(mockError.getMessage());
                System.out.println("-------------------------------------");
            }
        };

        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1, 1, 1, listener);
        writer_data(10,"" + T1 + "","double");
        writer_data(10,"" + T2 + "","double");

        boolean received = latch.await(3, TimeUnit.SECONDS);
        Assert.assertTrue(received);
        BasicTable ex = (BasicTable)conn.run(sqlStr1);
        System.out.println(ex.rows());
        checkData(ex, bt);

        BasicTable tableLog = (BasicTable)conn.run("select * from " + id1);
        UpdateEvent event = eventRef.get();
        Assert.assertNull(event);
    }

    //@Test//在代码中添加throw new RuntimeException("模拟 doEvent 抛异常"); 检查onError是否能够获取的到(检查日志)
    public void test_StreamingSQLClient_subscribeStreamingSQL_updateListener_onError() throws IOException, InterruptedException {
        Preparedata("DOUBLE");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, " + T1 + ".value+" + T2 + ".value as value FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".time = " + T2 + ".time order by id, value";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        final CountDownLatch latch = new CountDownLatch(1);
        final AtomicReference<UpdateEvent> eventRef = new AtomicReference<>();
        UpdateListener listener = new UpdateListener() {
            @Override
            public void onUpdate(UpdateEvent event) {
                if (event != null && event.getChangeRecords() != null && !event.getChangeRecords().isEmpty()) {
                    eventRef.set(event);
                    latch.countDown();
                }
            }
            @Override
            public void onError(String queryId, Throwable mockError)  {
                System.out.println("-------------------------------------");
                System.out.println(queryId);
                System.out.println(mockError.getMessage());
                System.out.println("-------------------------------------");
            }
        };

        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1, 1, 1, listener);
        writer_data(10,"" + T1 + "","double");
        writer_data(10,"" + T2 + "","double");
        boolean received = latch.await(2, TimeUnit.SECONDS);
        Assert.assertTrue(received);
    }

    @Test
    public void test_StreamingSQLClient_subscribeStreamingSQL_updateListener_onClose() throws IOException, InterruptedException {
        Preparedata("DOUBLE");
        StreamingSQLClient streamingSQLClient = new StreamingSQLClient(HOST, PORT, "admin","123456");
        streamingSQLClient.declareStreamingSQLTable("" + T1 + "");
        streamingSQLClient.declareStreamingSQLTable("" + T2 + "");
        String sqlStr1 = "SELECT id, " + T1 + ".value+" + T2 + ".value as value FROM " + T1 + " INNER JOIN " + T2 + " ON " + T1 + ".time = " + T2 + ".time order by id, value";
        String id1 = streamingSQLClient.registerStreamingSQL(sqlStr1);
        final CountDownLatch latch = new CountDownLatch(1);
        final AtomicReference<UpdateEvent> eventRef = new AtomicReference<>();
        final AtomicReference<Boolean> closed = new AtomicReference<>();
        UpdateListener listener = new UpdateListener() {
            @Override
            public void onUpdate(UpdateEvent event) {
                if (event != null && event.getChangeRecords() != null && !event.getChangeRecords().isEmpty()) {
                    eventRef.set(event);
                    latch.countDown();
                }
            }
            @Override
            public void onClose(String queryId)  {
                System.out.println("-------------------------------------");
                System.out.println("线程已退出");
                System.out.println("-------------------------------------");
                closed.set(true);
            }
        };

        BasicTable bt = streamingSQLClient.subscribeStreamingSQL(id1, 1, 1, listener);
        streamingSQLClient.close();
        Assert.assertTrue(streamingSQLClient.isClose());
        writer_data(10,"" + T1 + "","double");
        writer_data(10,"" + T2 + "","double");
        boolean received = latch.await(2, TimeUnit.SECONDS);
        Assert.assertTrue(closed.get());
    }
}
