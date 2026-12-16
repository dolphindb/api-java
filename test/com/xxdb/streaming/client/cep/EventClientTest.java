package com.xxdb.streaming.client.cep;

import com.xxdb.DBConnection;
import com.xxdb.Prepare;
import com.xxdb.data.*;
import com.xxdb.data.Vector;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.*;

import static com.xxdb.Prepare.*;
import static com.xxdb.data.Entity.DATA_FORM.*;
import static com.xxdb.data.Entity.DATA_TYPE.*;
import static com.xxdb.streaming.client.cep.EventSenderTest.*;
import static java.lang.Thread.sleep;

public class EventClientTest {
    public static DBConnection conn ;
    static ResourceBundle bundle = ResourceBundle.getBundle("com/xxdb/setup/settings");
    static String HOST = bundle.getString("HOST");
    static int PORT = Integer.parseInt(bundle.getString("PORT"));

    static int GROUP_ID = Integer.parseInt(bundle.getString("GROUP_ID"));
    static EventClient client = null;
    static EventSender sender = null;


    @Before
    public void setUp() throws IOException {
        conn = new DBConnection();
        conn.connect(HOST,PORT,"admin","123456");
        clear_env();
    }

    @After
    public  void after() throws IOException, InterruptedException {
        try{client.unsubscribe(HOST, PORT, "inputTable", "test1");}catch (Exception ex){}
        try{client.unsubscribe(HOST, PORT, "intput", "test1");}catch (Exception ex){}
        try{client.unsubscribe(HOST, PORT, "inputTable" ,"javaStreamingApi");}catch (Exception ex){}
        try{client.unsubscribe(HOST, PORT, "intput" ,"javaStreamingApi");}catch (Exception ex){}
        try{client.unsubscribe(HOST, PORT, "inputTable_1" ,"test1");}catch (Exception ex){}
        try{client.close();}catch (Exception ex){}
        try{conn.close();}catch (Exception ex){}
    }

    public static  EventMessageHandler handler = new EventMessageHandler() {
        @Override
        public void doEvent(String eventType, List<Entity> attribute) {
            System.out.println("eventType: ");
            System.out.println("eventType: " + eventType);
            System.out.println(attribute.toString());
            try {
                conn.run("tableInsert{outputTable}", attribute);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    };
    public static  EventMessageHandler handler1 = new EventMessageHandler() {
        @Override
        public void doEvent(String eventType, List<Entity> attribute) {
            System.out.println("eventType: " + eventType);
            System.out.println(attribute.toString());
            System.out.println(eventType.equals("MarketData"));
            if(eventType.equals("MarketData") ){
                try {
                    conn.run("tableInsert{outputTable}", attribute);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }else{
                try {
                    conn.run("tableInsert{outputTable1}", attribute);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
        }
    };
    @Test
    public  void test_EventClient_EventScheme_null() throws IOException, InterruptedException {
        EventSchema scheme = new EventSchema();
        List<EventSchema> eventSchemas = new ArrayList<>();
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();
        String re = null;
        try{
            EventClient  client = new EventClient(eventSchemas, eventTimeFields, commonFields);
        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("eventSchema must be non-null and non-empty.",re);
    }

    @Test
    public  void test_EventClient_EventType_null() throws IOException, InterruptedException {
        EventSchema scheme = new EventSchema();
        scheme.setFieldNames(Arrays.asList("market", "code", "price", "qty", "eventTime"));
        scheme.setFieldTypes(Arrays.asList(DT_STRING, DT_STRING, DT_DOUBLE, DT_INT, DT_TIMESTAMP));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = new ArrayList<>();
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();
        String re = null;
        try{
            EventClient  client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("eventSchema must be non-null and non-empty.",re);
    }

    @Test
    public  void test_EventClient_EventType_null_1() throws IOException, InterruptedException {
        EventSchema scheme = new EventSchema();
        scheme.setEventType("");
        scheme.setFieldNames(Arrays.asList("market", "code", "price", "qty", "eventTime"));
        scheme.setFieldTypes(Arrays.asList(DT_STRING, DT_STRING, DT_DOUBLE, DT_INT, DT_TIMESTAMP));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = Collections.singletonList(scheme);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();
        String re = null;
        try{
            EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("eventType must be non-empty.",re);
    }
    @Test
    public  void test_EventClient_EventType_repetition() throws IOException, InterruptedException {
        EventSchema scheme = new EventSchema();
        scheme.setEventType("market");
        scheme.setFieldNames(Arrays.asList("market", "time", "decimal32", "decimal64", "decimal128"));
        scheme.setFieldTypes(Arrays.asList(DT_STRING, DT_TIME, DT_DECIMAL32, DT_DECIMAL64, DT_DECIMAL128));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR));
        EventSchema scheme1 = new EventSchema();
        scheme1.setEventType("market");
        scheme1.setFieldNames(Arrays.asList("market1", "time1", "decimal32", "decimal64", "decimal128"));
        scheme1.setFieldTypes(Arrays.asList(DT_STRING, DT_TIME, DT_DECIMAL32, DT_DECIMAL64, DT_DECIMAL128));
        scheme1.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = new ArrayList<>();
        eventSchemas.add(scheme);
        eventSchemas.add(scheme1);
        List<String> eventTimeFields = Collections.singletonList("market");
        List<String> commonFields = new ArrayList<>();
        String re = null;
        try{
            EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("EventType must be unique.",re);
    }

    @Test
    public  void test_EventClient_FieldNames_null() throws IOException, InterruptedException {
        EventSchema scheme = new EventSchema();
        scheme.setEventType("market");
        //scheme.setFieldNames(Arrays.asList("market", "code", "price", "qty", "eventTime"));
        scheme.setFieldTypes(Arrays.asList(DT_STRING, DT_STRING, DT_DOUBLE, DT_INT, DT_TIMESTAMP));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = Collections.singletonList(scheme);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();
        String re = null;
        try{
            EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("fieldName in eventSchema must be non-empty.",re);
    }

    @Test
    public  void test_EventClient_fieldNames_repetition() throws IOException, InterruptedException {
        conn.run("share streamTable(1000000:0, `time`eventType`event, [TIME,STRING,BLOB]) as inputTable;");
        EventSchema scheme = new EventSchema();
        scheme.setEventType("market");
        scheme.setFieldNames(Arrays.asList("time","time"));
        scheme.setFieldTypes(Arrays.asList(DT_TIME,DT_TIME));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR,DF_SCALAR));
        List<EventSchema> eventSchemas = Collections.singletonList(scheme);
        List<String> eventTimeFields = Collections.singletonList("time");
        List<String> commonFields = new ArrayList<>();
        String re = null;
        try{
            EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("EventSchema cannot has duplicated fieldName in fieldNames.",re);
    }

    @Test
    public  void test_EventClient_FieldNames_one_colume() throws IOException, InterruptedException {
        String script = "share streamTable(1:0, [`timestamp], [TIMESTAMP]) as outputTable;\n"+
                "class MarketData{\n"+
                "timestamp :: TIMESTAMP\n"+
                "def MarketData(t){\n"+
                "timestamp = t\n"+
                "}\n"+
                "}\n"+
                "class MainMonitor:CEPMonitor{\n"+
                "def MainMonitor(){}\n"+
                "def updateMarketData(event)\n"+
                "def onload(){addEventListener(updateMarketData,'MarketData',,'all')}\n"+
                "def updateMarketData(event){emitEvent(event)}\n"+
                "}\n"+
                "dummy = table(array(TIMESTAMP, 0) as timestamp, array(STRING, 0) as eventType, array(BLOB, 0) as blobs);\n"+
                "share streamTable(array(TIMESTAMP, 0) as timestamp, array(STRING, 0) as eventType, array(BLOB, 0) as blobs) as intput\n"+
                "schema = table(1:0, `eventType`eventKeys`eventValuesTypeString`eventValueTypeID`eventValuesFormID, [STRING, STRING, STRING, INT[], INT[]])\n"+
                "insert into schema values(\"MarketData\", \"timestamp\", \"TIMESTAMP\", 12, 0)\n"+
                "inputSerializer = streamEventSerializer(name=`serInput, eventSchema=schema, outputTable=intput, eventTimeField = \"timestamp\")\n";
        conn.run(script);
        EventSchema scheme = new EventSchema();
        scheme.setEventType("MarketData");
        scheme.setFieldNames(Arrays.asList("timestamp"));
        scheme.setFieldTypes(Arrays.asList(DT_TIMESTAMP));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR));
        List<EventSchema> eventSchemas = Collections.singletonList(scheme);
        List<String> eventTimeFields = Collections.singletonList("timestamp");
        List<String> commonFields = new ArrayList<>();
        EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);
        client.subscribe(HOST, PORT, "intput", "test1", handler, -1, true, "admin", "123456");
        conn.run("marketData1 = MarketData(now());\n appendEvent(inputSerializer, [marketData1])");
        sleep(1000);
        BasicTable re = (BasicTable)conn.run("select * from outputTable");
        Assert.assertEquals(1,re.rows());
        BasicTable re1 = (BasicTable)conn.run("select timestamp from intput");
        checkData(re1, re);
        client.unsubscribe(HOST, PORT, "intput", "test1");
    }

    @Test
    public  void test_EventClient_fieldTypes_null() throws IOException, InterruptedException {
        EventSchema scheme = new EventSchema();
        scheme.setEventType("market");
        scheme.setFieldNames(Arrays.asList("market", "code", "price", "qty", "eventTime"));
        //scheme.setAttrTypes(Arrays.asList(DT_STRING, DT_STRING, DT_DOUBLE, DT_INT, DT_TIMESTAMP));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = Collections.singletonList(scheme);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();
        String re = null;
        try{
            EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("the number of fieldName, fieldTypes, fieldForms and fieldExtraParams (if set) must have the same length.",re);
    }

    @Test
    public  void test_EventClient_fieldForms_null() throws IOException, InterruptedException {
        EventSchema scheme = new EventSchema();
        scheme.setEventType("market");
        scheme.setFieldNames(Arrays.asList("market", "code", "price", "qty", "eventTime"));
        scheme.setFieldTypes(Arrays.asList(DT_STRING, DT_STRING, DT_DOUBLE, DT_INT, DT_TIMESTAMP));
        //scheme.setAttrForms(Arrays.asList(DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = Collections.singletonList(scheme);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();
        String re = null;
        try{
            EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("the number of fieldName, fieldTypes, fieldForms and fieldExtraParams (if set) must have the same length.",re);
    }

    @Test
    public  void test_EventClient_attrExtraParams_null() throws IOException, InterruptedException {
        EventSchema scheme = new EventSchema();
        scheme.setEventType("market");
        scheme.setFieldNames(Arrays.asList("market", "code", "decimal32", "decimal64", "decimal128"));
        scheme.setFieldTypes(Arrays.asList(DT_STRING, DT_STRING, DT_DECIMAL32, DT_DECIMAL64, DT_DECIMAL128));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = Collections.singletonList(scheme);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();
        EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);
    }

    @Test
    public  void test_EventClient_attrExtraParams_set_not_true() throws IOException, InterruptedException {
        EventSchema scheme = new EventSchema();
        scheme.setEventType("market");
        scheme.setFieldNames(Arrays.asList("decimal32", "decimal64", "decimal128"));
        scheme.setFieldTypes(Arrays.asList( DT_DECIMAL32, DT_DECIMAL64, DT_DECIMAL128));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR, DF_SCALAR));
        scheme.setFieldExtraParams(Arrays.asList( 10, 19, 39));
        List<EventSchema> eventSchemas = Collections.singletonList(scheme);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();
        String re = null;
        try{
            EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("DT_DECIMAL32 scale 10 is out of bounds, it must be in [0,9].",re);

        scheme.setFieldExtraParams(Arrays.asList( 1, 19, 39));
        String re1 = null;
        try{
            EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re1 = ex.getMessage();
        }
        Assert.assertEquals("DT_DECIMAL64 scale 19 is out of bounds, it must be in [0,18].",re1);

        scheme.setFieldExtraParams(Arrays.asList( 1, 18, 39));
        String re2 = null;
        try{
            EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re2 = ex.getMessage();
        }
        Assert.assertEquals("DT_DECIMAL128 scale 39 is out of bounds, it must be in [0,38].",re2);

        scheme.setFieldExtraParams(Arrays.asList( -1, 10, 10));
        String re3 = null;
        try{
            EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re3 = ex.getMessage();
        }
        Assert.assertEquals("DT_DECIMAL32 scale -1 is out of bounds, it must be in [0,9].",re3);

        scheme.setFieldExtraParams(Arrays.asList( 1, -1, 0));
        String re4 = null;
        try{
            EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re4 = ex.getMessage();
        }
        Assert.assertEquals("DT_DECIMAL64 scale -1 is out of bounds, it must be in [0,18].",re4);

        scheme.setFieldExtraParams(Arrays.asList( 0, 0, -1));
        String re5 = null;
        try{
            EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re5 = ex.getMessage();
        }
        Assert.assertEquals("DT_DECIMAL128 scale -1 is out of bounds, it must be in [0,38].",re5);
    }

    @Test
    public  void test_EventClient_eventTimeFields_not_exist() throws IOException, InterruptedException {
        EventSchema scheme = new EventSchema();
        scheme.setEventType("market");
        scheme.setFieldNames(Arrays.asList("market", "code", "decimal32", "decimal64", "decimal128"));
        scheme.setFieldTypes(Arrays.asList(DT_STRING, DT_STRING, DT_DECIMAL32, DT_DECIMAL64, DT_DECIMAL128));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = Collections.singletonList(scheme);
        List<String> eventTimeFields = Collections.singletonList("datetimev");
        List<String> commonFields = new ArrayList<>();
        String re = null;
        try{
            EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("Event market doesn't contain eventTimeField datetimev.",re);
    }
    @Test
    public  void test_EventClient_eventTimeFields_two_column() throws IOException, InterruptedException {
        conn.run("share streamTable(1000000:0, `time`eventType`event, [TIME,STRING,BLOB]) as inputTable;");
        String script = "share streamTable(1:0, `timestamp`time, [TIMESTAMP,TIME]) as outputTable;\n"+
                "share streamTable(1:0, `string`timestamp, [STRING,TIMESTAMP]) as outputTable1;\n"+
                "class MarketData{\n"+
                "timestamp :: TIMESTAMP\n"+
                "time :: TIME\n"+
                "def MarketData(t,t1){\n"+
                "timestamp = t\n"+
                "time = t1\n"+
                "}\n"+
                "}\n"+
                "class MarketData1{\n"+
                "string :: STRING\n"+
                "timestamp :: TIMESTAMP\n"+
                "def MarketData1(s,t){\n"+
                "string = s\n"+
                "timestamp = t\n"+
                "}\n"+
                "}\n"+
                "share streamTable(array(TIMESTAMP, 0) as timestamp, array(STRING, 0) as eventType, array(BLOB, 0) as blobs) as intput\n"+
                "schema = table(1:0, `eventType`eventKeys`eventValuesTypeString`eventValueTypeID`eventValuesFormID, [STRING, STRING, STRING, INT[], INT[]])\n"+
                "insert into schema values(\"MarketData\", \"timestamp,time\", \"TIMESTAMP,TIME\", [12 8], [0 0])\n"+
                "insert into schema values(\"MarketData1\", \"string,timestamp\", \"STRING,TIMESTAMP\", [18 12], [0 0])\n"+
                "inputSerializer = streamEventSerializer(name=`serInput, eventSchema=schema, outputTable=intput, eventTimeField = \"timestamp\")\n";
        conn.run(script);

        EventSchema scheme = new EventSchema();
        scheme.setEventType("MarketData");
        scheme.setFieldNames(Arrays.asList("timestamp", "time"));
        scheme.setFieldTypes(Arrays.asList( DT_TIMESTAMP,DT_TIME));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        EventSchema scheme1 = new EventSchema();
        scheme1.setEventType("MarketData1");
        scheme1.setFieldNames(Arrays.asList("string", "timestamp"));
        scheme1.setFieldTypes(Arrays.asList(DT_STRING, DT_TIMESTAMP));
        scheme1.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = new ArrayList<>();
        eventSchemas.add(scheme);
        eventSchemas.add(scheme1);
        List<String> eventTimeFields = Arrays.asList(new String[]{"time", "timestamp"});
        List<String> commonFields = new ArrayList<>();
        EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        client.subscribe(HOST, PORT, "intput", "test1", handler1, -1, true, "admin", "123456");
        conn.run("marketData1 = MarketData(now(),time(1));\n marketData2 = MarketData1(\"tesrtttt\",now());\n appendEvent(inputSerializer, [marketData1,marketData2])");
        sleep(1000);
        BasicTable re = (BasicTable)conn.run("select * from outputTable");
        BasicTable re1 = (BasicTable)conn.run("select * from outputTable1");
        BasicTable re2 = (BasicTable)conn.run("select timestamp from intput");

        Assert.assertEquals(1,re.rows());
        Assert.assertEquals(1,re1.rows());
        Assert.assertEquals(re2.getColumn(0).get(0).getString(),re.getColumn(0).get(0).getString());
        Assert.assertEquals("00:00:00.001",re.getColumn(1).get(0).getString());
        Assert.assertEquals("tesrtttt",re1.getColumn(0).get(0).getString());
        Assert.assertEquals(re2.getColumn(0).get(0).getString(),re1.getColumn(1).get(0).getString());
        client.unsubscribe(HOST, PORT, "intput", "test1");
    }
    @Test
    public  void test_EventClient_commonFields_one_column() throws IOException, InterruptedException {
        String script = "share streamTable(1:0, `timestamp`time`commonKey, [TIMESTAMP,TIME,TIMESTAMP]) as outputTable;\n"+
                "share streamTable(1:0, `string`timestamp`commonKey, [STRING,TIMESTAMP,TIMESTAMP]) as outputTable1;\n"+
                "class MarketData{\n"+
                "timestamp :: TIMESTAMP\n"+
                "time :: TIME\n"+
                "def MarketData(t,t1){\n"+
                "timestamp = t\n"+
                "time = t1\n"+
                "}\n"+
                "}\n"+
                "class MarketData1{\n"+
                "string :: STRING\n"+
                "timestamp :: TIMESTAMP\n"+
                "def MarketData1(s,t){\n"+
                "string = s\n"+
                "timestamp = t\n"+
                "}\n"+
                "}\n"+
                "share streamTable(array(TIMESTAMP, 0) as timestamp, array(STRING, 0) as eventType, array(BLOB, 0) as blobs,array(TIMESTAMP, 0) as commonKey) as intput\n"+
                "schema = table(1:0, `eventType`eventKeys`eventValuesTypeString`eventValueTypeID`eventValuesFormID, [STRING, STRING, STRING, INT[], INT[]])\n"+
                "insert into schema values(\"MarketData\", \"timestamp,time\", \"TIMESTAMP,TIME\", [12 8], [0 0])\n"+
                "insert into schema values(\"MarketData1\", \"string,timestamp\", \"STRING,TIMESTAMP\", [18 12], [0 0])\n"+
                "inputSerializer = streamEventSerializer(name=`serInput, eventSchema=schema, outputTable=intput, eventTimeField = \"timestamp\", commonField = \"timestamp\")\n";
        conn.run(script);

        EventSchema scheme = new EventSchema();
        scheme.setEventType("MarketData");
        scheme.setFieldNames(Arrays.asList("timestamp", "time"));
        scheme.setFieldTypes(Arrays.asList( DT_TIMESTAMP,DT_TIME));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        EventSchema scheme1 = new EventSchema();
        scheme1.setEventType("MarketData1");
        scheme1.setFieldNames(Arrays.asList("string", "timestamp"));
        scheme1.setFieldTypes(Arrays.asList(DT_STRING, DT_TIMESTAMP));
        scheme1.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = new ArrayList<>();
        eventSchemas.add(scheme);
        eventSchemas.add(scheme1);
        List<String> eventTimeFields = Arrays.asList(new String[]{"time", "timestamp"});
        List<String> commonFields = Arrays.asList(new String[]{"timestamp"});
        EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        client.subscribe(HOST, PORT, "intput", "test1", handler1, -1, true, "admin", "123456");
        conn.run("marketData1 = MarketData(now(),time(1));\n marketData2 = MarketData1(\"tesrtttt\",now());\n appendEvent(inputSerializer, [marketData1,marketData2])");
        sleep(1000);
        BasicTable re = (BasicTable)conn.run("select * from outputTable");
        BasicTable re1 = (BasicTable)conn.run("select * from outputTable1");
        BasicTable re2 = (BasicTable)conn.run("select timestamp from intput");

        Assert.assertEquals(1,re.rows());
        Assert.assertEquals(1,re1.rows());
        Assert.assertEquals(re2.getColumn(0).get(0).getString(),re.getColumn(0).get(0).getString());
        Assert.assertEquals("00:00:00.001",re.getColumn(1).get(0).getString());
        Assert.assertEquals("tesrtttt",re1.getColumn(0).get(0).getString());
        Assert.assertEquals(re2.getColumn(0).get(1).getString(),re1.getColumn(1).get(0).getString());
        client.unsubscribe(HOST, PORT, "intput", "test1");
    }

    @Test
    public  void test_EventClient_commonFields_two_column() throws IOException, InterruptedException {
        conn.run("share streamTable(1000000:0, `eventType`event`comment1`comment2, [STRING,BLOB,TIME,STRING]) as inputTable;");
        EventSchema scheme = new EventSchema();
        scheme.setEventType("market");
        scheme.setFieldNames(Arrays.asList("market", "time"));
        scheme.setFieldTypes(Arrays.asList(DT_STRING, DT_TIME));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        EventSchema scheme1 = new EventSchema();
        scheme1.setEventType("market1");
        scheme1.setFieldNames(Arrays.asList("market", "time"));
        scheme1.setFieldTypes(Arrays.asList(DT_STRING, DT_TIME));
        scheme1.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = new ArrayList<>();
        eventSchemas.add(scheme);
        eventSchemas.add(scheme1);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = Arrays.asList(new String[]{"time","market"});
        EventSender sender = new EventSender(conn, "inputTable",eventSchemas, eventTimeFields, commonFields);
        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicString("123456"));
        attributes.add(new BasicTime(LocalTime.from(LocalDateTime.of(2024,3,22,10,45,3,100000000))));
        sender.sendEvent("market", attributes);

        List<Entity> attributes1 = new ArrayList<>();
        attributes1.add(new BasicString("tesrtrrr"));
        attributes1.add(new BasicTime(LocalTime.from(LocalDateTime.of(2024,3,22,12,45,3,100000000))));
        sender.sendEvent("market1", attributes1);

        BasicTable re = (BasicTable)conn.run("select * from inputTable");
        Assert.assertEquals(2,re.rows());
        Assert.assertEquals("10:45:03.100",re.getColumn(2).get(0).getString());
        Assert.assertEquals("12:45:03.100",re.getColumn(2).get(1).getString());
        Assert.assertEquals("123456",re.getColumn(3).get(0).getString());
        Assert.assertEquals("tesrtrrr",re.getColumn(3).get(1).getString());
    }
    public static void subscribePrepare() throws IOException {
        conn.run("share streamTable(1000000:0, `timestamp`eventType`event`comment1, [TIMESTAMP,STRING,BLOB,STRING]) as inputTable;");
        EventSchema scheme = new EventSchema();
        scheme.setEventType("MarketData");
        scheme.setFieldNames(Arrays.asList("timestamp", "comment1"));
        scheme.setFieldTypes(Arrays.asList( DT_TIMESTAMP,DT_STRING));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = new ArrayList<>();
        eventSchemas.add(scheme);
        List<String> eventTimeFields = Arrays.asList(new String[]{"timestamp"});
        List<String> commonFields = Arrays.asList(new String[]{"comment1"});
        sender = new EventSender(conn, "inputTable", eventSchemas, eventTimeFields, commonFields);
        client = new EventClient(eventSchemas, eventTimeFields, commonFields);
    }
    @Test
    public  void test_EventClient_subscribe_host_null() throws IOException, InterruptedException {
        subscribePrepare();
        String re = null;
        try{
            client.subscribe(null, PORT, "inputTable", "test1", handler1, -1, true, "admin", "123456");
        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("Couldn't send script/function to the remote host because the connection has been closed",re);
    }
    @Test
    public  void test_EventClient_subscribe_host_not_true() throws IOException, InterruptedException {
        subscribePrepare();
        String re = null;
        try{
            client.subscribe("erer", PORT, "inputTable", "test1", handler1, -1, true, "admin", "123456");
        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("Couldn't send script/function to the remote host because the connection has been closed",re);
    }
    @Test
    public  void test_EventClient_subscribe_port_0() throws IOException, InterruptedException {
        subscribePrepare();
        String re = null;
        try{
            client.subscribe(HOST, 0, "inputTable", "test1", handler1, -1, true, "admin", "123456");
        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("Couldn't send script/function to the remote host because the connection has been closed",re);
    }

    @Test
    public  void test_EventClient_subscribe_port_not_true() throws IOException, InterruptedException {
        subscribePrepare();
        String re = null;
        try{
            client.subscribe(HOST, 18888, "inputTable", "test1", handler1, -1, true, "admin", "123456");
        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("Couldn't send script/function to the remote host because the connection has been closed",re);
    }

    @Test
    public  void test_EventClient_subscribe_tableName_not_exist() throws IOException, InterruptedException {
        subscribePrepare();
        String re = null;
        try{
            client.subscribe(HOST, PORT, "inputTable111", "test1", handler1, -1, true, "admin", "123456");
        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals(true,re.contains("The shared table inputTable111 doesn't exist."));
    }

    @Test
    public  void test_EventClient_subscribe_tableName_null() throws IOException, InterruptedException {
        subscribePrepare();
        String re = null;
        try{
            client.subscribe(HOST, PORT, null, "test1", handler1, -1, true, "admin", "123456");
        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals("EventClient subscribe 'tableName' param cannot be null or empty.",re);
        String re1 = null;
        try{
            client.subscribe(HOST, PORT, "", "test1", handler1, -1, true, "admin", "123456");
        }catch(Exception ex){
            re1 = ex.getMessage();
        }
        Assert.assertEquals("EventClient subscribe 'tableName' param cannot be null or empty.",re1);
    }

    @Test
    public  void test_EventClient_subscribe_actionName_exist() throws IOException, InterruptedException {
        subscribePrepare();
        conn.run("share streamTable(1000000:0, `eventType`event`comment1`comment2, [STRING,BLOB,TIME,STRING]) as inputTable1;");
        client.subscribe(HOST, PORT, "inputTable", "test1", handler1, -1, true, "admin", "123456");
        client.subscribe(HOST, PORT, "inputTable1", "test1", handler1, -1, true, "admin", "123456");
        client.unsubscribe(HOST, PORT, "inputTable", "test1");
        client.unsubscribe(HOST, PORT, "inputTable1", "test1");
    }
    @Test
    public  void test_EventClient_subscribe_actionName_null() throws IOException, InterruptedException {
        subscribePrepare();
        client.subscribe(HOST, PORT, "inputTable", null, handler1, -1, true, "admin", "123456");
        client.unsubscribe(HOST, PORT, "inputTable",null);
    }
    @Test
    public  void test_EventClient_subscribe_handler_null() throws IOException, InterruptedException {
        subscribePrepare();
        String re = null;
        client.subscribe(HOST, PORT, "inputTable", "test1", null, -1, true, "admin", "123456");
        client.unsubscribe(HOST, PORT, "inputTable", "test1");
    }
    @Test
    public  void test_EventClient_subscribe_offset_negative_1() throws IOException, InterruptedException {
        subscribePrepare();
        conn.run("share table(100:0, `timestamp`comment1, [TIMESTAMP,STRING]) as outputTable;");
        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicTimestamp(LocalDateTime.of(2024,3,22,10,45,3,100000000)));
        attributes.add(new BasicString("123456"));
        sender.sendEvent("MarketData", attributes);
        client.subscribe(HOST, PORT, "inputTable", "test1", handler, -1, true, "admin", "123456");
        sender.sendEvent("MarketData", attributes);
        sleep(1000);
        BasicTable re = (BasicTable)conn.run("select * from outputTable");
        Assert.assertEquals(1,re.rows());
        client.unsubscribe(HOST, PORT, "inputTable", "test1");
    }
    @Test
    public  void test_EventClient_subscribe_offset_negative_2() throws IOException, InterruptedException {
        subscribePrepare();
        conn.run("share table(100:0, `timestamp`comment1, [TIMESTAMP,STRING]) as outputTable;");
        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicTimestamp(LocalDateTime.of(2024,3,22,10,45,3,100000000)));
        attributes.add(new BasicString("123456"));
        sender.sendEvent("MarketData", attributes);
        client.subscribe(HOST, PORT, "inputTable", "test1", handler, -2, true, "admin", "123456");
        sender.sendEvent("MarketData", attributes);
        sleep(1000);
        BasicTable re = (BasicTable)conn.run("select * from outputTable");
        Assert.assertEquals(1,re.rows());
        client.unsubscribe(HOST, PORT, "inputTable", "test1");
    }
    @Test
    public  void test_EventClient_subscribe_offset_0() throws IOException, InterruptedException {
        subscribePrepare();
        conn.run("share table(100:0, `timestamp`comment1, [TIMESTAMP,STRING]) as outputTable;");
        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicTimestamp(LocalDateTime.of(2024,3,22,10,45,3,100000000)));
        attributes.add(new BasicString("123456"));
        sender.sendEvent("MarketData", attributes);
        client.subscribe(HOST, PORT, "inputTable", "test1", handler, 0, true, "admin", "123456");
        sender.sendEvent("MarketData", attributes);
        sleep(1000);
        BasicTable re = (BasicTable)conn.run("select * from outputTable");
        Assert.assertEquals(2,re.rows());
    }

    @Test
    public  void test_EventClient_subscribe_offset_1() throws IOException, InterruptedException {
        subscribePrepare();
        conn.run("share table(100:0, `timestamp`comment1, [TIMESTAMP,STRING]) as outputTable;");
        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicTimestamp(LocalDateTime.of(2024,3,22,10,45,3,100000000)));
        attributes.add(new BasicString("123456"));
        sender.sendEvent("MarketData", attributes);
        client.subscribe(HOST, PORT, "inputTable", "test1", handler, 1, true, "admin", "123456");
        sender.sendEvent("MarketData", attributes);
        sleep(1000);
        BasicTable re = (BasicTable)conn.run("select * from outputTable");
        Assert.assertEquals(1,re.rows());
    }
    @Test
    public  void test_EventClient_subscribe_offset_not_match() throws IOException, InterruptedException {
        subscribePrepare();
        conn.run("share table(100:0, `timestamp`comment1, [TIMESTAMP,STRING]) as outputTable;");
        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicTimestamp(LocalDateTime.of(2024,3,22,10,45,3,100000000)));
        attributes.add(new BasicString("123456"));
        sender.sendEvent("MarketData", attributes);
        String re = null;
        try{
            client.subscribe(HOST, PORT, "inputTable", "test1", handler, 2, true, "admin", "123456");
        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals(true,re.contains("Can't find the message with offset"));
    }
    @Test
    public  void test_EventClient_subscribe_reconnect_true() throws IOException, InterruptedException {
        subscribePrepare();
        conn.run("share table(100:0, `timestamp`comment1, [TIMESTAMP,STRING]) as outputTable;");
        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicTimestamp(LocalDateTime.of(2024,3,22,10,45,3,100000000)));
        attributes.add(new BasicString("123456"));
        sender.sendEvent("MarketData", attributes);
        client.subscribe(HOST, PORT, "inputTable", "test1", handler, -1, false, "admin", "123456");
        sleep(1000);
        client.unsubscribe(HOST, PORT, "inputTable", "test1");
    }

    @Test
    public  void test_EventClient_subscribe_reconnect_false() throws IOException, InterruptedException {
        subscribePrepare();
        conn.run("share table(100:0, `timestamp`comment1, [TIMESTAMP,STRING]) as outputTable;");
        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicTimestamp(LocalDateTime.of(2024,3,22,10,45,3,100000000)));
        attributes.add(new BasicString("123456"));
        sender.sendEvent("MarketData", attributes);
        client.subscribe(HOST, PORT, "inputTable", "test1", handler, -1, true, "admin", "123456");
        sleep(1000);
        client.unsubscribe(HOST, PORT, "inputTable", "test1");
    }

    @Test
    public  void test_EventClient_subscribe_user_error() throws IOException, InterruptedException {
        subscribePrepare();
        String re = null;
        try{
            client.subscribe(HOST, PORT, "inputTable", "test1", handler1, -1, true, "admin123", "123456");
        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals(true,re.contains("The user name or password is incorrect"));
    }


    @Test
    public  void test_EventClient_subscribe_password_error() throws IOException, InterruptedException {
        subscribePrepare();
        String re = null;
        try{
            client.subscribe(HOST, PORT, "inputTable", "test1", handler1, -1, true, "admin", "123456WWW");
        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals(true,re.contains("The user name or password is incorrect"));
    }

    @Test
    public  void test_EventClient_subscribe_admin() throws IOException, InterruptedException {
        PrepareUser("user1","123456");
        DBConnection conn = new DBConnection();
        conn.connect(HOST, PORT,"user1","123456");
        conn.run("share streamTable(1000000:0, `timestamp`eventType`event`comment1, [TIMESTAMP,STRING,BLOB,STRING]) as inputTable;");
        conn.run("addAccessControl(`inputTable)");
        conn.run("share table(100:0, `timestamp`comment1, [TIMESTAMP,STRING]) as outputTable;");
        subscribePrepare();

        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicTimestamp(LocalDateTime.of(2024,3,22,10,45,3,100000000)));
        attributes.add(new BasicString("123456"));
        client.subscribe(HOST, PORT, "inputTable", "test1", handler, -1, true, "admin", "123456");
        sender.sendEvent("MarketData", attributes);
        sleep(1000);
        BasicTable re = (BasicTable)conn.run("select * from outputTable");
        Assert.assertEquals(1,re.rows());
    }
    @Test
    public  void test_EventClient_subscribe_other_user() throws IOException, InterruptedException {
        PrepareUser("user1","123456");
        DBConnection conn = new DBConnection();
        conn.connect(HOST, PORT,"user1","123456");
        conn.run("share streamTable(1000000:0, `timestamp`eventType`event`comment1, [TIMESTAMP,STRING,BLOB,STRING]) as inputTable;");
        conn.run("addAccessControl(`inputTable)");
        conn.run("share table(100:0, `timestamp`comment1, [TIMESTAMP,STRING]) as outputTable;");
        subscribePrepare();

        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicTimestamp(LocalDateTime.of(2024,3,22,10,45,3,100000000)));
        attributes.add(new BasicString("123456"));
        client.subscribe(HOST, PORT, "inputTable", "test1", handler, -1, true, "user1", "123456");
        sender.sendEvent("MarketData", attributes);
        sleep(1000);
        BasicTable re = (BasicTable)conn.run("select * from outputTable");
        Assert.assertEquals(1,re.rows());
    }
    @Test
    public  void test_EventClient_other_user_unallow() throws IOException, InterruptedException {
        PrepareUser("user1","123456");
        PrepareUser("user2","123456");
        DBConnection conn = new DBConnection();
        conn.connect(HOST, PORT,"user1","123456");
        conn.run("share streamTable(1000000:0, `timestamp`eventType`event`comment1, [TIMESTAMP,STRING,BLOB,STRING]) as inputTable;");
        conn.run("addAccessControl(`inputTable)");
        EventSchema scheme = new EventSchema();
        scheme.setEventType("MarketData");
        scheme.setFieldNames(Arrays.asList("timestamp", "comment1"));
        scheme.setFieldTypes(Arrays.asList( DT_TIMESTAMP,DT_STRING));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = new ArrayList<>();
        eventSchemas.add(scheme);
        List<String> eventTimeFields = Arrays.asList(new String[]{"timestamp"});
        List<String> commonFields = Arrays.asList(new String[]{"comment1"});
        sender = new EventSender(conn, "inputTable", eventSchemas, eventTimeFields, commonFields);
        client = new EventClient(eventSchemas, eventTimeFields, commonFields);
        String re = null;
        try{
            client.subscribe(HOST, PORT, "inputTable", "test1", handler1, -1, true, "user2", "123456");
        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals(true, re.contains("No access to shared table [inputTable]"));
    }
    @Test
    public  void test_EventClient_subscribe_unsubscribe_resubscribe() throws IOException, InterruptedException {
        subscribePrepare();
        conn.run("share table(100:0, `timestamp`comment1, [TIMESTAMP,STRING]) as outputTable;");
        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicTimestamp(LocalDateTime.of(2024,3,22,10,45,3,100000000)));
        attributes.add(new BasicString("123456"));
        sender.sendEvent("MarketData", attributes);
        for(int i=0;i<10;i++) {
            client.subscribe(HOST, PORT, "inputTable", "test1", handler, -1, true, "admin", "123456");
            sender.sendEvent("MarketData", attributes);
            sleep(200);
            client.unsubscribe(HOST, PORT, "inputTable", "test1");
            client.subscribe(HOST, PORT, "inputTable", "test1", handler, -1, true, "admin", "123456");
            sender.sendEvent("MarketData", attributes);
            sleep(200);
            client.unsubscribe(HOST, PORT, "inputTable", "test1");
        }
        sleep(1000);
        BasicTable re = (BasicTable)conn.run("select * from outputTable");
        Assert.assertEquals(20,re.rows());
    }
    @Test
    public  void test_EventClient_subscribe_duplicated() throws IOException, InterruptedException {
        subscribePrepare();
        client.subscribe(HOST, PORT, "inputTable", "test1", handler1, -1, true, "admin", "123456");
        String re = null;
        try{
            client.subscribe(HOST, PORT, "inputTable", "test1", handler1, -1, true, "admin", "123456");
        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals(true, re.contains("already be subscribed"));
    }
    @Test(expected = NullPointerException.class)
    public  void test_EventClient_not_subscribe_unsubscribe() throws IOException, InterruptedException {
        subscribePrepare();
        String re = null;
        client.unsubscribe(HOST, PORT, "inputTable", "test1");
    }

    @Test
    public  void test_EventClient_unsubscribe_duplicated() throws IOException, InterruptedException {
        subscribePrepare();
        client.subscribe(HOST, PORT, "inputTable", "test1", handler1, -1, true, "admin", "123456");
        client.unsubscribe(HOST, PORT, "inputTable", "test1");
        String re = null;
        try{
            client.unsubscribe(HOST, PORT, "inputTable", "test1");
        }catch(Exception ex){
            re = ex.getMessage();
        }
        Assert.assertEquals(true, re.contains("doesn't exist. function: stopPublishTable"));
    }

    //@Test
    public  void test_EventClient_subscribe_haStreamTable() throws IOException, InterruptedException {
        String script = "try{\ndropStreamTable(`inputTable)\n}catch(ex){\n}\n"+
                "table = table(1000000:0, `timestamp`eventType`event`comment1, [TIMESTAMP,STRING,BLOB,STRING]);\n"+
                "haStreamTable("+GROUP_ID+", table, `inputTable, 100000);\n"+
                "share table(100:0, `timestamp`comment1, [TIMESTAMP,STRING]) as outputTable;\n";
        conn.run(script);
        EventSchema scheme = new EventSchema();
        scheme.setEventType("MarketData");
        scheme.setFieldNames(Arrays.asList("timestamp", "comment1"));
        scheme.setFieldTypes(Arrays.asList( DT_TIMESTAMP,DT_STRING));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = new ArrayList<>();
        eventSchemas.add(scheme);
        List<String> eventTimeFields = Arrays.asList(new String[]{"timestamp"});
        List<String> commonFields = Arrays.asList(new String[]{"comment1"});
        sender = new EventSender(conn, "inputTable", eventSchemas, eventTimeFields, commonFields);
        client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicTimestamp(LocalDateTime.of(2024,3,22,10,45,3,100000000)));
        attributes.add(new BasicString("123456"));
        client.subscribe(HOST, PORT, "inputTable", "test1", handler, -1, true, "admin", "123456");
        sender.sendEvent("MarketData", attributes);
        sleep(1000);
        BasicTable re = (BasicTable)conn.run("select * from outputTable");
        Assert.assertEquals(1,re.rows());
    }
    @Test
    public  void test_EventClient_subscribe_haStreamTable_leader() throws IOException, InterruptedException {
        BasicString StreamLeaderTmp = (BasicString)conn.run(String.format("getStreamingLeader(%d)", GROUP_ID));
        String StreamLeader = StreamLeaderTmp.getString();
        BasicString StreamLeaderHostTmp = (BasicString)conn.run(String.format("(exec host from rpc(getControllerAlias(), getClusterPerf) where name=\"%s\")[0]", StreamLeader));
        String StreamLeaderHost = StreamLeaderHostTmp.getString();
        BasicInt StreamLeaderPortTmp = (BasicInt)conn.run(String.format("(exec port from rpc(getControllerAlias(), getClusterPerf) where mode = 0 and  name=\"%s\")[0]", StreamLeader));
        int StreamLeaderPort = StreamLeaderPortTmp.getInt();
        System.out.println(StreamLeaderHost);
        System.out.println(StreamLeaderPort);
        DBConnection conn_leader = new DBConnection();
        conn_leader.connect(StreamLeaderHost, StreamLeaderPort, "admin", "123456");
        String script = "try{\ndropStreamTable(`inputTable_1)\n}catch(ex){\n}\n"+
            "table = table(1000000:0, `timestamp`eventType`event`comment1, [TIMESTAMP,STRING,BLOB,STRING]);\n"+
            "haStreamTable("+GROUP_ID+", table, `inputTable_1, 100000);\n"+
            "share table(100:0, `timestamp`comment1, [TIMESTAMP,STRING]) as outputTable;\n";
        conn_leader.run(script);
        EventSchema scheme = new EventSchema();
        scheme.setEventType("MarketData");
        scheme.setFieldNames(Arrays.asList("timestamp", "comment1"));
        scheme.setFieldTypes(Arrays.asList( DT_TIMESTAMP,DT_STRING));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = new ArrayList<>();
        eventSchemas.add(scheme);
        List<String> eventTimeFields = Arrays.asList(new String[]{"timestamp"});
        List<String> commonFields = Arrays.asList(new String[]{"comment1"});
        sender = new EventSender(conn_leader, "inputTable_1", eventSchemas, eventTimeFields, commonFields);
        client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicTimestamp(LocalDateTime.of(2024,3,22,10,45,3,100000000)));
        attributes.add(new BasicString("123456"));

        final DBConnection finalConn1 = conn_leader;
        EventMessageHandler handler = new EventMessageHandler() {
            @Override
            public void doEvent(String eventType, List<Entity> attribute) {
                try {
                    finalConn1.run("tableInsert{outputTable}", attribute);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
        };
        client.subscribe(StreamLeaderHost, StreamLeaderPort, "inputTable_1", "test1", handler, -1, true, "admin", "123456");
        sender.sendEvent("MarketData", attributes);
        sleep(1000);
        BasicTable re = (BasicTable)conn_leader.run("select * from outputTable");
        Assert.assertEquals(1,re.rows());
        Assert.assertEquals("2024.03.22T10:45:03.100",re.getColumn(0).get(0).getString());
        Assert.assertEquals("123456",re.getColumn(1).get(0).getString());
        client.unsubscribe(StreamLeaderHost, StreamLeaderPort, "inputTable_1", "test1");
    }

    //@Test//not support
    public  void test_EventClient_subscribe_haStreamTable_follower() throws IOException, InterruptedException {
        String script0 ="leader = getStreamingLeader("+GROUP_ID+");\n" +
                "groupSitesStr = (exec sites from getStreamingRaftGroups() where id =="+GROUP_ID+")[0];\n"+
                "groupSites = split(groupSitesStr, \",\");\n"+
                "followerInfo = exec top 1 *  from rpc(getControllerAlias(), getClusterPerf) where site in groupSites and name!=leader;";
        conn.run(script0);
        BasicString StreamFollowerHostTmp = (BasicString)conn.run("(exec host from followerInfo)[0]");
        String StreamFollowerHost = StreamFollowerHostTmp.getString();
        BasicInt StreamFollowerPortTmp = (BasicInt)conn.run("(exec port from followerInfo)[0]");
        int StreamFollowerPort = StreamFollowerPortTmp.getInt();
        System.out.println(StreamFollowerHost);
        System.out.println(StreamFollowerPort);
        DBConnection conn_follower = new DBConnection();
        conn_follower.connect(StreamFollowerHost, StreamFollowerPort, "admin", "123456");
        String script = "try{\ndropStreamTable(`inputTable_1)\n}catch(ex){\n}\n"+
                "table = table(1000000:0, `timestamp`eventType`event`comment1, [TIMESTAMP,STRING,BLOB,STRING]);\n"+
                "haStreamTable("+GROUP_ID+", table, `inputTable_1, 100000);" +
                "sleep(1000);\n"+
                "share table(100:0, `timestamp`comment1, [TIMESTAMP,STRING]) as outputTable;\n";
        conn_follower.run(script);
        EventSchema scheme = new EventSchema();
        scheme.setEventType("MarketData");
        scheme.setFieldNames(Arrays.asList("timestamp", "comment1"));
        scheme.setFieldTypes(Arrays.asList( DT_TIMESTAMP,DT_STRING));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = new ArrayList<>();
        eventSchemas.add(scheme);
        List<String> eventTimeFields = Arrays.asList(new String[]{"timestamp"});
        List<String> commonFields = Arrays.asList(new String[]{"comment1"});
        sender = new EventSender(conn_follower, "inputTable_1", eventSchemas, eventTimeFields, commonFields);
        client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicTimestamp(LocalDateTime.of(2024,3,22,10,45,3,100000000)));
        attributes.add(new BasicString("123456"));
        final DBConnection finalConn1 = conn_follower;
        EventMessageHandler handler = new EventMessageHandler() {
            @Override
            public void doEvent(String eventType, List<Entity> attribute) {
                System.out.println("eventType: ");
                System.out.println("eventType: " + eventType);
                System.out.println(attribute.toString());
                try {
                    finalConn1.run("tableInsert{outputTable}", attribute);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
        };
        client.subscribe(StreamFollowerHost, StreamFollowerPort, "inputTable_1", "test1", handler, -1, true, "admin", "123456");
        sender.sendEvent("MarketData", attributes);
        sleep(1000);
        BasicTable re = (BasicTable)conn_follower.run("select * from outputTable");
        Assert.assertEquals(1,re.rows());
        Assert.assertEquals("2024.03.22T10:45:03.100",re.getColumn(0).get(0).getString());
        Assert.assertEquals("123456",re.getColumn(1).get(0).getString());
        client.unsubscribe(StreamFollowerHost, StreamFollowerPort, "inputTable_1", "test1");
    }

    @Test
    public  void test_EventClient_subscribe_all_dateType_1() throws IOException, InterruptedException {
        String script = "share streamTable(1:0, `eventTime`eventType`blobs, [TIMESTAMP,STRING,BLOB]) as inputTable;\n" +
                "share table(100:0, `boolv`charv`shortv`intv`longv`doublev`floatv`datev`monthv`timev`minutev`secondv`datetimev`timestampv`nanotimev`nanotimestampv`stringv`datehourv`uuidv`ippaddrv`int128v`blobv`pointv`complexv`decimal32v`decimal64v`decimal128v, [BOOL, CHAR, SHORT, INT, LONG, DOUBLE, FLOAT, DATE, MONTH, TIME, MINUTE, SECOND, DATETIME, TIMESTAMP, NANOTIME, NANOTIMESTAMP, STRING, DATEHOUR, UUID, IPADDR, INT128, BLOB, POINT, COMPLEX, DECIMAL32(3), DECIMAL64(8), DECIMAL128(10)]) as outputTable;\n";
        conn.run(script);
        String script1 = "class event_all_dateType{\n" +
                "\tboolv :: BOOL\n" +
                "\tcharv :: CHAR\n" +
                "\tshortv :: SHORT\n" +
                "\tintv :: INT\n" +
                "\tlongv :: LONG\n" +
                "\tdoublev :: DOUBLE \n" +
                "\tfloatv :: FLOAT\n" +
                "\tdatev :: DATE\n" +
                "\tmonthv :: MONTH\n" +
                "\ttimev :: TIME\n" +
                "\tminutev :: MINUTE\n" +
                "\tsecondv :: SECOND\n" +
                "\tdatetimev :: DATETIME \n" +
                "\ttimestampv :: TIMESTAMP\n" +
                "\tnanotimev :: NANOTIME\n" +
                "\tnanotimestampv :: NANOTIMESTAMP\n" +
                //"\tsymbolv :: SYMBOL\n" +
                "\tstringv :: STRING\n" +
                "\tdatehourv :: DATEHOUR\n" +
                "\tuuidv :: UUID\n" +
                "\tippaddrv :: IPADDR \n" +
                "\tint128v :: INT128\n" +
                "\tblobv :: BLOB\n" +
                "\tpointv :: POINT\n" +
                "\tcomplexv :: COMPLEX\n" +
                "\tdecimal32v :: DECIMAL32(3)\n" +
                "\tdecimal64v :: DECIMAL64(8)\n" +
                "\tdecimal128v :: DECIMAL128(10) \n" +
                "  def event_all_dateType(bool, char, short, int, long, double, float, date, month, time, minute, second, datetime, timestamp, nanotime, nanotimestamp,  string, datehour, uuid, ippaddr, int128, blob,point, complex, decimal32, decimal64, decimal128){\n" +
                "\tboolv = bool\n" +
                "\tcharv = char\n" +
                "\tshortv = short\n" +
                "\tintv = int\n" +
                "\tlongv = long\n" +
                "\tdoublev = double\n" +
                "\tfloatv = float\n" +
                "\tdatev = date\n" +
                "\tmonthv = month\n" +
                "\ttimev = time\n" +
                "\tminutev = minute\n" +
                "\tsecondv = second\n" +
                "\tdatetimev = datetime\n" +
                "\ttimestampv = timestamp\n" +
                "\tnanotimev = nanotime\n" +
                "\tnanotimestampv = nanotimestamp\n" +
                //"\tsymbolv = symbol\n" +
                "\tstringv = string\n" +
                "\tdatehourv = datehour\n" +
                "\tuuidv = uuid\n" +
                "\tippaddrv = ippaddr\n" +
                "\tint128v = int128\n" +
                "\tblobv = blob\n" +
                "\tpointv = point\n" +
                "\tcomplexv = complex\n" +
                "\tdecimal32v = decimal32\n" +
                "\tdecimal64v = decimal64\n" +
                "\tdecimal128v = decimal128\n" +
                "  \t}\n" +
                "}   \n" +
                "schemaTable = table(array(STRING, 0) as eventType, array(STRING, 0) as eventKeys, array(INT[], ) as type, array(INT[], 0) as form)\n" +
                "eventType = 'event_all_dateType'\n" +
                "eventKeys = 'boolv,charv,shortv,intv,longv,doublev,floatv,datev,monthv,timev,minutev,secondv,datetimev,timestampv,nanotimev,nanotimestampv,stringv,datehourv,uuidv,ippaddrv,int128v,blobv,pointv,complexv,decimal32v,decimal64v,decimal128v';\n" +
                "typeV = [BOOL, CHAR, SHORT, INT, LONG, DOUBLE, FLOAT, DATE,MONTH, TIME, MINUTE, SECOND, DATETIME, TIMESTAMP, NANOTIME, NANOTIMESTAMP,  STRING, DATEHOUR, UUID, IPADDR, INT128, BLOB, POINT, COMPLEX, DECIMAL32(3), DECIMAL64(8), DECIMAL128(10)];\n" +
                "formV = [SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR];\n" +
                "insert into schemaTable values([eventType], [eventKeys], [typeV],[formV]);\n" +
                "share streamTable(array(TIMESTAMP, 0) as eventTime, array(STRING, 0) as eventType, array(BLOB, 0) as blobs) as intput;\n" +
                "try{\ndropStreamEngine(`serInput)\n}catch(ex){\n}\n" +
                "inputSerializer = streamEventSerializer(name=`serInput, eventSchema=schemaTable, outputTable=intput, eventTimeField = \"timestampv\");" ;
        conn.run(script1);
        EventSchema scheme = new EventSchema();
        scheme.setEventType("event_all_dateType");
        scheme.setFieldNames(Arrays.asList("boolv", "charv", "shortv", "intv", "longv", "doublev", "floatv", "datev", "monthv", "timev", "minutev", "secondv", "datetimev", "timestampv", "nanotimev", "nanotimestampv",  "stringv", "datehourv", "uuidv", "ippaddrv", "int128v", "blobv", "pointv", "complexv", "decimal32v", "decimal64v", "decimal128v"));
        scheme.setFieldTypes(Arrays.asList(DT_BOOL, DT_BYTE, DT_SHORT, DT_INT, DT_LONG, DT_DOUBLE, DT_FLOAT, DT_DATE, DT_MONTH, DT_TIME, DT_MINUTE, DT_SECOND, DT_DATETIME, DT_TIMESTAMP, DT_NANOTIME, DT_NANOTIMESTAMP, DT_STRING, DT_DATEHOUR, DT_UUID, DT_IPADDR, DT_INT128, DT_BLOB, DT_POINT, DT_COMPLEX, DT_DECIMAL32, DT_DECIMAL64, DT_DECIMAL128));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR,  DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR));
        scheme.setFieldExtraParams(Arrays.asList(null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, 3, 8, 10));

        List<EventSchema> eventSchemas = Collections.singletonList(scheme);
        List<String> eventTimeFields = Collections.singletonList("datetimev");
        List<String> commonFields = new ArrayList<>();

        EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);
        client.subscribe(HOST, PORT, "intput", "test1", handler, -1, true, "admin", "123456");

        Preparedata(1);
        String script2 = "data1=select * from data;\n" +
                "i = 0\n" +
                "\tall_data_type1=event_all_dateType(data1.row(i)[`boolv], data1.row(i)[`charv], data1.row(i)[`shortv], data1.row(i)[`intv],data1.row(i)[`longv], data1.row(i)[`doublev], data1.row(i)[`floatv], data1.row(i)[`datev],data1.row(i)[`monthv], data1.row(i)[`timev], data1.row(i)[`minutev], data1.row(i)[`secondv],data1.row(i)[`datetimev], data1.row(i)[`timestampv], data1.row(i)[`nanotimev], data1.row(i)[`nanotimestampv], data1.row(i)[`stringv], data1.row(i)[`datehourv], data1.row(i)[`uuidv], data1.row(i)[`ippaddrv],data1.row(i)[`int128v], blob(data1.row(i)[`blobv]), data1.row(i)[`pointv], data1.row(i)[`complexv], data1.row(i)[`decimal32v], data1.row(i)[`decimal64v], data1.row(i)[`decimal128v])\n" +
                "\tappendEvent(inputSerializer, all_data_type1)\n" ;
        conn.run(script2);
        sleep(10000);
        BasicTable bt1 = (BasicTable)conn.run("select * from data;");
        Assert.assertEquals(1,bt1.rows());
        sleep(20000);
        BasicTable bt2 = (BasicTable)conn.run("select * from outputTable;");
        Assert.assertEquals(1,bt2.rows());
        checkData(bt1,bt2);
    }
    @Test
    public  void test_EventClient_subscribe_all_dateType_100() throws IOException, InterruptedException {
        String script = "share streamTable(1:0, `eventTime`eventType`blobs, [TIMESTAMP,STRING,BLOB]) as inputTable;\n" +
                "share table(100:0, `boolv`charv`shortv`intv`longv`doublev`floatv`datev`monthv`timev`minutev`secondv`datetimev`timestampv`nanotimev`nanotimestampv`stringv`datehourv`uuidv`ippaddrv`int128v`blobv`pointv`complexv`decimal32v`decimal64v`decimal128v, [BOOL, CHAR, SHORT, INT, LONG, DOUBLE, FLOAT, DATE, MONTH, TIME, MINUTE, SECOND, DATETIME, TIMESTAMP, NANOTIME, NANOTIMESTAMP,  STRING, DATEHOUR, UUID, IPADDR, INT128, BLOB, POINT, COMPLEX, DECIMAL32(3), DECIMAL64(8), DECIMAL128(10)]) as outputTable;\n";
        conn.run(script);
        String script1 = "class event_all_dateType{\n" +
                "\tboolv :: BOOL\n" +
                "\tcharv :: CHAR\n" +
                "\tshortv :: SHORT\n" +
                "\tintv :: INT\n" +
                "\tlongv :: LONG\n" +
                "\tdoublev :: DOUBLE \n" +
                "\tfloatv :: FLOAT\n" +
                "\tdatev :: DATE\n" +
                "\tmonthv :: MONTH\n" +
                "\ttimev :: TIME\n" +
                "\tminutev :: MINUTE\n" +
                "\tsecondv :: SECOND\n" +
                "\tdatetimev :: DATETIME \n" +
                "\ttimestampv :: TIMESTAMP\n" +
                "\tnanotimev :: NANOTIME\n" +
                "\tnanotimestampv :: NANOTIMESTAMP\n" +
                //"\tsymbolv :: SYMBOL\n" +
                "\tstringv :: STRING\n" +
                "\tdatehourv :: DATEHOUR\n" +
                "\tuuidv :: UUID\n" +
                "\tippaddrv :: IPADDR \n" +
                "\tint128v :: INT128\n" +
                "\tblobv :: BLOB\n" +
                "\tpointv :: POINT\n" +
                "\tcomplexv :: COMPLEX\n" +
                "\tdecimal32v :: DECIMAL32(3)\n" +
                "\tdecimal64v :: DECIMAL64(8)\n" +
                "\tdecimal128v :: DECIMAL128(10) \n" +
                "  def event_all_dateType(bool, char, short, int, long, double, float, date, month, time, minute, second, datetime, timestamp, nanotime, nanotimestamp,  string, datehour, uuid, ippaddr, int128, blob,point, complex, decimal32, decimal64, decimal128){\n" +
                "\tboolv = bool\n" +
                "\tcharv = char\n" +
                "\tshortv = short\n" +
                "\tintv = int\n" +
                "\tlongv = long\n" +
                "\tdoublev = double\n" +
                "\tfloatv = float\n" +
                "\tdatev = date\n" +
                "\tmonthv = month\n" +
                "\ttimev = time\n" +
                "\tminutev = minute\n" +
                "\tsecondv = second\n" +
                "\tdatetimev = datetime\n" +
                "\ttimestampv = timestamp\n" +
                "\tnanotimev = nanotime\n" +
                "\tnanotimestampv = nanotimestamp\n" +
                //"\tsymbolv = symbol\n" +
                "\tstringv = string\n" +
                "\tdatehourv = datehour\n" +
                "\tuuidv = uuid\n" +
                "\tippaddrv = ippaddr\n" +
                "\tint128v = int128\n" +
                "\tblobv = blob\n" +
                "\tpointv = point\n" +
                "\tcomplexv = complex\n" +
                "\tdecimal32v = decimal32\n" +
                "\tdecimal64v = decimal64\n" +
                "\tdecimal128v = decimal128\n" +
                "  \t}\n" +
                "}   \n" +
                "schemaTable = table(array(STRING, 0) as eventType, array(STRING, 0) as eventKeys, array(INT[], ) as type, array(INT[], 0) as form)\n" +
                "eventType = 'event_all_dateType'\n" +
                "eventKeys = 'boolv,charv,shortv,intv,longv,doublev,floatv,datev,monthv,timev,minutev,secondv,datetimev,timestampv,nanotimev,nanotimestampv,stringv,datehourv,uuidv,ippaddrv,int128v,blobv,pointv,complexv,decimal32v,decimal64v,decimal128v';\n" +
                "typeV = [BOOL, CHAR, SHORT, INT, LONG, DOUBLE, FLOAT, DATE,MONTH, TIME, MINUTE, SECOND, DATETIME, TIMESTAMP, NANOTIME, NANOTIMESTAMP, STRING, DATEHOUR, UUID, IPADDR, INT128, BLOB, POINT, COMPLEX, DECIMAL32(3), DECIMAL64(8), DECIMAL128(10)];\n" +
                "formV = [SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR, SCALAR];\n" +
                "insert into schemaTable values([eventType], [eventKeys], [typeV],[formV]);\n" +
                "share streamTable(array(TIMESTAMP, 0) as eventTime, array(STRING, 0) as eventType, array(BLOB, 0) as blobs) as intput;\n" +
                "try{\ndropStreamEngine(`serInput)\n}catch(ex){\n}\n" +
                "inputSerializer = streamEventSerializer(name=`serInput, eventSchema=schemaTable, outputTable=intput, eventTimeField = \"timestampv\");" ;
        conn.run(script1);
        EventSchema scheme = new EventSchema();
        scheme.setEventType("event_all_dateType");
        scheme.setFieldNames(Arrays.asList("boolv", "charv", "shortv", "intv", "longv", "doublev", "floatv", "datev", "monthv", "timev", "minutev", "secondv", "datetimev", "timestampv", "nanotimev", "nanotimestampv", "stringv", "datehourv", "uuidv", "ippaddrv", "int128v", "blobv", "pointv", "complexv", "decimal32v", "decimal64v", "decimal128v"));
        scheme.setFieldTypes(Arrays.asList(DT_BOOL, DT_BYTE, DT_SHORT, DT_INT, DT_LONG, DT_DOUBLE, DT_FLOAT, DT_DATE, DT_MONTH, DT_TIME, DT_MINUTE, DT_SECOND, DT_DATETIME, DT_TIMESTAMP, DT_NANOTIME, DT_NANOTIMESTAMP, DT_STRING, DT_DATEHOUR, DT_UUID, DT_IPADDR, DT_INT128, DT_BLOB, DT_POINT, DT_COMPLEX, DT_DECIMAL32, DT_DECIMAL64, DT_DECIMAL128));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR,  DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR, DF_SCALAR));
        scheme.setFieldExtraParams(Arrays.asList(null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null,  3, 8, 10));

        List<EventSchema> eventSchemas = Collections.singletonList(scheme);
        List<String> eventTimeFields = Collections.singletonList("datetimev");
        List<String> commonFields = new ArrayList<>();

        EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);
        client.subscribe(HOST, PORT, "intput", "test1", handler, -1, true, "admin", "123456");

        Preparedata(100);
        String script2 = "data1=select * from data;\n" +
                "for(i in 0..99){\n" +
                "\tall_data_type1=event_all_dateType(data1.row(i)[`boolv], data1.row(i)[`charv], data1.row(i)[`shortv], data1.row(i)[`intv],data1.row(i)[`longv], data1.row(i)[`doublev], data1.row(i)[`floatv], data1.row(i)[`datev],data1.row(i)[`monthv], data1.row(i)[`timev], data1.row(i)[`minutev], data1.row(i)[`secondv],data1.row(i)[`datetimev], data1.row(i)[`timestampv], data1.row(i)[`nanotimev], data1.row(i)[`nanotimestampv],data1.row(i)[`stringv], data1.row(i)[`datehourv], data1.row(i)[`uuidv], data1.row(i)[`ippaddrv],data1.row(i)[`int128v], blob(data1.row(i)[`blobv]), data1.row(i)[`pointv], data1.row(i)[`complexv], data1.row(i)[`decimal32v], data1.row(i)[`decimal64v], data1.row(i)[`decimal128v])\n" +
                "\tappendEvent(inputSerializer, all_data_type1)\n" +
                "\t}" ;
                conn.run(script2);
        sleep(10000);
        BasicTable bt1 = (BasicTable)conn.run("select * from data;");
        Assert.assertEquals(100,bt1.rows());
        sleep(20000);
        BasicTable bt2 = (BasicTable)conn.run("select * from outputTable;");
        Assert.assertEquals(100,bt2.rows());
        checkData(bt1,bt2);
    }

//    @Test
//    public  void test_EventClient_all_dateType_vector() throws IOException, InterruptedException {
//        Preparedata_array(100,10);
//        String script = "share streamTable(1000000:0, `eventType`event, [STRING,BLOB]) as inputTable;\n"+
//                "colNames=\"col\"+string(1..25);\n" +
//                "colTypes=[BOOL[],CHAR[],SHORT[],INT[],LONG[],DOUBLE[],FLOAT[],DATE[],MONTH[],TIME[],MINUTE[],SECOND[],DATETIME[],TIMESTAMP[],NANOTIME[],NANOTIMESTAMP[], DATEHOUR[],UUID[],IPADDR[],INT128[],POINT[],COMPLEX[],DECIMAL32(2)[],DECIMAL64(7)[],DECIMAL128(10)[]];\n" +
//                "share table(1:0,colNames,colTypes) as outputTable;\n" ;
//        conn.run(script);
//        String script1 ="class event_all_array_dateType{\n" +
//                "\tboolv :: BOOL VECTOR\n" +
//                "\tcharv :: CHAR VECTOR\n" +
//                "\tshortv :: SHORT VECTOR\n" +
//                "\tintv :: INT VECTOR\n" +
//                "\tlongv :: LONG VECTOR\n" +
//                "\tdoublev :: DOUBLE  VECTOR\n" +
//                "\tfloatv :: FLOAT VECTOR\n" +
//                "\tdatev :: DATE VECTOR\n" +
//                "\tmonthv :: MONTH VECTOR\n" +
//                "\ttimev :: TIME VECTOR\n" +
//                "\tminutev :: MINUTE VECTOR\n" +
//                "\tsecondv :: SECOND VECTOR\n" +
//                "\tdatetimev :: DATETIME VECTOR \n" +
//                "\ttimestampv :: TIMESTAMP VECTOR\n" +
//                "\tnanotimev :: NANOTIME VECTOR\n" +
//                "\tnanotimestampv :: NANOTIMESTAMP VECTOR\n" +
//                "\t//stringv :: STRING VECTOR\n" +
//                "\tdatehourv :: DATEHOUR VECTOR\n" +
//                "\tuuidv :: UUID VECTOR\n" +
//                "\tippaddrv :: IPADDR  VECTOR\n" +
//                "\tint128v :: INT128 VECTOR\n" +
//                "\t//blobv :: BLOB VECTOR\n" +
//                "\tpointv :: POINT VECTOR\n" +
//                "\tcomplexv :: COMPLEX VECTOR\n" +
//                "\tdecimal32v :: DECIMAL32(3)  VECTOR\n" +
//                "\tdecimal64v :: DECIMAL64(8) VECTOR\n" +
//                "\tdecimal128v :: DECIMAL128(10) VECTOR \n" +
//                "  def event_all_array_dateType(bool, char, short, int, long, double, float, date, month, time, minute, second, datetime, timestamp, nanotime, nanotimestamp, datehour, uuid, ippaddr, int128,point, complex, decimal32, decimal64, decimal128){\n" +
//                "\tboolv = bool\n" +
//                "\tcharv = char\n" +
//                "\tshortv = short\n" +
//                "\tintv = int\n" +
//                "\tlongv = long\n" +
//                "\tdoublev = double\n" +
//                "\tfloatv = float\n" +
//                "\tdatev = date\n" +
//                "\tmonthv = month\n" +
//                "\ttimev = time\n" +
//                "\tminutev = minute\n" +
//                "\tsecondv = second\n" +
//                "\tdatetimev = datetime\n" +
//                "\ttimestampv = timestamp\n" +
//                "\tnanotimev = nanotime\n" +
//                "\tnanotimestampv = nanotimestamp\n" +
//                "\t//stringv = string\n" +
//                "\tdatehourv = datehour\n" +
//                "\tuuidv = uuid\n" +
//                "\tippaddrv = ippaddr\n" +
//                "\tint128v = int128\n" +
//                "\t//blobv = blob\n" +
//                "\tpointv = point\n" +
//                "\tcomplexv = complex\n" +
//                "\tdecimal32v = decimal32\n" +
//                "\tdecimal64v = decimal64\n" +
//                "\tdecimal128v = decimal128\n" +
//                "  \t}\n" +
//                "}   \n" +
//                "schemaTable = table(array(STRING, 0) as eventType, array(STRING, 0) as eventKeys, array(INT[], ) as type, array(INT[], 0) as form)\n" +
//                "eventType = 'event_all_dateType'\n" +
//                "eventKeys = 'boolv,charv,shortv,intv,longv,doublev,floatv,datev,monthv,timev,minutev,secondv,datetimev,timestampv,nanotimev,nanotimestampv,datehourv,uuidv,ippaddrv,int128v,pointv,complexv,decimal32v,decimal64v,decimal128v';\n" +
//                "typeV = [BOOL[], CHAR[], SHORT[], INT[], LONG[], DOUBLE[], FLOAT[], DATE[],MONTH[], TIME[], MINUTE[], SECOND[], DATETIME[], TIMESTAMP[], NANOTIME[], NANOTIMESTAMP[], DATEHOUR[], UUID[], IPADDR[], INT128[], POINT[], COMPLEX[], DECIMAL32(3)[], DECIMAL64(8)[], DECIMAL128(10)[]];\n" +
//                "formV = [VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR];\n" +
//                "insert into schemaTable values([eventType], [eventKeys], [typeV],[formV]);\n" +
//                "share streamTable( array(STRING, 0) as eventType, array(BLOB, 0) as blobs) as intput1;\n" +
//                "try{\ndropStreamEngine(`serInput)\n}catch(ex){\n}\n" +
//                "inputSerializer = streamEventSerializer(name=`serInput, eventSchema=schemaTable, outputTable=intput1);";
//        conn.run(script1);
//        EventSchema scheme = new EventSchema();
//        scheme.setEventType("event_all_array_dateType");
//        scheme.setFieldNames(Arrays.asList("boolv", "charv", "shortv", "intv", "longv", "doublev", "floatv", "datev", "monthv", "timev", "minutev", "secondv", "datetimev", "timestampv", "nanotimev", "nanotimestampv",  "datehourv", "uuidv", "ippaddrv", "int128v", "pointv", "complexv", "decimal32v", "decimal64v", "decimal128v"));
//        scheme.setFieldTypes(Arrays.asList(DT_BOOL, DT_BYTE, DT_SHORT, DT_INT, DT_LONG, DT_DOUBLE, DT_FLOAT, DT_DATE,DT_MONTH, DT_TIME, DT_MINUTE, DT_SECOND, DT_DATETIME, DT_TIMESTAMP, DT_NANOTIME, DT_NANOTIMESTAMP, DT_DATEHOUR, DT_UUID, DT_IPADDR, DT_INT128, DT_POINT, DT_COMPLEX, DT_DECIMAL32, DT_DECIMAL64, DT_DECIMAL128));
//        scheme.setFieldForms(Arrays.asList( DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR));
//        List<EventSchema> eventSchemas = Collections.singletonList(scheme);
//        List<String> eventTimeFields = new ArrayList<>();
//        List<String> commonFields = new ArrayList<>();
//        EventSender sender = EventSender.createEventSender(eventSchemas, eventTimeFields, commonFields);
//        sender.connect(conn,"inputTable");
//
//        EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);
//        client.subscribe(HOST, PORT, "intput1", "test1", handler, -1, true, "admin", "123456");
//
//        Preparedata_array(100,10);
//        BasicTable bt = (BasicTable)conn.run("select * from data");
//        String script2 = "data1=select * from data;\n" +
//                "for(i in 0..9){\n" +
//                "\tevent_all_array_dateType1=event_all_array_dateType(data1.row(i)[`cbool], data1.row(i)[`cchar], data1.row(i)[`cshort], data1.row(i)[`cint],data1.row(i)[`clong], data1.row(i)[`cdouble], data1.row(i)[`cfloat], data1.row(i)[`cdate], data1.row(i)[`cmonth], data1.row(i)[`ctime], data1.row(i)[`cminute], data1.row(i)[`csecond], data1.row(i)[`cdatetime], data1.row(i)[`ctimestamp], data1.row(i)[`cnanotime], data1.row(i)[`cnanotimestamp], data1.row(i)[`cdatehour], data1.row(i)[`cuuid], data1.row(i)[`cipaddr], data1.row(i)[`cint128],data1.row(i)[`cpoint], data1.row(i)[`ccomplex], data1.row(i)[`cdecimal32], data1.row(i)[`cdecimal64], data1.row(i)[`cdecimal128])\n" +
//                "\tappendEvent(inputSerializer, event_all_array_dateType1)\n" +
//                "\t}" ;
//        conn.run(script2);
//        Thread.sleep(10000);
//        for(int i=0;i<bt.rows();i++){
//            List<Entity> attributes = new ArrayList<>();
//            for(int j=0;j<bt.columns();j++){
//                Entity pt = bt.getColumn(j).get(i);
//                System.out.println(pt.getDataType());
//                System.out.println(i + "行， " + j + "列：" + pt.getString());
//                attributes.add(pt);
//            }
//            sender.sendEvent("event_all_array_dateType",attributes);
//        }
//        Thread.sleep(1000);
//        BasicTable bt1 = (BasicTable)conn.run("select * from inputTable;");
//        Assert.assertEquals(10,bt1.rows());
//        BasicTable bt2 = (BasicTable)conn.run("select * from intput;");
//        Assert.assertEquals(10,bt2.rows());
//        checkData(bt,bt2);
//        Thread.sleep(10000);
//        BasicTable bt3 = (BasicTable)conn.run("select * from outputTable;");
//        Assert.assertEquals(10,bt3.rows());
//        checkData(bt,bt3);
//    }
    @Test
    public  void test_EventClient_all_dateType_vector_no_decimal() throws IOException, InterruptedException {
        String script = "share streamTable(1000000:0, `eventType`event, [STRING,BLOB]) as inputTable;\n"+
                "colNames=\"col\"+string(1..22);\n" +
                "colTypes=[BOOL[],CHAR[],SHORT[],INT[],LONG[],DOUBLE[],FLOAT[],DATE[],MONTH[],TIME[],MINUTE[],SECOND[],DATETIME[],TIMESTAMP[],NANOTIME[],NANOTIMESTAMP[], DATEHOUR[],UUID[],IPADDR[],INT128[],POINT[],COMPLEX[]];\n" +
                "share table(1:0,colNames,colTypes) as outputTable;\n" ;
        conn.run(script);
        String script1 ="class event_all_array_dateType{\n" +
                "\tboolv :: BOOL VECTOR\n" +
                "\tcharv :: CHAR VECTOR\n" +
                "\tshortv :: SHORT VECTOR\n" +
                "\tintv :: INT VECTOR\n" +
                "\tlongv :: LONG VECTOR\n" +
                "\tdoublev :: DOUBLE  VECTOR\n" +
                "\tfloatv :: FLOAT VECTOR\n" +
                "\tdatev :: DATE VECTOR\n" +
                "\tmonthv :: MONTH VECTOR\n" +
                "\ttimev :: TIME VECTOR\n" +
                "\tminutev :: MINUTE VECTOR\n" +
                "\tsecondv :: SECOND VECTOR\n" +
                "\tdatetimev :: DATETIME VECTOR \n" +
                "\ttimestampv :: TIMESTAMP VECTOR\n" +
                "\tnanotimev :: NANOTIME VECTOR\n" +
                "\tnanotimestampv :: NANOTIMESTAMP VECTOR\n" +
                "\t//stringv :: STRING VECTOR\n" +
                "\tdatehourv :: DATEHOUR VECTOR\n" +
                "\tuuidv :: UUID VECTOR\n" +
                "\tippaddrv :: IPADDR  VECTOR\n" +
                "\tint128v :: INT128 VECTOR\n" +
                "\t//blobv :: BLOB VECTOR\n" +
                "\tpointv :: POINT VECTOR\n" +
                "\tcomplexv :: COMPLEX VECTOR\n" +
                "  def event_all_array_dateType(bool, char, short, int, long, double, float, date, month, time, minute, second, datetime, timestamp, nanotime, nanotimestamp, datehour, uuid, ippaddr, int128,point, complex){\n" +
                "\tboolv = bool\n" +
                "\tcharv = char\n" +
                "\tshortv = short\n" +
                "\tintv = int\n" +
                "\tlongv = long\n" +
                "\tdoublev = double\n" +
                "\tfloatv = float\n" +
                "\tdatev = date\n" +
                "\tmonthv = month\n" +
                "\ttimev = time\n" +
                "\tminutev = minute\n" +
                "\tsecondv = second\n" +
                "\tdatetimev = datetime\n" +
                "\ttimestampv = timestamp\n" +
                "\tnanotimev = nanotime\n" +
                "\tnanotimestampv = nanotimestamp\n" +
                "\t//stringv = string\n" +
                "\tdatehourv = datehour\n" +
                "\tuuidv = uuid\n" +
                "\tippaddrv = ippaddr\n" +
                "\tint128v = int128\n" +
                "\t//blobv = blob\n" +
                "\tpointv = point\n" +
                "\tcomplexv = complex\n" +
                "  \t}\n" +
                "}   \n" +
                "schemaTable = table(array(STRING, 0) as eventType, array(STRING, 0) as eventField, array(STRING, 0) as fieldType, array(INT[], ) as fieldTypeId, array(INT[], 0) as fieldFormId)\n" +
                "eventType = 'event_all_array_dateType'\n" +
                "eventField = 'boolv,charv,shortv,intv,longv,doublev,floatv,datev,monthv,timev,minutev,secondv,datetimev,timestampv,nanotimev,nanotimestampv,datehourv,uuidv,ippaddrv,int128v,pointv,complexv';\n" +
                "fieldType = 'BOOL,CHAR,SHORT,INT,LONG,DOUBLE,FLOAT,DATE,MONTH,TIME, MINUTE,SECOND,DATETIME,TIMESTAMP,NANOTIME,NANOTIMESTAMP,DATEHOUR,UUID,IPADDR,INT128,POINT,COMPLEX'\n" +
                "fieldTypeId = [BOOL, CHAR, SHORT, INT, LONG, DOUBLE, FLOAT, DATE,MONTH, TIME, MINUTE, SECOND, DATETIME, TIMESTAMP, NANOTIME, NANOTIMESTAMP, DATEHOUR, UUID, IPADDR, INT128, POINT, COMPLEX];\n" +
                "fieldFormId = [VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR, VECTOR];\n" +
                "insert into schemaTable values([eventType], [eventField], [fieldType], [fieldTypeId], [fieldFormId]);\n" +
                "share streamTable( array(STRING, 0) as eventType, array(BLOB, 0) as blobs) as intput1;\n" +
                "try{\ndropStreamEngine(`serInput)\n}catch(ex){\n}\n" +
                "inputSerializer = streamEventSerializer(name=`serInput, eventSchema=schemaTable, outputTable=intput1);";
        conn.run(script1);
        EventSchema scheme = new EventSchema();
        scheme.setEventType("event_all_array_dateType");
        scheme.setFieldNames(Arrays.asList("boolv", "charv", "shortv", "intv", "longv", "doublev", "floatv", "datev", "monthv", "timev", "minutev", "secondv", "datetimev", "timestampv", "nanotimev", "nanotimestampv",  "datehourv", "uuidv", "ippaddrv", "int128v", "pointv", "complexv"));
        scheme.setFieldTypes(Arrays.asList(DT_BOOL, DT_BYTE, DT_SHORT, DT_INT, DT_LONG, DT_DOUBLE, DT_FLOAT, DT_DATE,DT_MONTH, DT_TIME, DT_MINUTE, DT_SECOND, DT_DATETIME, DT_TIMESTAMP, DT_NANOTIME, DT_NANOTIMESTAMP, DT_DATEHOUR, DT_UUID, DT_IPADDR, DT_INT128, DT_POINT, DT_COMPLEX));
        scheme.setFieldForms(Arrays.asList( DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR));
        List<EventSchema> eventSchemes = Collections.singletonList(scheme);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();
        EventSender sender = new EventSender(conn, "inputTable", eventSchemes, eventTimeFields, commonFields);

        EventClient client = new EventClient(eventSchemes, eventTimeFields, commonFields);
        client.subscribe(HOST, PORT, "intput1", "test1", handler_array_no_decimal, -1, true, "admin", "123456");

        Preparedata_array_1(100,10);
        BasicTable bt = (BasicTable)conn.run("select * from data");
        String script2 = "data1=select * from data;\n" +
                "for(i in 0..9){\n" +
                "\tevent_all_array_dateType1=event_all_array_dateType(data1.row(i)[`cbool], data1.row(i)[`cchar], data1.row(i)[`cshort], data1.row(i)[`cint],data1.row(i)[`clong], data1.row(i)[`cdouble], data1.row(i)[`cfloat], data1.row(i)[`cdate], data1.row(i)[`cmonth], data1.row(i)[`ctime], data1.row(i)[`cminute], data1.row(i)[`csecond], data1.row(i)[`cdatetime], data1.row(i)[`ctimestamp], data1.row(i)[`cnanotime], data1.row(i)[`cnanotimestamp], data1.row(i)[`cdatehour], data1.row(i)[`cuuid], data1.row(i)[`cipaddr], data1.row(i)[`cint128],data1.row(i)[`cpoint], data1.row(i)[`ccomplex])\n" +
                "\tappendEvent(inputSerializer, event_all_array_dateType1)\n" +
                "\t}" ;
        conn.run(script2);
        sleep(5000);
        for(int i=0;i<bt.rows();i++){
            List<Entity> attributes = new ArrayList<>();
            for(int j=0;j<bt.columns();j++){
                Entity pt = bt.getColumn(j).get(i);
                //System.out.println(pt.getDataType());
                //System.out.println(i + "行， " + j + "列：" + pt.getString());
                attributes.add(pt);
            }
            sender.sendEvent("event_all_array_dateType",attributes);
        }
        sleep(1000);
        BasicTable bt1 = (BasicTable)conn.run("select * from inputTable;");
        Assert.assertEquals(10,bt1.rows());
        BasicTable bt2 = (BasicTable)conn.run("select * from intput1;");
        Assert.assertEquals(10,bt2.rows());
        checkData(bt1,bt2);
        sleep(10000);
        BasicTable bt3 = (BasicTable)conn.run("select * from outputTable;");
        Assert.assertEquals(10,bt3.rows());
        checkData(bt,bt3);
    }

    @Test
    public  void test_EventClient_all_dateType_vector_decimal() throws IOException, InterruptedException {
        conn1 = new DBConnection();
        conn1.connect(HOST,PORT,"admin","123456");
        String script = "share streamTable(1000000:0, `eventType`event, [STRING,BLOB]) as inputTable;\n"+
                "colNames=\"col\"+string(1..3);\n" +
                "colTypes=[DECIMAL32(2)[],DECIMAL64(7)[],DECIMAL128(19)[]];\n" +
                "share table(1:0,colNames,colTypes) as outputTable;\n" ;
        conn.run(script);
        String script1 ="class event_all_array_dateType{\n" +
                "\tdecimal32v :: DECIMAL32(2)  VECTOR\n" +
                "\tdecimal64v :: DECIMAL64(7) VECTOR\n" +
                "\tdecimal128v :: DECIMAL128(19) VECTOR \n" +
                "  def event_all_array_dateType(decimal32, decimal64, decimal128){\n" +
                "\tdecimal32v = decimal32\n" +
                "\tdecimal64v = decimal64\n" +
                "\tdecimal128v = decimal128\n" +
                "  \t}\n" +
                "}   \n" +
                "schemaTable = table(array(STRING, 0) as eventType, array(STRING, 0) as eventField, array(STRING, 0) as fieldType, array(INT[], ) as fieldTypeId, array(INT[], 0) as fieldFormId)\n" +
                "eventType = 'event_all_array_dateType'\n" +
                "eventField = 'decimal32v,decimal64v,decimal128v';\n" +
                "fieldType = 'DECIMAL32(2),DECIMAL64(7),DECIMAL128(19)';\n" +
                "fieldTypeId = [ DECIMAL32(2), DECIMAL64(7), DECIMAL128(19)];\n" +
                "fieldFormId = [ VECTOR, VECTOR, VECTOR];\n" +
                "insert into schemaTable values([eventType], [eventField], [fieldType], [fieldTypeId], [fieldFormId]);\n" +
                "share streamTable( array(STRING, 0) as eventType, array(BLOB, 0) as blobs) as intput1;\n" +
                "try{\ndropStreamEngine(`serInput)\n}catch(ex){\n}\n" +
                "inputSerializer = streamEventSerializer(name=`serInput, eventSchema=schemaTable, outputTable=intput1);";
        conn.run(script1);
        EventSchema scheme = new EventSchema();
        scheme.setEventType("event_all_array_dateType");
        scheme.setFieldNames(Arrays.asList("decimal32v", "decimal64v", "decimal128v"));
        scheme.setFieldTypes(Arrays.asList( DT_DECIMAL32, DT_DECIMAL64, DT_DECIMAL128));
        scheme.setFieldForms(Arrays.asList(  DF_VECTOR, DF_VECTOR, DF_VECTOR));
        scheme.setFieldExtraParams(Arrays.asList( 2, 7, 19));

        List<EventSchema> eventSchemes = Collections.singletonList(scheme);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();
        EventSender sender = new EventSender(conn, "inputTable", eventSchemes, eventTimeFields, commonFields);

        EventClient client = new EventClient(eventSchemes, eventTimeFields, commonFields);
        client.subscribe(HOST, PORT, "intput1", "test1", handler_array_decimal, -1, true, "admin", "123456");

        Preparedata_array_decimal(100,10);
        BasicTable bt = (BasicTable)conn.run("select * from data");
        String script2 = "data1=select * from data;\n" +
                "for(i in 0..9){\n" +
                "\tevent_all_array_dateType1=event_all_array_dateType( data1.row(i)[`cdecimal32], data1.row(i)[`cdecimal64], data1.row(i)[`cdecimal128])\n" +
                "\tappendEvent(inputSerializer, event_all_array_dateType1)\n" +
                "\t}" ;
        conn.run(script2);
        sleep(5000);
        for(int i=0;i<bt.rows();i++){
            List<Entity> attributes = new ArrayList<>();
            for(int j=0;j<bt.columns();j++){
                Entity pt = bt.getColumn(j).get(i);
//                System.out.println(pt.getDataType());
//                System.out.println(i + "行， " + j + "列：" + pt.getString());
                attributes.add(pt);
            }
            sender.sendEvent("event_all_array_dateType",attributes);
        }
        sleep(1000);
        BasicTable bt1 = (BasicTable)conn.run("select * from inputTable;");
        Assert.assertEquals(10,bt1.rows());
        BasicTable bt2 = (BasicTable)conn.run("select * from intput1;");
        Assert.assertEquals(10,bt2.rows());
        checkData(bt1,bt2);
        sleep(4000);
        BasicTable bt3 = (BasicTable)conn.run("select * from outputTable;");
        Assert.assertEquals(10,bt3.rows());
       // System.out.println(bt3.getColumn(2).getString());
        checkData(bt,bt3);
    }

    //@Test//not support
    public  void test_EventClient_ANY() throws IOException, InterruptedException {
        EventSchema scheme = new EventSchema();
        scheme.setEventType("event_any");
        scheme.setFieldNames(Arrays.asList( "any1", "any2", "any3" ));
        scheme.setFieldTypes(Arrays.asList( DT_ANY, DT_ANY, DT_ANY));
        scheme.setFieldForms(Arrays.asList(  DF_VECTOR, DF_VECTOR, DF_VECTOR));
        scheme.setFieldExtraParams(Arrays.asList( null, null, null));
        List<EventSchema> eventSchemas = Collections.singletonList(scheme);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();
        String script = "share streamTable(1000000:0, `eventType`event, [STRING,BLOB]) as inputTable;\n" +
                "share table(1:0,`any1`any2`any3,[ANY,ANY,ANY]) as outputTable;\n" +
                "n=100;\n" +
                "num=3;\n" +
                "intv = int(rand(rand(-100..100, 1000) join take(int(), 4), n));\n" +
                "any1 = cut(take([true, false, NULL], n*num), num);\n" +
                "any2 = cut(take(char(-100..100 join NULL), n*num), num);\n" +
                "any3 = cut(take(short(-100..100 join NULL), n*num), num);\n" +
                "share  table(intv, any1, any2, any3) as data;";
        conn.run(script);
        String script1 ="class event_any{\n" +
                "\tany1 :: ANY \n" +
                "\tany2 :: ANY \n" +
                "\tany3 :: ANY \n" +
                "  def event_any(any1V,any2V,any3V){\n" +
                "\tany1 = any1V\n" +
                "\tany2 = any2V\n" +
                "\tany3 = any3V\n" +
                "  \t}\n" +
                "}   \n" +
                "schemaTable = table(array(STRING, 0) as eventType, array(STRING, 0) as eventKeys, array(INT[],0 ) as type, array(INT[], 0) as form)\n" +
                "eventType = 'event_any'\n" +
                "eventKeys = 'any1, any2, any3';\n" +
                "typeV = [ANY, ANY, ANY];\n" +
                "formV = [SCALAR, SCALAR, SCALAR];\n" +
                "insert into schemaTable values([eventType], [eventKeys], [typeV], [formV]);\n" +
                "share streamTable( array(STRING, 0) as eventType, array(BLOB, 0) as blobs) as intput1;\n" +
                "try{\ndropStreamEngine(`serInput)\n}catch(ex){\n}\n" +
                "inputSerializer = streamEventSerializer(name=`serInput, eventSchema=schemaTable, outputTable=intput1);";
        conn.run(script1);
        EventSender sender = new EventSender(conn, "inputTable",eventSchemas, eventTimeFields, commonFields);
        EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);
        //需要新写一个handler
        client.subscribe(HOST, PORT, "intput1", "test1", handler, -1, true, "admin", "123456");

        BasicTable bt = (BasicTable)conn.run("select * from data");
        String script2 = "data1=select * from data;\n" +
                "for(i in 0..99){\n" +
                "    any1v=array(ANY,0).append!(data1.row(i)[`any1])\n" +
                "    any2v=array(ANY,0).append!(data1.row(i)[`any2])\n" +
                "    any3v=array(ANY,0).append!(data1.row(i)[`any3])\n" +
                "    event_any1=event_any( any1v, any2v, any3v)\n" +
                "    appendEvent(inputSerializer, event_any1)\n" +
                "\t}" ;
        conn.run(script2);
        sleep(2000);
        BasicTable bt1 = (BasicTable)conn.run("select any1,any2,any3 from data;");
        Assert.assertEquals(100,bt1.rows());
        BasicTable bt2 = (BasicTable)conn.run("select * from outputTable;");
        Assert.assertEquals(100,bt2.rows());
        checkData(bt1,bt2);
        client.unsubscribe(HOST, PORT, "inputTable", "test1");
    }
    @Test
    public  void test_EventClient_reconnect() throws IOException, InterruptedException {
        String script = "share streamTable(1:0, `timestamp`time`commonKey, [TIMESTAMP,TIME,TIMESTAMP]) as outputTable;\n"+
                "share streamTable(1:0, `string`timestamp`commonKey, [STRING,TIMESTAMP,TIMESTAMP]) as outputTable1;\n"+
                "class MarketData{\n"+
                "timestamp :: TIMESTAMP\n"+
                "time :: TIME\n"+
                "def MarketData(t,t1){\n"+
                "timestamp = t\n"+
                "time = t1\n"+
                "}\n"+
                "}\n"+
                "class MarketData1{\n"+
                "string :: STRING\n"+
                "timestamp :: TIMESTAMP\n"+
                "def MarketData1(s,t){\n"+
                "string = s\n"+
                "timestamp = t\n"+
                "}\n"+
                "}\n"+
                "share streamTable(array(TIMESTAMP, 0) as timestamp, array(STRING, 0) as eventType, array(BLOB, 0) as blobs,array(TIMESTAMP, 0) as commonKey) as intput\n"+
                "schema = table(1:0, `eventType`eventKeys`eventValuesTypeString`eventValueTypeID`eventValuesFormID, [STRING, STRING, STRING, INT[], INT[]])\n"+
                "insert into schema values(\"MarketData\", \"timestamp,time\", \"TIMESTAMP,TIME\", [12 8], [0 0])\n"+
                "insert into schema values(\"MarketData1\", \"string,timestamp\", \"STRING,TIMESTAMP\", [18 12], [0 0])\n"+
                "inputSerializer = streamEventSerializer(name=`serInput, eventSchema=schema, outputTable=intput, eventTimeField = \"timestamp\", commonField = \"timestamp\")\n";
        conn.run(script);

        EventSchema scheme = new EventSchema();
        scheme.setEventType("MarketData");
        scheme.setFieldNames(Arrays.asList("timestamp", "time"));
        scheme.setFieldTypes(Arrays.asList( DT_TIMESTAMP,DT_TIME));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        EventSchema scheme1 = new EventSchema();
        scheme1.setEventType("MarketData1");
        scheme1.setFieldNames(Arrays.asList("string", "timestamp"));
        scheme1.setFieldTypes(Arrays.asList(DT_STRING, DT_TIMESTAMP));
        scheme1.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        List<EventSchema> eventSchemas = new ArrayList<>();
        eventSchemas.add(scheme);
        eventSchemas.add(scheme1);
        List<String> eventTimeFields = Arrays.asList(new String[]{"time", "timestamp"});
        List<String> commonFields = Arrays.asList(new String[]{"timestamp"});
        EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        client.subscribe(HOST, PORT, "intput", "test1", handler1, -1, true, "admin", "123456");
        conn.run("marketData1 = MarketData(now(),time(1));\n marketData2 = MarketData1(\"tesrtttt\",now());\n appendEvent(inputSerializer, [marketData1,marketData2])");
        sleep(1000);
        BasicTable re = (BasicTable)conn.run("select * from outputTable");
        BasicTable re1 = (BasicTable)conn.run("select * from outputTable1");
        BasicTable re2 = (BasicTable)conn.run("select timestamp from intput");

        Assert.assertEquals(1,re.rows());
        Assert.assertEquals(1,re1.rows());
        Assert.assertEquals(re2.getColumn(0).get(0).getString(),re.getColumn(0).get(0).getString());
        Assert.assertEquals("00:00:00.001",re.getColumn(1).get(0).getString());
        Assert.assertEquals("tesrtttt",re1.getColumn(0).get(0).getString());
        Assert.assertEquals(re2.getColumn(0).get(0).getString(),re1.getColumn(1).get(0).getString());
        client.unsubscribe(HOST, PORT, "intput", "test1");
    }

    public static  EventMessageHandler handler_BondDepth = new EventMessageHandler() {
        @Override
        public void doEvent(String eventType, List<Entity> attributes) {

            System.out.println("eventType------------: " + eventType);
            for (int i=0;i<attributes.size();i++){
                System.out.println(attributes.get(i).getString());
            }
            try {
                BasicStringVector col1 = new BasicStringVector(0);
                col1.Append((Scalar)attributes.get(0));
                BasicArrayVector col2 = new BasicArrayVector(Entity.DATA_TYPE.DT_DOUBLE_ARRAY,0);
                col2.Append((Vector)attributes.get(1));
                BasicArrayVector col3 = new BasicArrayVector(Entity.DATA_TYPE.DT_DOUBLE_ARRAY,0);
                col3.Append((Vector)attributes.get(2));
                List<String> colNames = new ArrayList<String>();
                colNames.add("col1");
                colNames.add("col2");
                colNames.add("col3");
                List<Vector> cols = new ArrayList<Vector>(){};
                cols.add(col1);
                cols.add(col2);
                cols.add(col3);
                BasicTable bt = new BasicTable(colNames, cols);
                conn1.run("tableInsert{outputTable}",  Arrays.asList(bt));
            } catch (IOException e) {
                throw new RuntimeException(e);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    };
    @Test
    public  void test_EventClient_Double_vector() throws IOException, InterruptedException {
        conn1 = new DBConnection();
        conn1.connect(HOST, PORT, "admin", "123456");
        String script = "share streamTable(1000000:0, `eventType`event, [STRING,BLOB]) as inputTable;\n" +
                "share table(1:0,[\"stringv\",\"doublev\",\"double1v\"],[STRING, DOUBLE[],DOUBLE[]]) as outputTable;\n" ;
        conn.run(script);
        String script1 ="class StockTick{\n" +
                "    name :: STRING \n" +
                "    price :: FLOAT \n" +
                "    def StockTick(name_, price_){\n" +
                "        name = name_\n" +
                "        price = price_\n" +
                "    }\n" +
                "}\n" +
                "\n" +
                "class BondDepth{\n" +
                "    contract :: STRING \n" +
                "    bidYields :: DOUBLE VECTOR \n" +
                "    ofrYields :: DOUBLE VECTOR \n" +
                "\n" +
                "    def BondDepth(contract_, bidYields_, ofrYields_){\n" +
                "        contract = contract_\n" +
                "        bidYields = bidYields_\n" +
                "        ofrYields = ofrYields_\n" +
                "    }\n" +
                "}\n" +
                "\n" +
                "class SimpleShareSearch:CEPMonitor {\n" +
                "        //保存最新的 StockTick 事件\n" +
                "        newTick :: StockTick \n" +
                "        def SimpleShareSearch(){\n" +
                "                newTick = StockTick(\"init\", 0.0)\n" +
                "        }\n" +
                "        def processTick(stockTickEvent)\n" +
                "        \n" +
                "        def onload() {\n" +
                "                addEventListener(handler=processTick, eventType=\"BondDepth\", times=\"all\")\n" +
                "        } \n" +
                "        def processTick(BondDepth) { \n" +
                "                str = \"+++++++++++++++++++++++ BondDepth event received\" + now(true)$STRING\n" +
                "                writeLog(str)\n" +
                "        }\n" +
                "}\n" +
                "\n" +
                " try {unsubscribeTable(tableName=\"testInput\", actionName=\"test1235\")} catch(ex) {}\n" +
                "go\n" +
                " try {undef(`testInput,SHARED)} catch(ex) {}\n" +
                "share(streamTable(array(STRING, 0) as eventType, array(BLOB, 0) as eventBody), `testInput)\n" +
                "go\n" +
                "\n" +
                "try {dropStreamEngine(`simpleMonitor)} catch(ex) {}\n" +
                "createCEPEngine(name=\"simpleMonitor\", monitors=<SimpleShareSearch()>, dummyTable=testInput, eventSchema=[StockTick,BondDepth])\n" +
                "\n" +
                "subscribeTable(tableName=\"testInput\", actionName=\"test1235\", handler=getStreamEngine(`simpleMonitor), msgAsTable=true)\n" +
                "go\n" +
                "eventSchema =  getCEPEngineStat(engine=\"simpleMonitor\").eventSchema\n" +
                "try {dropStreamEngine(`testSerializer)} catch(ex) {}\n" +
                "ses = streamEventSerializer(name=\"testSerializer\", eventSchema=eventSchema, outputTable=testInput)\n" +
                "\n" +
                "depth = BondDepth(\"test2\", [1.0, 1.1], [1.0, 1.1])\n" +
                "ses.appendEvent(depth)";
        conn.run(script1);
        EventSchema scheme = new EventSchema();
        scheme.setEventType("BondDepth");
        scheme.setFieldNames(Arrays.asList("contract", "bidYields", "ofrYields"));
        scheme.setFieldTypes(Arrays.asList( DT_STRING, DT_DOUBLE, DT_DOUBLE));
        scheme.setFieldForms(Arrays.asList(  DF_SCALAR, DF_VECTOR, DF_VECTOR));
        scheme.setFieldExtraParams(Arrays.asList( 0, 0, 0));

        List<EventSchema> eventSchemes = Collections.singletonList(scheme);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();
        EventSender sender = new EventSender(conn, "inputTable", eventSchemes, eventTimeFields, commonFields);
        EventClient client = new EventClient(eventSchemes, eventTimeFields, commonFields);
        client.subscribe(HOST, PORT, "inputTable", "test1111", handler_BondDepth, -1, true, "admin", "123456");
        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicString("test2"));
        attributes.add(new BasicDoubleVector(new double[]{1.0, 1.1}));
        attributes.add(new BasicDoubleVector(new double[]{1.0, 1.1}));
        sender.sendEvent("BondDepth", attributes);
        BasicTable bt1 = (BasicTable)conn.run("select * from inputTable;");
        Assert.assertEquals(1,bt1.rows());
        BasicTable bt2 = (BasicTable)conn.run("select * from testInput;");
        Assert.assertEquals(1,bt2.rows());
        checkData(bt1,bt2);
        sleep(1000);
        BasicTable bt3 = (BasicTable)conn.run("select * from outputTable;");
        System.out.println(bt3.getString());
        Assert.assertEquals("stringv doublev double1v\n" +
                "------- ------- --------\n" +
                "test2   [1,1.1] [1,1.1] \n", bt3.getString());
    }

    @Test//客户真实场景
    public  void test_EventClient_Double_vector_1() throws IOException, InterruptedException {
        conn1 = new DBConnection();
        conn1.connect(HOST, PORT, "admin", "123456");
        String script = "share streamTable(1000000:0, `eventType`event, [STRING,BLOB]) as inputTable;\n" +
                "share table(1:0,[\"stringv\",\"doublev\",\"double1v\"],[STRING, DOUBLE[],DOUBLE[]]) as outputTable;\n" ;
        conn.run(script);
        String script1 ="class StockTick{\n" +
                "    name :: STRING \n" +
                "    price :: FLOAT \n" +
                "    def StockTick(name_, price_){\n" +
                "        name = name_\n" +
                "        price = price_\n" +
                "    }\n" +
                "}\n" +
                "\n" +
                "class BondDepth{\n" +
                "    contract :: STRING \n" +
                "    bidYields :: DOUBLE VECTOR \n" +
                "    ofrYields :: DOUBLE VECTOR \n" +
                "    bidouantities :: INT VECTOR \n" +
                "    ofrouantities :: INT VECTOR \n" +
                "\n" +
                "    def BondDepth(contract_, bidYields_, ofrYields_,bidouantities_,ofrouantities_){\n" +
                "        contract = contract_\n" +
                "        bidYields = bidYields_\n" +
                "        ofrYields = ofrYields_\n" +
                "        bidouantities = bidouantities_\n" +
                "        ofrouantities = ofrouantities_\n" +
                "    }\n" +
                "}\n" +
                "\n" +
                "class SimpleShareSearch:CEPMonitor {\n" +
                "        //保存最新的 StockTick 事件\n" +
                "        newTick :: StockTick \n" +
                "        def SimpleShareSearch(){\n" +
                "                newTick = StockTick(\"init\", 0.0)\n" +
                "        }\n" +
                "        def processTick(stockTickEvent)\n" +
                "        \n" +
                "        def onload() {\n" +
                "                addEventListener(handler=processTick, eventType=\"BondDepth\", times=\"all\")\n" +
                "        } \n" +
                "        def processTick(BondDepth) { \n" +
                "                str = \"+++++++++++++++++++++++ BondDepth event received\" + now(true)$STRING\n" +
                "                writeLog(str)\n" +
                "        }\n" +
                "}\n" +
                "\n" +
                " try {unsubscribeTable(tableName=\"testInput\", actionName=\"test1235\")} catch(ex) {}\n" +
                "go\n" +
                " try {undef(`testInput,SHARED)} catch(ex) {}\n" +
                "share(streamTable(array(STRING, 0) as eventType, array(BLOB, 0) as eventBody), `testInput)\n" +
                "go\n" +
                "\n" +
                "try {dropStreamEngine(`simpleMonitor)} catch(ex) {}\n" +
                "createCEPEngine(name=\"simpleMonitor\", monitors=<SimpleShareSearch()>, dummyTable=testInput, eventSchema=[StockTick,BondDepth])\n" +
                "\n" +
                "subscribeTable(tableName=\"testInput\", actionName=\"test1235\", handler=getStreamEngine(`simpleMonitor), msgAsTable=true)\n" +
                "go\n" +
                "eventSchema =  getCEPEngineStat(engine=\"simpleMonitor\").eventSchema\n" +
                "try {dropStreamEngine(`testSerializer)} catch(ex) {}\n" +
                "ses = streamEventSerializer(name=\"testSerializer\", eventSchema=eventSchema, outputTable=testInput)\n" +
                "\n" +
                "depth = BondDepth(\"test2.11TB\", [3.01], [3.0], [10000000], [10000000])\n" +
                "ses.appendEvent(depth)";
        conn.run(script1);
        EventSchema scheme = new EventSchema();
        scheme.setEventType("BondDepth");
        scheme.setFieldNames(Arrays.asList("contract", "bidYields", "ofrYields", "bidouantities", "ofrouantities"));
        scheme.setFieldTypes(Arrays.asList( DT_STRING, DT_DOUBLE, DT_DOUBLE, DT_INT, DT_INT));
        scheme.setFieldForms(Arrays.asList(  DF_SCALAR, DF_VECTOR, DF_VECTOR, DF_VECTOR, DF_VECTOR));
        //scheme.setFieldExtraParams(Arrays.asList( 0, 0, 0));

        List<EventSchema> eventSchemes = Collections.singletonList(scheme);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();
        EventSender sender = new EventSender(conn, "testInput", eventSchemes, eventTimeFields, commonFields);
        List<Entity> attributes = new ArrayList<>();
        attributes.add(new BasicString("test2.11TB"));
        attributes.add(new BasicDoubleVector(new double[]{3.01}));
        attributes.add(new BasicDoubleVector(new double[]{3.0}));
        attributes.add(new BasicIntVector((Collections.singletonList(10000000))));
        attributes.add(new BasicIntVector((Collections.singletonList(10000000))));
        sender.sendEvent("BondDepth", attributes);

        BasicTable bt1 = (BasicTable)conn.run("select * from testInput;");
        Assert.assertEquals(2,bt1.rows());
        System.out.println(bt1.getString());
        Assert.assertEquals(bt1.getColumn(0).get(0),bt1.getColumn(0).get(1));
        Assert.assertEquals(bt1.getColumn(1).get(0),bt1.getColumn(1).get(1));
    }
    public static  EventMessageHandler handler_schema_two = new EventMessageHandler() {
        @Override
        public void doEvent(String eventType, List<Entity> attribute) {
//            System.out.println("eventType: " + eventType);
//            System.out.println(attribute.toString());
            try {
                if(eventType.contains("event_bool")){
                    conn.run("tableInsert{outputTable1}", attribute);
                }else{
                    conn.run("tableInsert{outputTable2}", attribute);
                }

            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    };
    @Test
    public  void test_EventClient_subscribe_filter_null() throws IOException, InterruptedException {
        String script = "share streamTable(1:0, `eventType`blobs, [STRING,BLOB]) as inputTable;\n" +
                "share table(100:0, `boolv`intv, [BOOL, INT]) as outputTable1;\n" +
                "share table(100:0, `boolv`intv, [BOOL, INT]) as outputTable2;\n";
        conn.run(script);
        String script1 =
                " class event_bool{\n" +
                        "boolv :: BOOL\n" +
                        "intv :: INT\n" +
                        "\n" +
                        "  def event_bool(bool,int){\n" +
                        "boolv = bool\n" +
                        "intv = int\n" +
                        "  }\n" +
                        "} " +
                        "class event_int{\n" +
                        "boolv :: BOOL\n" +
                        "intv :: INT\n" +
                        "\n" +
                        "  def event_int(bool,int){\n" +
                        "boolv = bool\n" +
                        "intv = int\n" +
                        "  }\n" +
                        "} " +
                        "schemaTable = table(array(STRING, 0) as eventType, array(STRING, 0) as eventKeys, array(INT[], ) as type, array(INT[], 0) as form)\n" +
                        "eventType = ['event_bool', 'event_int']\n" +
                        "eventKeys = ['boolv,intv','boolv,intv'];\n" +
                        "typeV = [[BOOL, INT],[BOOL, INT]];\n" +
                        "formV = [[SCALAR, SCALAR], [SCALAR, SCALAR]];\n" +
                        "insert into schemaTable values(eventType, eventKeys, typeV, formV);\n" +
                        "share streamTable( array(STRING, 0) as eventType, array(BLOB, 0) as blobs) as intput;\n" +
                        "setStreamTableFilterColumn(objByName(`intput),`eventType);\n" +
                        "try{\ndropStreamEngine(`serInput)\n}catch(ex){\n}\n" +
                        "inputSerializer = streamEventSerializer(name=`serInput, eventSchema=schemaTable, outputTable=intput);" ;
        conn.run(script1);
        EventSchema scheme = new EventSchema();
        scheme.setEventType("event_bool");
        scheme.setFieldNames(Arrays.asList("boolv", "intv"));
        scheme.setFieldTypes(Arrays.asList(DT_BOOL, DT_INT));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        scheme.setFieldExtraParams(Arrays.asList(null, null));

        EventSchema scheme1 = new EventSchema();
        scheme1.setEventType("event_int");
        scheme1.setFieldNames(Arrays.asList("boolv", "intv"));
        scheme1.setFieldTypes(Arrays.asList(DT_BOOL, DT_INT));
        scheme1.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        scheme1.setFieldExtraParams(Arrays.asList(null, null));
        List<EventSchema> eventSchemas = new ArrayList<>();
        eventSchemas.add(scheme);
        eventSchemas.add(scheme1);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();

        EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);

        client.subscribe(HOST, PORT, "intput", "test1", handler_schema_two, -1, true,null, "admin", "123456");
        String script2 = "event1 = event_bool(false,1);\n" +
                "event2 = event_bool(false,2);\n" +
                "event3 = event_int(true,3);\n" +
                "event4 = event_int(true,4);\n" +
                "appendEvent(inputSerializer, [event1, event2, event3, event4]);";
        conn.run(script2);
        sleep(5000);
        BasicTable bt2 = (BasicTable)conn.run("select * from outputTable1;");
        Assert.assertEquals(2,bt2.rows());
        Assert.assertEquals("boolv intv\n" +
                "----- ----\n" +
                "false 1   \n" +
                "false 2   \n", bt2.getString());
        BasicTable bt3 = (BasicTable)conn.run("select * from outputTable2;");
        Assert.assertEquals(2,bt3.rows());
        Assert.assertEquals("boolv intv\n" +
                "----- ----\n" +
                "true  3   \n" +
                "true  4   \n", bt3.getString());
    }

    @Test
    public  void test_EventClient_subscribe_filter() throws IOException, InterruptedException {
        String script = "share streamTable(1:0, `eventType`blobs, [STRING,BLOB]) as inputTable;\n" +
                "share table(100:0, `boolv`intv, [BOOL, INT]) as outputTable;\n";
        conn.run(script);
        String script1 =
                " class event_bool{\n" +
                "boolv :: BOOL\n" +
                "intv :: INT\n" +
                "\n" +
                "  def event_bool(bool,int){\n" +
                "boolv = bool\n" +
                "intv = int\n" +
                "  }\n" +
                "} " +
                "class event_int{\n" +
                "boolv :: BOOL\n" +
                "intv :: INT\n" +
                "\n" +
                "  def event_int(bool,int){\n" +
                "boolv = bool\n" +
                "intv = int\n" +
                "  }\n" +
                "} " +
                "schemaTable = table(array(STRING, 0) as eventType, array(STRING, 0) as eventKeys, array(INT[], ) as type, array(INT[], 0) as form)\n" +
                "eventType = ['event_bool', 'event_int']\n" +
                "eventKeys = ['boolv,intv','boolv,intv'];\n" +
                "typeV = [[BOOL, INT],[BOOL, INT]];\n" +
                "formV = [[SCALAR, SCALAR], [SCALAR, SCALAR]];\n" +
                "insert into schemaTable values(eventType, eventKeys, typeV, formV);\n" +
                "share streamTable( array(STRING, 0) as eventType, array(BLOB, 0) as blobs) as intput;\n" +
                "setStreamTableFilterColumn(objByName(`intput),`eventType);\n" +
                "try{\ndropStreamEngine(`serInput)\n}catch(ex){\n}\n" +
                "inputSerializer = streamEventSerializer(name=`serInput, eventSchema=schemaTable, outputTable=intput);" ;
        conn.run(script1);
        EventSchema scheme = new EventSchema();
        scheme.setEventType("event_bool");
        scheme.setFieldNames(Arrays.asList("boolv", "intv"));
        scheme.setFieldTypes(Arrays.asList(DT_BOOL, DT_INT));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        scheme.setFieldExtraParams(Arrays.asList(null, null));
        List<EventSchema> eventSchemas = Collections.singletonList(scheme);

        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();

        EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);
        Vector filter1 =new BasicStringVector(new String[]{"event_bool"});
        client.subscribe(HOST, PORT, "intput", "test1", handler, -1, true, filter1, "admin", "123456");

        String script2 = "event1 = event_bool(false,1);\n" +
                "event2 = event_bool(false,2);\n" +
                "event3 = event_int(true,3);\n" +
                "event4 = event_int(true,4);\n" +
                "appendEvent(inputSerializer, [event1, event2, event3, event4]);";
        conn.run(script2);
        sleep(5000);
        BasicTable bt2 = (BasicTable)conn.run("select * from outputTable;");
        Assert.assertEquals(2,bt2.rows());
        Assert.assertEquals("boolv intv\n" +
                "----- ----\n" +
                "false 1   \n" +
                "false 2   \n", bt2.getString());
    }

    @Test
    public  void test_EventClient_subscribe_filter_1() throws IOException, InterruptedException {
        String script = "share streamTable(1:0, `eventType`blobs, [STRING,BLOB]) as inputTable;\n" +
                "share table(100:0, `boolv`intv, [BOOL, INT]) as outputTable;\n";
        conn.run(script);
        String script1 =
                " class event_bool{\n" +
                        "boolv :: BOOL\n" +
                        "intv :: INT\n" +
                        "\n" +
                        "  def event_bool(bool,int){\n" +
                        "boolv = bool\n" +
                        "intv = int\n" +
                        "  }\n" +
                        "} " +
                        "class event_int{\n" +
                        "boolv :: BOOL\n" +
                        "intv :: INT\n" +
                        "\n" +
                        "  def event_int(bool,int){\n" +
                        "boolv = bool\n" +
                        "intv = int\n" +
                        "  }\n" +
                        "} " +
                        "schemaTable = table(array(STRING, 0) as eventType, array(STRING, 0) as eventKeys, array(INT[], ) as type, array(INT[], 0) as form)\n" +
                        "eventType = ['event_bool', 'event_int']\n" +
                        "eventKeys = ['boolv,intv','boolv,intv'];\n" +
                        "typeV = [[BOOL, INT],[BOOL, INT]];\n" +
                        "formV = [[SCALAR, SCALAR], [SCALAR, SCALAR]];\n" +
                        "insert into schemaTable values(eventType, eventKeys, typeV, formV);\n" +
                        "share streamTable( array(STRING, 0) as eventType, array(BLOB, 0) as blobs) as intput;\n" +
                        "setStreamTableFilterColumn(objByName(`intput),`eventType);\n" +
                        "try{\ndropStreamEngine(`serInput)\n}catch(ex){\n}\n" +
                        "inputSerializer = streamEventSerializer(name=`serInput, eventSchema=schemaTable, outputTable=intput);" ;
        conn.run(script1);
        EventSchema scheme = new EventSchema();
        scheme.setEventType("event_bool");
        scheme.setFieldNames(Arrays.asList("boolv", "intv"));
        scheme.setFieldTypes(Arrays.asList(DT_BOOL, DT_INT));
        scheme.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        scheme.setFieldExtraParams(Arrays.asList(null, null));

        EventSchema scheme1 = new EventSchema();
        scheme1.setEventType("event_int");
        scheme1.setFieldNames(Arrays.asList("boolv", "intv"));
        scheme1.setFieldTypes(Arrays.asList(DT_BOOL, DT_INT));
        scheme1.setFieldForms(Arrays.asList(DF_SCALAR, DF_SCALAR));
        scheme1.setFieldExtraParams(Arrays.asList(null, null));
        List<EventSchema> eventSchemas = new ArrayList<>();
        eventSchemas.add(scheme);
        eventSchemas.add(scheme1);
        List<String> eventTimeFields = new ArrayList<>();
        List<String> commonFields = new ArrayList<>();

        EventClient client = new EventClient(eventSchemas, eventTimeFields, commonFields);
        Vector filter1 =new BasicStringVector(new String[]{"event_bool"});
        client.subscribe(HOST, PORT, "intput", "test1", handler, -1, true, filter1, "admin", "123456");

        Vector filter2 =new BasicStringVector(new String[]{"event_int"});
        client.subscribe(HOST, PORT, "intput", "test2", handler, -1, true, filter2, "admin", "123456");

        String script2 = "event1 = event_bool(false,1);\n" +
                "event2 = event_bool(false,2);\n" +
                "event3 = event_int(true,3);\n" +
                "event4 = event_int(true,4);\n" +
                "appendEvent(inputSerializer, [event1, event2, event3, event4]);";
        conn.run(script2);
        sleep(2000);
        BasicTable bt2 = (BasicTable)conn.run("select * from outputTable order by intv;");
        Assert.assertEquals(4,bt2.rows());
        Assert.assertEquals("boolv intv\n" +
                "----- ----\n" +
                "false 1   \n" +
                "false 2   \n" +
                "true  3   \n" +
                "true  4   \n", bt2.getString());
    }

    @Test(timeout = 60000)
    public void test_subscribe_admin_getStreamingStat_pubTables() throws IOException, InterruptedException {
        subscribePrepare();
        client.subscribe(HOST, PORT, "inputTable", "test_subscribe_admin_getStreamingStat_pubTables", handler, -1, true, "admin", "123456");
        BasicTable re = (BasicTable)conn.run("select tableName, subscriber, actions, authUser from getStreamingStat(\"pubTables\") where actions = \"test_subscribe_admin_getStreamingStat_pubTables\"");
        Assert.assertEquals("admin",re.getColumn("authUser").getString(0));
        client.unsubscribe(HOST, PORT, "inputTable", "test_subscribe_admin_getStreamingStat_pubTables");
    }

    @Test(timeout = 60000)
    public void test_subscribe_other_user_getStreamingStat_pubTables() throws IOException, InterruptedException {
        subscribePrepare();
        PrepareUser("test1","123456");
        client.subscribe(HOST, PORT, "inputTable", "test_subscribe_other_user_pubTables", handler, -1, true, "test1", "123456");
        BasicTable re = (BasicTable)conn.run("select tableName, subscriber, actions, authUser from getStreamingStat(\"pubTables\") where actions = \"test_subscribe_other_user_pubTables\"");
        System.out.println(re.getString());
        Assert.assertEquals("test1",re.getColumn("authUser").getString(0));
        client.unsubscribe(HOST, PORT, "inputTable", "test_subscribe_other_user_pubTables");
    }

    @Test(timeout = 60000)
    public void test_subscribe_user_authMode_scram_getStreamingStat_pubTables() throws IOException, InterruptedException {
        subscribePrepare();
        PrepareUser_authMode("scramUser","123456","scram");
        client.subscribe(HOST, PORT, "inputTable", "test_subscribe_user_authMode_scram_pubTables", handler, -1, true, "scramUser", "123456");
        BasicTable re = (BasicTable)conn.run("select tableName, subscriber, actions, authUser from getStreamingStat(\"pubTables\") where actions = \"test_subscribe_user_authMode_scram_pubTables\"");
        System.out.println(re.getString());
        Assert.assertEquals("scramUser",re.getColumn("authUser").getString(0));
        client.unsubscribe(HOST, PORT, "inputTable", "test_subscribe_user_authMode_scram_pubTables");
    }

    @Test(timeout = 60000)
    public void test_subscribe_many_user_getStreamingStat_pubTables() throws IOException, InterruptedException {
        subscribePrepare();
        PrepareUser("test1","123456");
        PrepareUser("test2","123456");
        PrepareUser("test3","123456");
        client.subscribe(HOST, PORT, "inputTable", "test_subscribe_other_user_pubTables1", handler, -1, true, "test1", "123456");
        client.subscribe(HOST, PORT, "inputTable", "test_subscribe_other_user_pubTables2", handler, -1, true, "test2", "123456");
        client.subscribe(HOST, PORT, "inputTable", "test_subscribe_other_user_pubTables3", handler, -1, true, "test3", "123456");
        BasicTable re = (BasicTable)conn.run("select tableName, subscriber, actions, authUser from getStreamingStat(\"pubTables\")");
        System.out.println(re.getString());
        Assert.assertEquals("[test1,test2,test3]",re.getColumn("authUser").getString());
        client.unsubscribe(HOST, PORT, "inputTable", "test_subscribe_other_user_pubTables1");
        client.unsubscribe(HOST, PORT, "inputTable", "test_subscribe_other_user_pubTables2");
        client.unsubscribe(HOST, PORT, "inputTable", "test_subscribe_other_user_pubTables3");
    }
}
