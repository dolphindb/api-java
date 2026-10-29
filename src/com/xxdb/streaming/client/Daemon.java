package com.xxdb.streaming.client;

import com.xxdb.DBConnection;
import com.xxdb.io.ExtendedDataInput;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

class Daemon implements Runnable {
    private int listeningPort = 0;
    private MessageDispatcher dispatcher;
//    private static final int KEEPALIVE_IDLE = 1000;
//    private static final int KEEPALIVE_INTERVAL = 1000;
//    private static final int KEEPALIVE_COUNT = 5;
    private Thread runningThread_= null;
    private LinkedBlockingQueue<DBConnection> connList = new LinkedBlockingQueue<>();

    private static final Logger log = LoggerFactory.getLogger(Daemon.class);

    public Daemon(int port, MessageDispatcher dispatcher, LinkedBlockingQueue<DBConnection> connections) {
        this.listeningPort = port;
        this.dispatcher = dispatcher;
        this.connList = connections;
    }

    public void setRunningThread(Thread runningThread){
        runningThread_ = runningThread;
    }

    @Override
    public void run() {
        ServerSocket ssocket = null;
        try {
            ssocket = new ServerSocket(this.listeningPort);
            ssocket.setSoTimeout(1000);
        } catch (IOException e) {
            e.printStackTrace();
        }
        ReconnectDetector rcDetector = new ReconnectDetector(dispatcher);
        Thread rcThread = new Thread(rcDetector);
        rcDetector.setRunningThread(rcThread);
        rcThread.start();
        HashSet<Socket> threadSet = new HashSet<>();
        while (!runningThread_.isInterrupted()) {
            try {
                Socket socket = null;
                ExtendedDataInput in;
                MessageParser.DBConnectionAndSocket dBConnectionAndSocket = new MessageParser.DBConnectionAndSocket();
                if (listeningPort > 0) {
                    socket = ssocket.accept();
                    dBConnectionAndSocket.socket = socket;
                    dBConnectionAndSocket.conn = null;
                } else {
                    DBConnection conn = connList.poll(1000, TimeUnit.MILLISECONDS);
                    if (conn == null) {
                        continue;
                    }
                    socket = conn.getSocket();
                    dBConnectionAndSocket.socket = null;
                    dBConnectionAndSocket.conn =conn;
                }

                socket.setKeepAlive(true);

                MessageParser listener = new MessageParser(dBConnectionAndSocket, dispatcher, listeningPort);
                Thread listeningThread = new Thread(listener);
                threadSet.add(socket);
                listeningThread.start();

//                if (!System.getProperty("os.name").equalsIgnoreCase("linux"))
//                    new Thread(new ConnectionDetector(socket)).start();
            } catch (InterruptedException iex) {
                break;
            } catch(Exception ex){
                try {
                    if(runningThread_.isInterrupted()) {
                        throw new InterruptedException();
                    }
                    Thread.sleep(100);
                } catch (InterruptedException iEx) {
                    break;
                }
            }
        }
        try {
            assert ssocket != null;
            ssocket.close();
        } catch (IOException e) {
            e.printStackTrace();
        }
        rcThread.interrupt();
        try {
            ssocket.close();
        } catch (IOException e) {
            e.printStackTrace();
        }
        Iterator<Socket> it = threadSet.iterator();
        while(it.hasNext()){
            try {
                it.next().close();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
    }

    class ReconnectDetector implements Runnable {
        MessageDispatcher dispatcher = null;

        public ReconnectDetector(MessageDispatcher d) {
            this.dispatcher = d;
        }
        private Thread pThread = null;
        public void setRunningThread(Thread runningThread){
            pThread = runningThread;
        }
        private void reconnectTopic(String topic) {
            try {
                dispatcher.tryReconnect(topic);
            } catch (RuntimeException ex) {
                log.error("Reconnect failed for topic " + topic, ex);
            }
        }
        @Override
        public void run() {
            while (!pThread.isInterrupted()) {
                if (!AbstractClient.ifUseBackupSite) {
                    // original logic:
                    for (String site : this.dispatcher.getAllReconnectSites()) {
                        if (dispatcher.getNeedReconnect(site) == 1) {
                            Site s = dispatcher.getSiteByName(site);
                            dispatcher.activeCloseConnection(s);
                            String lastTopic = "";
                            for (String topic : dispatcher.getAllTopicsBySite(site)) {
                                log.info("try to reconnect topic " + topic);
                                reconnectTopic(topic);
                                lastTopic = topic;
                            }
                            dispatcher.setNeedReconnect(lastTopic, 2);
                        } else {
                            // try reconnect after 3 second when reconnecting stat
                            long ts = dispatcher.getReconnectTimestamp(site);
                            if (System.currentTimeMillis() >= ts + 3000) {
                                Site s = dispatcher.getSiteByName(site);
                                dispatcher.activeCloseConnection(s);
                                for (String topic : dispatcher.getAllTopicsBySite(site)) {
                                    log.info("try to reconnect topic " + topic);
                                    reconnectTopic(topic);
                                }
                                dispatcher.setReconnectTimestamp(site, System.currentTimeMillis());
                            }
                        }
                    }
                    Set<String> waitReconnectTopic = dispatcher.getAllReconnectTopic();
                    synchronized (waitReconnectTopic) {
                        for (String topic : waitReconnectTopic) {
                            reconnectTopic(topic);
                        }
                    }

                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException e) {
                        break;
                    }
                } else {
                    // if set backupSite
                    for (String site : this.dispatcher.getAllReconnectSites()) {
                        if (dispatcher.getNeedReconnect(site) == 1) {
                            Site s = dispatcher.getCurrentSiteByName(site);
                            dispatcher.activeCloseConnection(s);
                            for (String topic : dispatcher.getAllTopicsBySite(site)) {
                                System.out.println("Daemon need reconnect: " + topic);
                                // reconnect every info.resubscribeInterval ms
                                if (System.currentTimeMillis() - AbstractClient.lastExceptionTopicTimeMap.get(topic) <= AbstractClient.resubscribeInterval)
                                    continue;

                                reconnectTopic(topic);
                            }
                        } else {
                            Site s = dispatcher.getSiteByName(site);
                            dispatcher.activeCloseConnection(s);
                            for (String topic : dispatcher.getAllTopicsBySite(site)) {
                                // reconnect every info.resubscribeInterval ms
                                if (System.currentTimeMillis() - AbstractClient.lastExceptionTopicTimeMap.get(topic) <= AbstractClient.resubscribeInterval)
                                    continue;

                                reconnectTopic(topic);
                                dispatcher.setReconnectTimestamp(site, System.currentTimeMillis());
                            }
                        }
                    }

                    // not need to put and get from waitReconnectTopic.

                    try {
                        // check reconnected interval time
                        Thread.sleep(10);
                    } catch (InterruptedException e) {
                        break;
                    }
                }
            }
        }
    }

//    class ConnectionDetector implements Runnable {
//        Socket socket = null;
//
//        public ConnectionDetector(Socket socket) {
//            this.socket = socket;
//        }
//
//        @Override
//        public void run() {
//            while (true) {
//                try {
//                    socket.sendUrgentData(0xFF);
//                } catch (Exception ex) {
//                    int failCount = 0;
//                    for (int i = 0; i < KEEPALIVE_COUNT; i++) {
//                        try {
//                            socket.sendUrgentData(0xFF);
//                        } catch (Exception ex0) {
//                            failCount++;
//                        }
//
//                        try {
//                            Thread.sleep(KEEPALIVE_INTERVAL);
//                        } catch (Exception ex1) {
//                            ex.printStackTrace();
//                        }
//                    }
//                    if (failCount != KEEPALIVE_COUNT)
//                        continue;
//
//                    try {
//                        log.info("Connection closed!!");
//                        socket.close();
//                        return;
//                    } catch (Exception e) {
//                        return;
//                    }
//                }
//
//                try {
//                    Thread.sleep(KEEPALIVE_IDLE);
//                } catch (Exception ex) {
//                    ex.printStackTrace();
//                }
//            }
//        }
//    }
}

