package com.xxdb.streaming.client;

import java.util.*;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

public class QueueManager {
    private HashMap<String, BlockingQueue<List<IMessage>>> queueMap = new HashMap<String, BlockingQueue<List<IMessage>>>();

    public synchronized BlockingQueue<List<IMessage>> addQueue(String topic) {
        if (!queueMap.containsKey(topic)) {
            BlockingQueue<List<IMessage>> q = new ArrayBlockingQueue<>(4096);
            queueMap.put(topic, q);
            return q;
        }
        throw new RuntimeException("Topic " + topic + " already subscribed");
    }

    public synchronized void changeQueue(String topic, BlockingQueue<List<IMessage>> q) {
        if (queueMap.containsKey(topic)) {
            queueMap.put(topic, q);
        } else {
            throw new RuntimeException("Topic " + topic + " doesn't subscribed");
        }
    }

    public synchronized BlockingQueue<List<IMessage>> getQueue(String topic) {
        BlockingQueue<List<IMessage>> q = queueMap.get(topic);
        return q;
    }

    public synchronized List<String> getAllTopic() {
        java.util.Iterator<String> its = queueMap.keySet().iterator();
        List<String> re = new ArrayList<>();
        while (its.hasNext()) {
            re.add(its.next());
        }
        return re;
    }

    public synchronized void removeQueue(String topic) {
        queueMap.remove(topic);
    }

    synchronized void restoreQueue(String topic, BlockingQueue<List<IMessage>> queue) {
        if (topic != null && queue != null)
            queueMap.put(topic, queue);
    }
}