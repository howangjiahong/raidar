package com.fulan.kafka.service.impl;

import java.lang.management.ManagementFactory;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;

public class SendDataUtil {
	public static volatile Map<String, HashSet<String>> dataChangeMap_toKafka=new HashMap<String,HashSet<String>>();
	public static final String DELIMITER="_KFKFL_";
	
	public static Map<String, HashSet<String>> getSendDataMap(){
		return dataChangeMap_toKafka;
	}
	/**
	 * 获取当前线程信息
	 * @return
	 */
	public static String getThreadId(){
        StringBuffer sb=new StringBuffer("");
        sb.append(ManagementFactory.getRuntimeMXBean().getName());
        sb.append("_");
        sb.append(Thread.currentThread().getName());
        sb.append("_");
        sb.append(Thread.currentThread().getId());
        return sb.toString();
    }
	
	public static void addSendDataInfo(String threadName,String sendDataInfo){
		HashSet<String> toKafka=dataChangeMap_toKafka.get(threadName);
    	if(toKafka==null){
    		toKafka=new HashSet<String>();
    		dataChangeMap_toKafka.put(threadName, toKafka);
    	}
    	toKafka.add(sendDataInfo);
	}
	
	public static HashSet<String> getSendDataInfos(String threadName){
		HashSet<String> toKafka=dataChangeMap_toKafka.get(threadName);
		return toKafka;
	}
	public static void removeThreadName(String threadName){
		dataChangeMap_toKafka.remove(threadName);
	}
}
