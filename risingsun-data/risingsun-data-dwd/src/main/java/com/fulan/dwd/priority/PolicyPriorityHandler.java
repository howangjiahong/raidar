package com.fulan.dwd.priority;

import org.apache.log4j.Logger;

import java.io.IOException;
import java.io.InputStream;
import java.util.*;

/**
 * 保单优先级合并读取配置
 * 
 * 同一张保单（agmt_id产品ID 一样则为同一保单）按照以下优先级，获取最高优先级数据：
 *	1.寿险保单（CON_L_POLICY）：SYS0022|SYS0025  --->  SYS0024  --->  SYS0030
 *	2.非车保单（CON_P_NOAUTO_POLICY）：SYS0002|SYS0003 ---> SYS0004|SYS0005|SYS0008
 * 
 * @author hubo
 * @Date 2017-11-12
 */
public class PolicyPriorityHandler {
	private static Logger logger = Logger.getLogger(PolicyPriorityHandler.class);
	private PolicyPriorityHandler(){
	}
	static Set<String> policySet=new HashSet<String>();
	static Map<String, Integer> rankMap=new HashMap<String, Integer>();
	
	static{
		InputStream ins=null;
		try {
			ins = CustPriorityHandler.class.getClassLoader().getResourceAsStream("config/physical/policy_priority.properties");
			Properties pro=new Properties();
			pro.load(ins);
			process(pro);
		} catch (IOException e) {
			logger.error(e.getMessage(), e);
		}finally{
			if(ins !=null){
				try {
					ins.close();
				} catch (IOException e) {
					logger.error(e.getMessage(), e);
				}
			}
		}
	}
	
	private static void process(Properties pro) {
		try {
			for (Object keys : pro.keySet()) {
				String key = keys.toString();
				String[] keyArray=key.split("\\.");
				policySet.add(keyArray[0]);
				String value = pro.getProperty(key);
				rankMap.put(key, Integer.valueOf(value));
			}
		} catch (Exception e) {
			logger.error(e.getMessage(), e);
		}
	}
	
	/**
	 * 获取合并的保单表
	 * @return
	 */
	public static Set<String> getPolicyTables(){
		return Collections.unmodifiableSet(policySet);
	}
	
	/**
	 * 根据 表+系统 获取优先级 
	 * 数字越小优先级越高
	 * @return
	 */
	public static Map<String, Integer> getSystmeRank(){
		return Collections.unmodifiableMap(rankMap);
	}
	
	public static Integer getRank(String tableName,String sys){
		return rankMap.get(tableName+"."+sys.toUpperCase()) == null ? 999 : rankMap.get(tableName+"."+sys.toUpperCase());
	}
	
	
}
