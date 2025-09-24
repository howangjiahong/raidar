package com.fulan.dwd.priority;

import org.apache.commons.lang.StringUtils;
import org.apache.log4j.Logger;

import java.io.IOException;
import java.io.InputStream;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * 人相关 优先级配置读取
 * @author hubo
 *
 */
public class CustPriorityHandler {
	private static Logger logger = Logger.getLogger(CustPriorityHandler.class);
	private CustPriorityHandler() {
	}
	
	private static Properties pro=new Properties();
	
	private static Map<String, Set<String>> tableMap=new HashMap<String, Set<String>>();
	
	private static Set<String> tableSet=new HashSet<String>();
	
	static{
		InputStream ins=null;
		try {
			ins = CustPriorityHandler.class.getClassLoader().getResourceAsStream("config/physical/cust_priority.properties");
			pro.load(ins);
			processProperties();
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
	
	
	
	/**
	 * 获取优先级表 对应的列
	 * @return
	 */
	public static Map<String, Set<String>> getTablePriority(){
		return Collections.unmodifiableMap(tableMap);
	}
	
	public static Set<String> getPriorityByTableName(String tableName) {
		Set<String> set = tableMap.get(tableName);
		if (set != null) {
			return Collections.unmodifiableSet(set);
		}
		return null;
	}
	
	private static void processProperties() {
		for(Object keys:pro.keySet()){
			String[] keyArry = keys.toString().split("\\.");
			String tableName=keyArry[0];
			tableSet.add(tableName);
			String column=keyArry[1];
			if(tableMap.containsKey(tableName)){
				tableMap.get(tableName).add(column);
			}else{
				Set<String> columns=new HashSet<String>();
				columns.add(column);
				tableMap.put(tableName, columns);
			}
		}
		
	}

	/**
	 * 获取优先级 的值，没找到给999
	 * @param key
	 * @return
	 */
	public static Integer getPriority(String key){
		String value = pro.getProperty(key);
		return StringUtils.isBlank(value) ? 999 : Integer.valueOf(value);
	}
	
	/**
	 * 获取需要做优先的级的表
	 * @return
	 */
	public static Set<String> getTables(){
		return Collections.unmodifiableSet(tableSet);
	}
	
}
