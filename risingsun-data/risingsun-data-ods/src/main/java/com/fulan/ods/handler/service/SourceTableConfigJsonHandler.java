package com.fulan.ods.handler.service;

import com.alibaba.fastjson.JSON;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringHelper;
import com.fulan.hbase.constants.HbaseEnvConstant;
import com.fulan.ods.source.config.model.SourceTableConfig;
import com.fulan.ods.source.config.model.SourceTableSpecialConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 解析JSON配置
 * @author dave
 *
 */
public abstract class SourceTableConfigJsonHandler {
	private transient static Logger logger = LoggerFactory.getLogger(SourceTableConfigJsonHandler.class);
	public static List<SourceTableConfig> parseJsonBySystemCode(String sourceSystemCode){
		
		String configFileName = "config/source/"+sourceSystemCode+"_SOURCE_TABLE.json";
		
		String jsonStr = SourceTableConfigJsonHandler.readJsonFromFile(configFileName);
		if(StringHelper.isNotBlank(jsonStr)){
			List<SourceTableConfig> tableConfigList = JSON.parseArray(jsonStr, SourceTableConfig.class);
			for(SourceTableConfig item:tableConfigList){
				item.setSourceSystem(sourceSystemCode);
			}
			return tableConfigList;
		}
		return null;
	}
	
	public static List<SourceTableSpecialConfig> parseSourceTableSpecialConfig(String sourceSystemCode){
		String configFileName = "config/source/special/"+sourceSystemCode+"_SOURCE_SPECIAL_CONFIG.json";
		String jsonStr = SourceTableConfigJsonHandler.readJsonFromFile(configFileName);
		if(StringHelper.isNotBlank(jsonStr)){
			List<SourceTableSpecialConfig> configs = JSON.parseArray(jsonStr,SourceTableSpecialConfig.class);
			for(SourceTableSpecialConfig item:configs){
				item.setSourceSystem(sourceSystemCode);
			}
			
			return configs;
		}
		return null;
	}
	@SuppressWarnings("unchecked")
	public static Map<String,Map<String,Map<String,String>>> readEnumJson(){
		String jsonStr="";
		String env = System.getProperty(HbaseEnvConstant.ENV_KEY,Constants.ENVLOCALNAME);
		//配置分离 add-hubo by20181114
		if(Constants.ENVPRONAME.equals(env) || Constants.ENVDEVNAME.equals(env)||Constants.ENVPRONAME_TEST.equals(env)){
			PrintLogUtil.println("====>Enumerated value profiles for production and local modes have been externalized <====");
			//jsonStr = ResourceUtil.loadJsonConfig("ENUM_sftp-to-hdfs.json");
			String configFileName = "config/source/enummapping/ENUM_sftp-to-hdfs.json";
			jsonStr = SourceTableConfigJsonHandler.readJsonFromFile(configFileName);
		}else{
			String configFileName = "config/source/enummapping/ENUM_sftp-to-hdfs.json";
			jsonStr = SourceTableConfigJsonHandler.readJsonFromFile(configFileName);
		}
		return JSON.parseObject(jsonStr, Map.class);
	}
	public static Map<String, Map<String,String>> getEnumJson(String key){
		Map<String, Map<String,String>> resultMap=new HashMap<String, Map<String,String>>();
		Map<String,Map<String,Map<String,String>>> map=readEnumJson();
		if(map==null||map.isEmpty()){
			return resultMap;
		}
		resultMap=map.get(key);
		if(resultMap==null||resultMap.isEmpty()){
			return new HashMap<String, Map<String,String>>();
		}
		return resultMap;
	}
	@SuppressWarnings("unchecked")
	public static Map<String,Map<String,String>> readDateFormatJson(){
		String jsonStr="";
		String env = System.getProperty(HbaseEnvConstant.ENV_KEY,Constants.ENVLOCALNAME);
		try {
			 if(Constants.ENVPRONAME.equals(env) || Constants.ENVDEVNAME.equals(env)||Constants.ENVPRONAME_TEST.equals(env)){
				PrintLogUtil.println("====>Enumerated value profiles for production and local modes have been externalized <====");
				//jsonStr = ResourceUtil.loadJsonConfig("DateRegFormat.json");
				String configFileName = "config/source/enummapping/DateRegFormat.json";
				jsonStr = SourceTableConfigJsonHandler.readJsonFromFile(configFileName);
			}else{
				String configFileName = "config/source/enummapping/DateRegFormat.json";
				jsonStr = SourceTableConfigJsonHandler.readJsonFromFile(configFileName);
			}
		} catch (Exception e) {
			String configFileName = "config/source/enummapping/DateRegFormat.json";
			jsonStr = SourceTableConfigJsonHandler.readJsonFromFile(configFileName);
		}
		Map map = null;
		try {
			map = JSON.parseObject(jsonStr, Map.class);
		} catch (Exception e) {
			map = new HashMap();
		}
		return map;
	}

	public static Map<String,Map<String,String>> readFilterJson(){
			String configFileName = "config/source/enummapping/column_filter.json";
		    String jsonStr = SourceTableConfigJsonHandler.readJsonFromFile(configFileName);
		return JSON.parseObject(jsonStr, Map.class);
	}
	public static Map<String,Map<String,String>> readColNamesJson(){
		String configFileName = "config/source/enummapping/columns_of_human_three_elements.json";
		String jsonStr = SourceTableConfigJsonHandler.readJsonFromFile(configFileName);
		return JSON.parseObject(jsonStr, Map.class);
	}
	
	public static String readJsonFromFile(String fileStr){
//		BufferedReader reader = null;
		StringBuilder sb = new StringBuilder();
		try(BufferedReader reader = new BufferedReader(new InputStreamReader(SourceTableConfigJsonHandler.class.getClassLoader()
				.getResourceAsStream(fileStr)))){
			char [] buffer = new char[1024];
			int len = 0;
			while((len = reader.read(buffer)) >0){
				sb.append(new String(buffer,0,len));
			}
		}catch(Exception e){
			PrintLogUtil.printErr("load source config from \"{}\" error");
			logger.error("load source config from \"{}\" error", fileStr);
		}
		return sb.toString();
	}
	
	public static void main(String[] args){
		Map<String,Map<String,String>> map= new HashMap<String,Map<String,String>>();
		String configFileName = "config/source/enummapping/column_filter.json";
		String jsonStr = SourceTableConfigJsonHandler.readJsonFromFile(configFileName);
		map = JSON.parseObject(jsonStr, Map.class);

		for(String key1 :map.keySet()){
			PrintLogUtil.println(key1);
			for(String key2:map.get(key1).keySet()){
				PrintLogUtil.println("  "+key2+":"+map.get(key1).get(key2));
			}
		}

		
	}
}
