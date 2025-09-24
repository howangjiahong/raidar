package com.fulan.ods.source.config.cache;

import com.fulan.ods.cache.GroupCache;
import com.fulan.ods.handler.service.SourceTableConfigJsonHandler;
import com.fulan.ods.source.config.model.SourceTableConfig;
import com.fulan.ods.source.config.model.SourceTableSpecialConfig;
import java.util.*;

public abstract class SourceTableConfigCache {
	
	static GroupCache<SourceTableConfig> tableConfigCache = new GroupCache<SourceTableConfig>();
	static GroupCache<SourceTableSpecialConfig> sourceTableSpecialCache = new GroupCache<>();
	/**
	 *存放 ENUM_sftp-to-hdfs.json 的转换结果
	 */
	static Map<String, Map<String,String>> list1;
	static Map<String,String> dateFormatMap;
	/**
	 *证件类型部分数据不入source 对应配置column_filter
	 */
	static Map<String, Map<String,String>> colunmFileterMap;
	/**
	 *查询索引表落哪些字段
	 */
    static Map<String, Map<String,String>> colunmMap;
    /**
     *贴源表配置读取
     */
	static{
		try
		{
			String [] sourceSystems = {
					"CLMBUSI","OBD","YDLPBUSI","OMCC"
			};
			for(String sourceSystem:sourceSystems){
				//resources/config/source/SYS00XX_SOURCE_TABLE.JSON文件读取解析
				List<SourceTableConfig> tables = SourceTableConfigJsonHandler.parseJsonBySystemCode(sourceSystem);
				if(tables != null && !tables.isEmpty()){
					for(SourceTableConfig item:tables){
						tableConfigCache.putElement(sourceSystem, item.getTableName(), item);
					}
				}
				//resources/config/source/special/SYS00XX_SOURCE_SPECIAL_TABLE.JSON文件读取解析
				List<SourceTableSpecialConfig> tableSpecialConfigs = SourceTableConfigJsonHandler
						.parseSourceTableSpecialConfig(sourceSystem);
				
				if(tableSpecialConfigs!= null && !tableSpecialConfigs.isEmpty()){
					for(SourceTableSpecialConfig item:tableSpecialConfigs){
						sourceTableSpecialCache.putElement(sourceSystem, item.getTableName(), item);
					}
				}
			}
			list1 = SourceTableConfigJsonHandler.getEnumJson("first");
			dateFormatMap = SourceTableConfigJsonHandler.readDateFormatJson().get("first");
			colunmFileterMap = SourceTableConfigJsonHandler.readFilterJson();
			colunmMap = SourceTableConfigJsonHandler.readColNamesJson();
		}
		catch(Exception ex){
			ex.printStackTrace();
		}
	}

	public static SourceTableConfig getSourceTableConfig(String systemCode,String tableName){
		return tableConfigCache.getElement(systemCode, tableName);
	}

	public static Map<String, Map<String,String>> getSourceList(){
			
			return list1;
		}

	public static Map<String,String> getDateFormatMapList(){

		return dateFormatMap;
	}

	public static Map<String, Map<String,String>> getColunmFileterMap(){

		return colunmFileterMap;
	}

	public static Map<String, Map<String,String>> getColunmMap(){
		return colunmMap;
	}

	public static SourceTableSpecialConfig getSourceTableSpecialConfig(String systemCode,String tableName){
		return sourceTableSpecialCache.getElement(systemCode, tableName);
	}

	public static GroupCache<SourceTableConfig> getTableConfigCache(){
		return tableConfigCache;
	}

	public static void main(String[] args) {
		String systemCode = "OBD";
		String tableName = "GPS";
		SourceTableConfig sourceTableConfig = SourceTableConfigCache.getSourceTableConfig(systemCode, tableName);
		System.out.println(sourceTableConfig);
	}

}
