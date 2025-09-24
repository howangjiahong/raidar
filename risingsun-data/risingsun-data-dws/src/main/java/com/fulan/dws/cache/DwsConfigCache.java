package com.fulan.dws.cache;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

import com.alibaba.fastjson.JSON;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.cache.ConfigCache;
import com.fulan.dwd.json.model.Relation;
import com.fulan.dwd.json.model.RelationClassifycation;
import com.fulan.dwd.json.model.SourcePrimaryTable;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.ods.constants.SourceContants;
/**
 * 读取dws的json配置文件
 * @author Administrator
 *
 */
public class DwsConfigCache {
	
	// 每个目标表JSON对象
	private static Map<String, TargetTableInfo> targetTableConfigCache = new HashMap<>();
	// 每个源表需要进入的所有目标表
	private static Map<String, List<TargetTableInfo>> targetRelationCache = new HashMap<>();
	// 每个目标表需要接入的源表集合
	private static Map<String, RelationClassifycation> sourceRelationCache = new HashMap<>();

	static {
		PathMatchingResourcePatternResolver r = new PathMatchingResourcePatternResolver();
		try {
			String path="config/dws/";
			Resource[] resources = r.getResources("classpath*:/"+path+"*.json");
			for (Resource rr : resources) {
				String jsonFileName = rr.getFilename();
				// TODO: 2020/9/24 yarn-client模式读不到 //该目录
				String filePath = path + jsonFileName;
				String jsonStr = ConfigCache.readJsonFromFile(filePath);
				try {
					getTableCaChe(jsonStr);
				}
				catch(Exception e){
					PrintLogUtil.println("解析文件失败:" + filePath);
				}
				
			}
		} catch (IOException e) {
			throw new BusinessException("dws:/config/dws/*",e.getSuppressed());
		}
		
	}
	
	/**
	 * 读取JSON文件
	 * 
	 * @param json JSON文件
	 */
	public static void getTableCaChe(String json) {
		try {

			// 获取JSON文件内容
			List<TargetTableInfo> targetInfoList = JSON.parseArray(json, TargetTableInfo.class);
			for (TargetTableInfo parseObject : targetInfoList) {
				// TODO: 2020/8/31  why放开后卡死
//				PrintLogUtil.println(parseObject); 
				//初始化tableKey 这步必须放最前面
				parseObject.initTableKey();
				// 解析缓存目标表rowKey依赖
				parseObject.initTargetTableRowKeyRely();
				// 初始化源表表名所依赖的列名列表
				parseObject.initSourceAliasRelyColumns();
				
				// parseObject = parseObjectToUpperCase(parseObject);
				parseObjectToUpperCase(parseObject);
				String tableKey = parseObject.getTableKey();
				targetTableConfigCache.put(tableKey, parseObject);
				//RelationClassifycation relationClassifycation = new RelationClassifycation(tableKey);
				//sourceRelationCache.put(tableKey, relationClassifycation);
				// 主表信息
				SourcePrimaryTable sourcePrimaryTable = parseObject.getSourcePrimaryTable();
				List<TargetTableInfo> sourcePrimaryTableInfo = targetRelationCache
						.get(sourcePrimaryTable.getTableName());
				// 如果已经存在
				if (sourcePrimaryTableInfo != null) {
					// 往里面添加一条数据 不做
					if(!sourcePrimaryTableInfo.contains(parseObject))
						sourcePrimaryTableInfo.add(parseObject);
				} else {
					// 不存在的场合,新建LIST
					List<TargetTableInfo> tableInfoList = new ArrayList<>();
					tableInfoList.add(parseObject);
					targetRelationCache.put(sourcePrimaryTable.getTableName(), tableInfoList);
				}

				List<Relation> relationList = parseObject.getRelations();
				// 从表信息
				if (relationList != null) {
					for (Relation relation : relationList) {
						String sourceTableName = relation.getSourceTableName().toUpperCase();
						// 如果relation中的表名不带系统号
						if (sourceTableName.indexOf(SourceContants.TABLE_SEP) < 0) {
							// 给表名拼上系统号
							sourceTableName = sourceTableName;
							relation.setSourceTableName(sourceTableName);
						}

						relation.setSourceTableName(sourceTableName);
						relation.setAlias(relation.getAlias().toUpperCase());
						List<TargetTableInfo> sourceTableInfoList = targetRelationCache.get(sourceTableName);
						if (sourceTableInfoList != null) {
							// 往里面添加一条数据 不做
							if(!sourceTableInfoList.contains(parseObject))
								sourceTableInfoList.add(parseObject);
						} else {
							// 不存在的场合,新建LIST
							List<TargetTableInfo> tableInfoList = new ArrayList<TargetTableInfo>();
							tableInfoList.add(parseObject);
							targetRelationCache.put(sourceTableName, tableInfoList);
						}
					}
				}

			}
		} catch (Exception e) {
			PrintLogUtil.println("解析文件失败:" + BusinessException.getErrorMessage(e));
		}
	}
	/**
	 * 通过源表表名获取所有需要入的目标表
	 * 
	 * @param tableName
	 * @return
	 */
	public static List<TargetTableInfo> getTargetRelations(String tableName) {
 		return targetRelationCache.get((tableName).toUpperCase());
	}
	public static void parseObjectToUpperCase(TargetTableInfo parseObject) {
		// TargetTableInfo targetTableInfo = parseObject;
		// 目标表
		parseObject.setTargetTableName(parseObject.getTargetTableName().toUpperCase());

		SourcePrimaryTable sourcePrimaryTable = parseObject.getSourcePrimaryTable();
		// 主表名
		sourcePrimaryTable.setTableName(sourcePrimaryTable.getTableName().toUpperCase());
		// 主表别名
		sourcePrimaryTable.setAlias(sourcePrimaryTable.getAlias().toUpperCase());
	}
	public static void main(String[] args){
//		// 每个目标表JSON对象
//		private static Map<String, TargetTableInfo> targetTableConfigCache = new HashMap<>();
//		// 每个源表需要进入的所有目标表
//		private static Map<String, List<TargetTableInfo>> targetRelationCache = new HashMap<>();
//		// 每个目标表需要接入的源表集合
//		private static Map<String, RelationClassifycation> sourceRelationCache = new HashMap<>();
		System.out.println("1111111111111111111111111111111111111111111");
		for(String key:targetTableConfigCache.keySet()){
			System.out.println("targetTableConfigCache---------"+key);
			TargetTableInfo info=targetTableConfigCache.get(key);
			System.out.println("targetTableConfigCache----targetinfo---"+info.getSourceSystem()+"----"+info.getTargetTableName());
			SourcePrimaryTable sourceTable=info.getSourcePrimaryTable();
			System.out.println("targetTableConfigCache----sourceTable---"+sourceTable.getPrimaryTableSystem()+"----"+sourceTable.getSimplePrimaryTableName());
		}
		System.out.println("2222222222222222222222222222222222222222222");
		for(String key:targetRelationCache.keySet()){
			System.out.println("targetRelationCache---------"+key);
			List<TargetTableInfo> infoList=targetRelationCache.get(key);
			for(TargetTableInfo info:infoList){
				System.out.println("targetTableConfigCache----targetinfo---"+info.getSourceSystem()+"----"+info.getTargetTableName());
				SourcePrimaryTable sourceTable=info.getSourcePrimaryTable();
				System.out.println("targetTableConfigCache----sourceTable---"+sourceTable.getPrimaryTableSystem()+"----"+sourceTable.getSimplePrimaryTableName());
			}
			
		}
	}
	public static Map<String, TargetTableInfo> getTargetTableConfigCache() {
		return targetTableConfigCache;
	}
	public static void setTargetTableConfigCache(
			Map<String, TargetTableInfo> targetTableConfigCache) {
		DwsConfigCache.targetTableConfigCache = targetTableConfigCache;
	}
	
	
}
