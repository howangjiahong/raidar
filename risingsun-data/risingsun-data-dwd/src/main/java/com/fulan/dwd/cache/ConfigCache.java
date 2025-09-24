package com.fulan.dwd.cache;

import com.alibaba.fastjson.JSON;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.json.model.Relation;
import com.fulan.dwd.json.model.RelationClassifycation;
import com.fulan.dwd.json.model.RelationCondition;
import com.fulan.dwd.json.model.SourcePrimaryTable;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.ods.constants.SourceContants;
import org.apache.log4j.Logger;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.*;

/**
 * @Author wz
 * @Description //物理表配置加载
 * @Date 11:32 2020/8/30
 * @Param
 * @return
 **/
public class ConfigCache {
	private static Logger logger = Logger.getLogger(ConfigCache.class);
	// 每个目标表JSON对象
	private static Map<String, TargetTableInfo> targetTableConfigCache = new HashMap<>();
	// 每个源表需要进入的所有目标表
	private static Map<String, List<TargetTableInfo>> targetRelationCache = new HashMap<>();
	// 每个目标表需要接入的源表集合
	private static Map<String, RelationClassifycation> sourceRelationCache = new HashMap<>();

	static {
		// targetTableConfigCache获取所有的配置对象，key是目标表表名，value是json转换对象
		// 获取到List<TargetTable>集合，遍历获取所有的json对象，组装关系缓存
		// 初始化关系缓存map,读取所有的配置文件
		// key=sourceTableName=list<targetTable>
		try {
			PathMatchingResourcePatternResolver r = new PathMatchingResourcePatternResolver();
			String[] sourceSystems = {"CLMBUSI","OBD","YDLPBUSI","OMCC"};
			for (String sourceSystem : sourceSystems) {
				Resource[] resources = r.getResources("classpath*:/config/jsonconfig/" + sourceSystem + "/*.json");
//				PrintLogUtil.println("获取到资源个数" + resources.length);
				for (Resource rr : resources) {
					String jsonFileName = rr.getFilename();
					String filePath = "config/jsonconfig/" + sourceSystem + File.separator + jsonFileName;
					//PrintLogUtil.println("开始解析文件:" + filePath);
					String jsonStr = readJsonFromFile(filePath);
					try {
						getTableCaChe(jsonStr);
					} catch (Exception e) {
						logger.error(e.getMessage(), e);
						PrintLogUtil.println("解析文件失败:" + filePath);
					}
					 }
			}
		} catch (IOException e) {
			logger.error(e.getMessage(), e);
		}
	}

	public static String readJsonFromFile(String fileStr) {
		StringBuilder sb = new StringBuilder();
		try (BufferedReader reader = new BufferedReader(new InputStreamReader(
				ConfigCache.class.getClassLoader().getResourceAsStream(fileStr)))){
			char[] buffer = new char[1024];
			int len = 0;
			while ((len = reader.read(buffer)) > 0) {
				sb.append(new String(buffer, 0, len));
			}
		} catch (Exception e) {
			PrintLogUtil.printErr("load source config from \"{}\" error");
		}
		return sb.toString();
	}

	/**
	 * 通过源表表名获取所有需要入的目标表
	 * 
	 * @param tableName
	 * @return
	 */
	public static List<TargetTableInfo> getTargetRelations(String system, String tableName) {
 		return targetRelationCache.get((system + SourceContants.TABLE_SEP + tableName).toUpperCase());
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
				String systemId = parseObject.getSourceSystem();
				String tableKey = parseObject.getTableKey();
				targetTableConfigCache.put(tableKey, parseObject);
				RelationClassifycation relationClassifycation = new RelationClassifycation(tableKey);
				sourceRelationCache.put(tableKey, relationClassifycation);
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
							sourceTableName = systemId + SourceContants.TABLE_SEP + sourceTableName;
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
			logger.error(e.getMessage(), e);
		}
	}

	public static void parseObjectToUpperCase(TargetTableInfo parseObject) {
		// TargetTableInfo targetTableInfo = parseObject;
		// 系统号
		parseObject.setSourceSystem(parseObject.getSourceSystem().toUpperCase());
		// 目标表
		parseObject.setTargetTableName(parseObject.getTargetTableName().toUpperCase());

		SourcePrimaryTable sourcePrimaryTable = parseObject.getSourcePrimaryTable();
		// 主表名
		sourcePrimaryTable.setTableName(sourcePrimaryTable.getTableName().toUpperCase());
		// 主表别名
		sourcePrimaryTable.setAlias(sourcePrimaryTable.getAlias().toUpperCase());
	}

	/**
	 * 通过目标表表名获取所有要进入的源表
	 * 
	 * @param tableName
	 * @return
	 */
	public static RelationClassifycation getSourceRelations(String sourceSystem, String tableName, Integer order) {
		return sourceRelationCache.get(
				sourceSystem + SourceContants.TABLE_SEP + tableName + SourceContants.TABLE_SEP + String.valueOf(order));
	}

	/**
	 * 获取目标表表名JSON配置 tableName格式为：SYS0022CON_L_POLICY1 系统名表名order
	 * 
	 * @param tableName
	 * @return
	 */
	public static TargetTableInfo getTargetTableInfo(String tableName) {
		return targetTableConfigCache.get(tableName);
	}

	/**
	 * 通过目标表表名获取所有要进入的源表
	 * 
	 * @param tableName
	 * @return
	 */
	public static TargetTableInfo getTargetTableInfo(String sourceSystem, String tableName, Integer order) {
		return targetTableConfigCache.get(
				sourceSystem + SourceContants.TABLE_SEP + tableName + SourceContants.TABLE_SEP + String.valueOf(order));
	}

    /**
	 * 当源表字段发生变更时，获取需要进行删除操作的目标表
	 * 
	 * 通过源表表名获取所有有依赖的目标表 (通过源字段名过滤掉无修改的目标表)
	 * @deprecated
	 * @param tableName
	 * @return
	 */
	private static List<TargetTableInfo> getTargetRelations(String system, String tableName, String sourceAlias,
			String[] srcCols) {
		List<TargetTableInfo> targetTableList = targetRelationCache
				.get((system + SourceContants.TABLE_SEP + tableName).toUpperCase());
		if (targetTableList == null || targetTableList.isEmpty())
			return targetTableList;
		List<TargetTableInfo> resultList = new ArrayList<>();
		targetTableCircle: for (TargetTableInfo targetTableInfo : targetTableList) {
			Set<String> sourceAliasRelyColumns = targetTableInfo.getSourceAliasRelySourceColumns(sourceAlias);
			if (sourceAliasRelyColumns != null && !sourceAliasRelyColumns.isEmpty())
				// 看目标表+源表的所有字段是否包含修改字段,如果不包含就过滤掉
				for (String srcCol : srcCols)
					if (sourceAliasRelyColumns.contains(srcCol)) {
						resultList.add(targetTableInfo);
						continue targetTableCircle;
					}
		}
		return resultList;
	}
	
	
	/**
	 * 
	 * 通过源系统号、表名、变更的列，找到所影响到的目标表
	 * 在更新时使用到
	 * @author dave
	 * @param system 源系统号
	 * @param tableName 源系统表名
	 * @param changedSrcColNames 源系统表变化的列名
	 * @return List<TargetTableInfo> 影响到的目标表
	 */
	public static List<TargetTableInfo> getTargetRelations4Update(String system, String tableName,String [] changedSrcColNames){
		List<TargetTableInfo> resultList = new ArrayList<>();
		//找到所有的目标表
		List<TargetTableInfo> targetTableList = targetRelationCache
				.get((system + SourceContants.TABLE_SEP + tableName).toUpperCase());
		if(targetTableList == null || targetTableList.isEmpty()){
			return resultList;
		}
		//找到源表的别名
		for(TargetTableInfo targetTableInfo:targetTableList){
			List<SourcePrimaryTable> sourcePrimaryTables = targetTableInfo
					.getSourcePrimaryTableByTableName(system, tableName);
			if(sourcePrimaryTables == null || sourcePrimaryTables.isEmpty()){
				continue;
			}
			
			if(isChanged(changedSrcColNames, targetTableInfo, sourcePrimaryTables)){
				resultList.add(targetTableInfo);
			}
		}
		
		return resultList;
	}
	
	

	private static boolean isChanged(String[] changedSrcColNames,TargetTableInfo targetTableInfo, 
			List<SourcePrimaryTable> sourcePrimaryTables) {
		for(SourcePrimaryTable primaryTable:sourcePrimaryTables){
			String alias = primaryTable.getAlias();
			//目标列
			Set<String> sourceAliasRelyColumns = targetTableInfo.getSourceAliasRelySourceColumns(alias);
			if (sourceAliasRelyColumns != null && !sourceAliasRelyColumns.isEmpty()){
				// 看目标表+源表的所有字段是否包含修改字段,如果不包含就过滤掉
				for (String srcCol : changedSrcColNames){
					if (sourceAliasRelyColumns.contains(srcCol)) {
						return true;
					}
				}
			}
			
			//rowkey
			Set<String> rowkeyRelyColumns = targetTableInfo.getTargetTableRowKeyRelyAlias(alias);
			if (rowkeyRelyColumns != null && !rowkeyRelyColumns.isEmpty()){
				// 看目标表+源表的所有字段是否包含修改字段,如果不包含就过滤掉
				for (String srcCol : changedSrcColNames){
					if (rowkeyRelyColumns.contains(srcCol)) {
						return true;
					}
				}
			}
			
			//filter字段需要处理
			Set<String> filterRelyColumns = targetTableInfo.getTargetTableStrongConditionRely(alias);
			if (filterRelyColumns != null && !filterRelyColumns.isEmpty()){
				// 看目标表+源表的所有字段是否包含修改字段,如果不包含就过滤掉
				for (String srcCol : changedSrcColNames){
					if (filterRelyColumns.contains(srcCol)) {
						return true;
					}
				}
			}
			
			//判断变更字段是否是关联列，如果是，也需要处理
			for(RelationCondition condition:primaryTable.getRelationCondition()){
				for (String srcCol : changedSrcColNames){
					if (Arrays.asList(condition.getPrimarySourceRecordColumns()).contains(srcCol)) {
						return true;
					}
				}
			}
		}
		return false;
	}

	public static Map<String, TargetTableInfo> getTargetTableConfigCache() {
		return targetTableConfigCache;
	}

	public static void setTargetTableConfigCache(
			Map<String, TargetTableInfo> targetTableConfigCache) {
		ConfigCache.targetTableConfigCache = targetTableConfigCache;
	}
	

}
