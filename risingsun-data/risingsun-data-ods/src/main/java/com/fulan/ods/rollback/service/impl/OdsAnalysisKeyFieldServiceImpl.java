package com.fulan.ods.rollback.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.SystemUtil;
import com.fulan.ods.source.config.cache.SourceTableConfigCache;
import com.fulan.ods.source.config.model.SourceTableConfig;
import com.fulan.ods.source.config.model.SourceTableIndexConfig;
//import delete.PersonConfig;
import org.apache.commons.lang3.StringUtils;

import java.io.Serializable;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Properties;
import java.util.HashMap;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.Collections;




/**
 * ODS层分析关键字段
 * @author Administrator
 *
 */
public class OdsAnalysisKeyFieldServiceImpl implements Serializable {
	// max表的source表名 例:SYS0003_POLICY
	private static final String[] MAX_SOURCE_TABLENAME = SystemUtil.getMaxSourceTablename().split(",");
	//max表的表命 例如:SYS0003_MAX_POLICY
	private static final String[] MAX_TABLENAME = SystemUtil.getMaxTablename().split(",");


	/**
	 * 比较Sourec层的关键字段是否发生变化，如果发生变化返回true  没有发生变化返回false
	 * @param sysCode 系统号
	 * @param tableName tableName表名
	 * @param valueMap 请求的值
	 * @param valueMapInDB 在库的值
	 * @return 比较结果 true-->一致
	 * wz
	 */
	public boolean keyFieldComparison(String sysCode, String tableName, Map<String,String> valueMap, Map<String,String> valueMapInDB){
		Set<String> keyFields=new HashSet<>();
		/*
		 * 获取关键字段
		 */
		keyFields.addAll(getSourceConfigKeyField(sysCode,tableName));
		keyFields.addAll(getSystemConfigKeyField(sysCode,tableName));
		/*
		 * 比较关键字段是否发生变更
		 */
		if (valueMapInDB == null || valueMap == null || (valueMap.isEmpty() && valueMapInDB.isEmpty()) ) {
			return false;
		}
		if (!keyFields.isEmpty()) {
			for (String field : keyFields) {
				String column1 = valueMap.get(field);
				String column2 = valueMapInDB.get(field);
				column1 = (column1 != null ? column1 : "");
				column2 = (column2 != null ? column2 : "");
				//此处注意 srcID_custID不能作为回退的关键字段 因为它里面包含scn wz
				if (!column1.equals(column2) && !field.equalsIgnoreCase("srcID_custID")) {
					//PrintLogUtil.println(">>>>>>>>>>>>>>>>>>>>>field:" + field + "::::column1=" + column1 + ";column2=" + column2);
					return true;
				}
			}
		}
		return false;
	}


	/**
	 * 获取ods层配置的关键字段，主要读取SYS00XX_SOURCE_CONFIG配置文件
	 * 提取SOURCE表的KEY和SOURCE_INDEX表的KEY
	 * 这里暂时不提取 CUST的三要素(后续需要扩展)
	 * @param sysCode 系统号
	 * @param tableName 表名
	 * @return 关键字段集合
	 */
	private Set<String> getSourceConfigKeyField(String sysCode,String tableName){
		Set<String> resultSet = new HashSet<>();
		if (StringUtils.isBlank(sysCode) || StringUtils.isBlank(tableName)) {
			return resultSet;
		}
		SourceTableConfig sourceTableConfig = SourceTableConfigCache.getSourceTableConfig(sysCode, tableName);
		if (sourceTableConfig == null || sourceTableConfig.getTableName().isEmpty()) {
			return resultSet;
		}
		// 获取index的key
		for (List<String> indexs:getIndexKey(sysCode, tableName,sourceTableConfig).values()) {
			resultSet.addAll(indexs);
		}
		// 获取max主键字段
		for (List<String> maxKeys:getMaxRowKey(sysCode, tableName).values()) {
			resultSet.addAll(maxKeys);
		}
		// max 的过滤字段 和 其主键
		for (List<String> filters:getMaxFilter(sysCode, tableName).values()) {
			resultSet.addAll(filters);
		}
		// 获取客户的三要素及srcId
//		for (List<String> person:getPersonKey(sourceTableConfig).values()) {
//			resultSet.addAll(person);
//		}
		return resultSet;
	}
	/**
	 * 从配置Keyfield-system-config.properties中提取 特殊指定的关键字段
	 * @param sysCode 系统号
	 * @param tableName 表名
	 * @return
	 * 参考ParsingKeyAttributesServiceImpl.getKeyFieldSystemConfig
	 */
	// TODO: 2020/8/23 现有的spark配置中无该配置  且读取工具无该配置读取 wz
	private Set<String> getSystemConfigKeyField(String sysCode,String tableName){
		Set<String> keyFieldSet = new HashSet<>();
		Properties properties = SystemUtil.getKeyFieldSysConfig();
		if (properties == null) {
			return keyFieldSet;
		}
		String keyField = properties.getProperty(tableName);
		if (StringUtils.isNotBlank(keyField)) {
			if (!keyField.contains(",")) {
				keyFieldSet.add(keyField);
			} else {
				String[] keyFields = keyField.split(",");
				keyFieldSet.addAll(Arrays.asList(keyFields));
			}
		}
		return keyFieldSet;
	}

	/**
	 * 获取source配置中索引的主键字段
	 * @param sysCode 系统号
	 * @param tableName 表名
	 * @param sourceTableConfig source表配置
	 * @return Map<String, List<String>> Key-->source表名,例如:SYS0003_POLICY; List<String>-->主键字段集合
	 * wz
	 */
	public Map<String, List<String>> getIndexKey(String sysCode, String tableName,SourceTableConfig sourceTableConfig) {
		Map<String, List<String>> indexMap = new HashMap<>();
		for (SourceTableIndexConfig sourceTableIndexConfig : sourceTableConfig.getIndexTables()) {
			String alias = sysCode + Constants.SPLIC_TOPIC + tableName + Constants.SPLIC_TOPIC+sourceTableIndexConfig.getAlias();
			String[] index_key = sourceTableIndexConfig.getKeyCols();
			indexMap.put(alias, Arrays.asList(index_key));
		}
		return indexMap;
	}

	/**
	 * 获取max的主键字段
	 * @param sysCode 系统号
	 * @param tableName 表名
	 * @return Map<String, List<String>> Key-->source表名,例如:SYS0003_POLICY; List<String>-->主键字段集合
	 * wz
	 */
	private Map<String, List<String>> getMaxRowKey(String sysCode, String tableName) {
		Map<String, List<String>> maxMap = new HashMap<>();
		if(tableName.startsWith("MAX_")){
			return maxMap;
		}
		String syscodeAndTablename = (sysCode+"_"+tableName).toUpperCase();
		// 非max的source表返回空map
		if(!Arrays.asList(MAX_SOURCE_TABLENAME).contains(syscodeAndTablename)){
			return maxMap;
		}
		// 一个source 对应多个 max_source
		ArrayList<String> maxTableNameList = new ArrayList<>();
		for (int i = 0; i < MAX_SOURCE_TABLENAME.length; i++) {
			if(syscodeAndTablename.equals(MAX_SOURCE_TABLENAME[i])){
				String maxTableName = MAX_TABLENAME[i];
				// 截去系统号
				maxTableName = maxTableName.substring(maxTableName.indexOf('_')+1);
				maxTableNameList.add(maxTableName);
			}
		}
		maxTableNameList.forEach(maxTableName->{
			SourceTableConfig sourceTableConfig = SourceTableConfigCache.getSourceTableConfig(sysCode, maxTableName);
			String[] maxKeyCols = sourceTableConfig.getRowkeyCols();
			List<String> maxList = new ArrayList<>();
			Collections.addAll(maxList, maxKeyCols);
			if (maxMap.get(sysCode+"_"+tableName)==null) {
				maxMap.put(sysCode+"_"+tableName,maxList);
			}else {
				List<String> strings = maxMap.get(sysCode + "_" + tableName);
				strings.addAll(maxList);
			}
		});
		return maxMap;
	}

	/**
	 * 获取max的过滤字段
	 * @param sysCode 系统号
	 * @param tableName 表名
	 * @return Map<String, List<String>> Key-->source表名,例如:SYS0003_POLICY; List<String>-->主键字段集合
	 * wz
	 */
	// TODO: 2020/8/23 此方法需重构 实现配置话 
	private Map<String, List<String>> getMaxFilter(String sysCode, String tableName) {
		Map<String, List<String>> maxMap = new HashMap<>();
		if(sysCode.equals("SYS0003") && (tableName.equals("MAX_POLICY") || tableName.equals("POLICY"))){
			maxMap.put("SYS0003_MAX_POLICY", Collections.singletonList("currentflag"));
		} else if(sysCode.equals("SYS0003") && (tableName.equals("MAX_POLICY_APPLYNO") || tableName.equals("POLICY"))){
			maxMap.put("SYS0003_MAX_POLICY",Arrays.asList("currentflag","policyno"));
		} else if(sysCode.equals("SYS0002") && (tableName.equals("MAX_POLICY_APPLYNO") || tableName.equals("P_PUBLIC_POLICY"))){
			maxMap.put("SYS0002_MAX_POLICY_APPLYNO", Collections.singletonList("policyno"));
		} else if(sysCode.equals("SYS0002") && (tableName.equals("MAX_POLICY_POLICYNO") || tableName.equals("P_PUBLIC_POLICY"))){
			maxMap.put("SYS0002_MAX_POLICY_POLICYNO",Arrays.asList("status","generateorder","policyno"));
		}
		return maxMap;
	}


	/**
	 * 获取人的三要素字段名字及srcCustId的字段
	 * @param sourceTableConfig source表配置
	 * @return Map<String, List<String>> Key-->source表名,例如:SYS0003_POLICY; List<String>-->主键字段集合
	 * wz
	 */
	// TODO: 2020/8/23 考虑该字段获取是在ODS层做,还是DWD层做
//	public Map<String, List<String>> getPersonKey(SourceTableConfig sourceTableConfig) {
//		Map<String, List<String>> personMap = new HashMap<>();
//		List<String> nameList = new ArrayList<>();
//		List<String> certNoList = new ArrayList<>();
//		List<String> certTypeList = new ArrayList<>();
//		List<String> srcCustIdList = new ArrayList<>();
//		for (PersonConfig personConfig : sourceTableConfig.getPersons()) {
//			nameList.add(personConfig.getNameCol());
//			certNoList.add(personConfig.getCertNoCol());
//			certTypeList.add(personConfig.getCertTypeCol());
//			// person 配置中的 srcCustId.idCols[]   三要素外的标志字段
//			// TODO: 2020/8/23 考虑srcCustId字段是否当关键字段处理
//			List<String> idcols=Arrays.asList(personConfig.getSrcCustId().getIdCols());
//			srcCustIdList.addAll(idcols);
//		}
//		personMap.put("name", nameList);
//		personMap.put("no", certNoList);
//		personMap.put("type", certTypeList);
//		personMap.put("srcId", srcCustIdList);
//		return personMap;
//	}
}

