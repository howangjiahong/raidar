package com.fulan.ods.model;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.model.BaseModel;
import com.fulan.core.base.util.StringHelper;
import com.fulan.core.base.util.StringUtil;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.enumeration.TableTypeEnum;
import com.fulan.ods.handler.service.ISourceSpecialHandler;
import com.fulan.ods.handler.service.SourceSpecialHandlerFactory;
import com.fulan.ods.source.config.cache.SourceTableConfigCache;
import com.fulan.ods.source.config.model.SourceTableConfig;
import com.fulan.ods.source.config.model.SourceTableIndexConfig;
import com.fulan.ods.source.config.model.SourceTableSpecialConfig;
import com.fulan.ods.source.config.model.SourceTableSpecialHandlerConfig;
import com.fulan.ods.util.CreateRowkey;
import com.fulan.ods.util.SourceTableNameUtil;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * SourceRecord的抽象父类
 * 用于隐藏创建SourceRecord对象部分工具方法，简化SourceRecord类的长度，
 * @author Administrator
 *
 */
public class AbstractSourceRecord extends BaseModel{
	
	private IBaseDao baseHBaseDaoImpl=new BaseHBaseDaoImpl();
	/**
	 * 在做特殊处理前对原值进行备份处理
	 * @param
	 * @return col_orignal:原值
	 */
	
	protected Map<String,String> backupOrigianlValue(String sourceSystem,String tableName,Map<String,String> columnMap){
		Map<String,String> oriValueMap=new HashMap<String,String>();
		SourceTableSpecialConfig tableSpecialConfig = SourceTableConfigCache
				.getSourceTableSpecialConfig(sourceSystem, tableName);
		if(tableSpecialConfig==null){
			return oriValueMap;
		}

		/**
		 * 非正常格式字段时间格式化字段保存
		 */
		SourceTableSpecialHandlerConfig[] configArr=tableSpecialConfig.getSpecialConfigs();
		if(configArr!=null) {
			for (SourceTableSpecialHandlerConfig config : configArr) {
				if (config == null || config.getCols() == null) {
					continue;
				}
				String handlerName = config.getHandlerName();
				if ("irregularDateformat".equals(handlerName)) {
					for (int i = 0; i < config.getCols().length; i = i + 3) {
						List<String> illregulardateCols = Arrays.asList(config.getCols()[i]);
						for (String col : illregulardateCols) {
							oriValueMap.put(col + Constants.SUFFIX_ORIGNAL, columnMap.get(col));
						}
					}
				}
				for (String col : config.getCols()) {
					oriValueMap.put(col + Constants.SUFFIX_ORIGNAL, columnMap.get(col));
				}

				/**
				 * 如有配置中handel处理的其他字段源值需要保存，在此添加 --lee
				 */
			}
		}
		return oriValueMap;
	}
	/**
	 * 对需要进行标准化处理的字段进行标准化处理
	 * @return
	 */
	protected Map<String,String> standardizationValue(String sourceSystem,String tableName,Map<String,String> columnMap){
		Map<String,String> staValueMap=new HashMap<String,String>();
		SourceTableSpecialConfig tableSpecialConfig = SourceTableConfigCache
				.getSourceTableSpecialConfig(sourceSystem, tableName);
		if (tableSpecialConfig != null) {
			for (SourceTableSpecialHandlerConfig config : tableSpecialConfig.getSpecialConfigs()) {
				ISourceSpecialHandler handler = SourceSpecialHandlerFactory.getSpecialHandler(config.getHandlerName());
				if (handler == null) {
					throw new BusinessException("JSONCONFIG-1008", new String[]{sourceSystem, tableName, config.getHandlerName()});
				}
				try {
					//时间格式化、枚举值转化  注意,因为handler1和handler2都需处理col1,hadnler1处理完毕后,handler2需在handler1处理的基础上继续处理 wz
					handler.execute(config, columnMap);
				} catch (Exception ex) {
					throw new BusinessException("JSONCONFIG-1011", new String[]{sourceSystem, config.getHandlerName(), BusinessException.getErrorMessage(ex)});
				}
			}


		}
		return staValueMap;
	}

	/**
	 * 创建索引数据
	 * @param sourceRecord
	 * @param transferColMap
	 * @return
	 */
	protected Map<String,PersistSourceRecord> createIndex(SourceRecord sourceRecord,Map<String, String> transferColMap){
		return this.createIndex(sourceRecord.getSourceSystem(), sourceRecord.getTableName(), sourceRecord.getRowkey(), transferColMap);
	}
	protected Map<String,PersistSourceRecord> createIndex(String sysCode,String tableName,String sourceRowkey,Map<String, String> transferColMap){
		Map<String, PersistSourceRecord> indexMap = new HashMap<>();
		SourceTableConfig tableConfig = SourceTableConfigCache.getSourceTableConfig(sysCode,
				tableName);
		for (SourceTableIndexConfig index : tableConfig.getIndexTables()) {
			// 判断：当索引字段有不能为空字段时，如果字段值为空，不创建索引
			if (index.getNotnullCols() != null && index.getNotnullCols().length > 0) {
				String[] colValues = getColumnValues(transferColMap,index.getNotnullCols());
				if (StringHelper.isContainsBlankElement(colValues)) {
					continue;
				}
			}
			String indexAlis = index.getAlias();
			// 判断：当所有索引字段值有一个为空时，不创建索引
			String[] colValues = getColumnValues(transferColMap,index.getKeyCols());
			if (colValues.length == index.getKeyCols().length) {
				if (StringHelper.isContainsNotBlankElement(colValues)) {
					PersistSourceRecord indexPersistSourceRecord = new PersistSourceRecord(sysCode,tableName,sourceRowkey,indexAlis,transferColMap,TableTypeEnum.SOURCE_INDEX);
					indexMap.put(indexAlis,indexPersistSourceRecord);
				} else {
					continue;
				}
			} else {
				continue;
			}
		}
		return indexMap;
	}
	/**
	 * 创建rowkey
	 * @param oriMessage 
	 * @param transferColMap:做过数据标准化处理的map 为SourceRecord.transferColMap,后续用这个Map中的值进行索引创建
	 * @return 返回rowkey 如果主键的组成字段包含空值直接返回空字符串
	 */
	protected String createRowkey(String sourceSystem,String tableName,Map<String, String> transferColMap){

		SourceTableConfig sourceTableConfig = SourceTableConfigCache.getSourceTableConfig(sourceSystem,
				tableName);
		String[] columnValues = getColumnValues(transferColMap, sourceTableConfig.getRowkeyCols());
		for(String colValue:columnValues){
			if(StringUtil.isEmpty(colValue)){
				return "";
			}
		}
		return CreateRowkey.getRowkey(sourceSystem,tableName,sourceTableConfig.getRowkeyCols(),columnValues);
	}

	

	/**
	 * 查询在库的数据状态
	 * @return
	 */
	protected Map<String,String> queryInDBDataInfo(String sysCode,String tableName,String rowkey){
		String HbaseTableName = SourceTableNameUtil.getSourceHBaseTableName(sysCode, tableName);//Constants.SOURCE_PARTION + sysCode + Constants.SPLIC_TOPIC + tableName;
		Map<String, String> transMap = baseHBaseDaoImpl.getRowMapByRowkey(HbaseTableName, rowkey);
		return transMap;
	}


	public String[] getColumnValues(Map<String, String> transferColMap,String[] cols) {
		String[] result = new String[cols.length];
		int i = 0;
		for (String col : cols) {
			result[i++] = transferColMap.get(col);
		}
		return result;
	}
}
