package com.fulan.ods.model;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.model.BaseModel;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.constants.JsonParsingConstants;
import com.fulan.ods.enumeration.TableTypeEnum;
import com.fulan.ods.source.config.cache.SourceTableConfigCache;
import com.fulan.ods.source.config.model.SourceTableConfig;

import org.apache.commons.lang.StringUtils;

import scala.collection.immutable.Stream;

import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;

/**
 * 持久化的贴源记录 需要重写hashcode及equals方法，通过getRowKey比较，确保在缓存时，数据不重复 TODO
 * 
 * @author dave
 *
 */
public class PersistSourceRecord extends AbstractPersistSourceRecord {
	private final IBaseDao baseHBaseDaoImpl=new BaseHBaseDaoImpl();

	private static final long serialVersionUID = 86176736475324040L;
    private String sourceSystem;
	private String tableName;
	/**
	 * source表的主键
	 */
	private String sourceTableName;
	private String rowKey;
	private TableTypeEnum tableType;
	private Map<String,String> prepareSaveColsMap = new HashMap<String,String>();
	private PersistSourceRecord persistSourceRecordInDb;
	/**
	 * 保存索引需要的字段
	 */
	private Map<String,String> indexSaveColsMap=new HashMap<String,String>();

	/**
	 * 根据当前请求的source数据构建persistSourceReocrd
	 * @param sourceRecord 当前请求的source数据
	 * wz
	 */
	public PersistSourceRecord(SourceRecord sourceRecord){
		this.sourceSystem=sourceRecord.getSourceSystem().toUpperCase();
		this.tableName = sourceRecord.getTableName().toUpperCase();
		this.rowKey = sourceRecord.getRowkey();
		this.prepareSaveColsMap.putAll(sourceRecord.getTransferColMap());
		this.tableType=TableTypeEnum.SOURCE;
		// TODO: 2020/9/1
		this.addColVal(Constants.ETL_CRT_TM,getCrt_Tm());
		this.addColVal(Constants.ETL_UPD_TM, DateUtil.DateToString(new Date(),DateUtil.DEFAULT_DATE_FORMAT));
	}
	/**
	 * 创建当前index的persistSourceRecord
	 * wz
	 */
	public PersistSourceRecord(String sourceSystem,String sourceTableName,String sourceRowKey,String indexAlias,Map<String,String> columnInDbMap,TableTypeEnum tableTypeEnum) {
		this.sourceSystem=sourceSystem;
		this.tableName=sourceTableName;
		this.prepareSaveColsMap.putAll(columnInDbMap);
		this.rowKey= this.getIndexRowkey(sourceRowKey,indexAlias);
		this.tableType = tableTypeEnum;
		this.tableName = this.tableName + Constants.SPLIC_TABLENAME + indexAlias;
		this.sourceTableName=sourceTableName;
		String etlCrtTm=this.getIndexEtlCrtTm();
		this.addColVal(Constants.ETL_CRT_TM,etlCrtTm);
		this.addColVal(Constants.ETL_UPD_TM, DateUtil.DateToString(new Date(),DateUtil.DEFAULT_DATE_FORMAT));
		
		this.addIndexVal(Constants.ETL_CRT_TM, etlCrtTm);
		this.addIndexVal(Constants.ETL_UPD_TM, DateUtil.DateToString(new Date(),DateUtil.DEFAULT_DATE_FORMAT));
		this.addIndexVal("source_key", sourceRowKey);
		this.addIndexVal(Constants.SCN, this.getColVal(Constants.SCN));
		this.addIndexVal(Constants.OPER_TYPE, this.getColVal(Constants.OPER_TYPE));
		this.addIndexVals(this.getIndexRowkeyColMap(sourceRowKey, indexAlias));
		this.addIndexVal(Constants.EFFECTIVE, "1");
		
		/**
		 * 大地要求添加的技术字段
		 */
		this.addIndexVal(Constants.UPD_SYS, this.getSourceSystem());
		this.addIndexVal(Constants.ETL_JOB, "");
		this.addIndexVal(Constants.ETL_SRC, "");
		this.addIndexVal(Constants.ETL_STAT_CD, this.getColVal(Constants.ETL_STAT_CD));
	}


	/**
	 * 基于在库的source数据构建persistSourceRecord
	 * @param sourceSystem 系统号
	 * @param tableName 表名
	 * @param rowKey 主键
	 * @param columnInDbMap 字段集合
	 * @param tableTypeEnum 表类型
	 *wz
	 */
	public PersistSourceRecord(String sourceSystem,String tableName,String rowKey,Map<String,String> columnInDbMap,TableTypeEnum tableTypeEnum){
		this.sourceSystem=sourceSystem.toUpperCase();
		this.tableName=tableName.toUpperCase();
		this.rowKey=rowKey;
		this.tableType=tableTypeEnum;
		this.prepareSaveColsMap.putAll(columnInDbMap);
	}

	public String getIndexRowkey(String sourceKey,String indexAlias) {
		SourceTableConfig tableConfig = SourceTableConfigCache.getSourceTableConfig(this.getSourceSystem(),
				this.getTableName());
		StringBuilder sb = new StringBuilder();
		sb.append(this.getMd5Pri(tableConfig.getIndexConfig(indexAlias).getMd5Cols()))
				.append(Constants.ROWKEY_DEMILITER);
		sb.append(StringUtils.join(this.getColumnValues(tableConfig.getIndexConfig(indexAlias).getKeyCols()),
				Constants.ROWKEY_DEMILITER));
		sb.append(Constants.ROWKEY_DEMILITER+sourceKey);
		return sb.toString();
	}
	/**
	 * 返回创建index所需要的字段
	 * @param sourceKey
	 * @param indexAlias
	 * @return
	 */
	public Map<String,String> getIndexRowkeyColMap(String sourceKey,String indexAlias){
		SourceTableConfig tableConfig = SourceTableConfigCache.getSourceTableConfig(this.getSourceSystem(),
				this.getSourceTableName());
		String[] colNames=tableConfig.getIndexConfig(indexAlias).getKeyCols();
		Map<String,String> map=new HashMap<String,String>();
		for(String colName:colNames){
			map.put(colName, this.getColVal(colName));
		}
		return map;
	}
	public String[] getColumnValues(String[] cols) {
		String[] result = new String[cols.length];
		int i = 0;
		for (String col : cols) {
			result[i++] = this.prepareSaveColsMap.get(col);
		}
		return result;
	}

	public String getMd5Pri(String[] cols) {
		String key = StringUtils.join(this.getColumnValues(cols), Constants.EMPTY_STR);
		try {
			return Md5Utils.md5(key).substring(0, 6);
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}


	public String getSourceSystem() {
		return sourceSystem;
	}

	public void setSourceSystem(String sourceSystem) {
		this.sourceSystem = sourceSystem;
	}

	public String getTableName(){
		return this.tableName;
	}
	
	public String getScn(){
		return this.getColVal(JsonParsingConstants.SCN);
	}
	public String getPriority(){
		return this.getColVal(JsonParsingConstants.PRIORITY);
	}

	public String getRowkey(){
		return this.rowKey;
	}



	public Map<String, String> getPrepareSaveColsMap() {
		return prepareSaveColsMap;
	}

	public void setPrepareSaveColsMap(Map<String, String> prepareSaveColsMap) {
		this.prepareSaveColsMap = prepareSaveColsMap;
	}

	public String getColVal(String colName){
		if(this.prepareSaveColsMap==null||this.prepareSaveColsMap.isEmpty()){
			return "";
		}
		if(StringUtil.isEmpty(colName)){
			return "";
		}
		String value=this.prepareSaveColsMap.get(colName);
		if(StringUtil.isEmpty(value)){
			value=this.prepareSaveColsMap.get(colName.toLowerCase());
		}
		if(StringUtil.isEmpty(value)){
			value="";
		}
		return value;
	}
	
	public void addColVal(String colName,String colValue){
		this.prepareSaveColsMap.put(colName, colValue);
	}
	public void addIndexVal(String colName,String colValue){
		this.indexSaveColsMap.put(colName, colValue);
	}
	public void addIndexVals(Map<String,String> map){
		this.indexSaveColsMap.putAll(map);
	}
	public TableTypeEnum getTableType(){
		return this.tableType;
	}

	public void setTableType(TableTypeEnum tableType) {
		this.tableType = tableType;
	}

	/**
	 * 查询source在库的数据
	 * @return
	 */
	public PersistSourceRecord getSourceIndb() {
		String HbaseTableName = this.getHBaseTableName();
		Map<String, String> columnMapInHbase = baseHBaseDaoImpl.getRowMapByRowkey(HbaseTableName, rowKey);
		if (columnMapInHbase == null || columnMapInHbase.isEmpty()) {
			return null;
		}
		return new PersistSourceRecord(sourceSystem, tableName,rowKey,columnMapInHbase, TableTypeEnum.SOURCE);
	}
	/**
	 * 查询index在库的状态
	 * @return
	 */
	public PersistSourceRecord getIndexIndb(){
		String HbaseTableName = this.getIndexHBaseTableName();
		Map<String, String> columnMapInHbase = baseHBaseDaoImpl.getRowMapByRowkey(HbaseTableName, rowKey);
		if (columnMapInHbase == null || columnMapInHbase.isEmpty()) {
			return null;
		}
		return new PersistSourceRecord(sourceSystem, tableName,rowKey,columnMapInHbase, TableTypeEnum.SOURCE_INDEX);
	}
	
	public void setPersistSourceRecordInDb(PersistSourceRecord persistSourceRecordInDb) {
		this.persistSourceRecordInDb = persistSourceRecordInDb;
	}

	 

	/**
	 * 1.获取在库数据
	 * 2.在库数据为空  创建时间赋值为当前时间
	 * 3.在库数据不为空，创建时间赋值为在库数据的创建时间
	 * @return
	 */
	public String getCrt_Tm(){
		PersistSourceRecord persistSourceRecord = this.getSourceIndb();
		String crt_tm = "";
		if (persistSourceRecord!=null){
			Map<String, String> colMap = persistSourceRecord.getPrepareSaveColsMap();
			crt_tm = colMap.get(Constants.ETL_CRT_TM);
		}else{
			crt_tm = DateUtil.DateToString(new Date(),DateUtil.DEFAULT_DATE_FORMAT);
		}
		return crt_tm;
	}
	/**
	 * 提取index表在库的etl_crt_tm时间
	 * @return
	 */
	public String getIndexEtlCrtTm(){
		PersistSourceRecord persistSourceRecord = this.getIndexIndb();
		String crt_tm = "";
		if (persistSourceRecord!=null){
			Map<String, String> colMap = persistSourceRecord.getPrepareSaveColsMap();
			crt_tm = colMap.get(Constants.ETL_CRT_TM);
		}else{
			crt_tm = DateUtil.DateToString(new Date(),DateUtil.DEFAULT_DATE_FORMAT);
		}
		return crt_tm;
	}
	/**
	 * 获取hbase的表名 索引表
	 * @return
	 */
	public String getIndexHBaseTableName(){
		String tableName = Constants.INDEX_PARTION + "IDX_"+this.getSourceSystem().toUpperCase() + Constants.SPLIC_TOPIC + this.getTableName();
		return tableName;
	}
	/**
	 * 获取hbase的表名 source表
	 * @return
	 */
	public String getHBaseTableName(){
		String tableName=Constants.SOURCE_PARTION + this.getSourceSystem().toUpperCase() +Constants.SPLIC_TOPIC +this.getTableName();
		return tableName;
	}
	public Map<String, String> getIndexSaveColsMap() {
		return indexSaveColsMap;
	}
	public void setIndexSaveColsMap(Map<String, String> indexSaveColsMap) {
		this.indexSaveColsMap = indexSaveColsMap;
	}
	public String getSourceTableName() {
		return sourceTableName;
	}
	public void setSourceTableName(String sourceTableName) {
		this.sourceTableName = sourceTableName;
	}
	public String getTableInfo_brief(){
		StringBuffer sb=new StringBuffer("");
		sb.append(" :"+this.getTableName()+":"+this.getRowkey()+":"+this.getScn());
		return sb.toString();
	}
}
