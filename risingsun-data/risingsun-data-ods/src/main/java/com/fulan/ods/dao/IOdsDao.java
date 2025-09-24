package com.fulan.ods.dao;

import java.util.List;

import org.apache.hadoop.hbase.filter.FilterList;

import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.DaoCompareOp;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;

public interface IOdsDao extends IBaseDao{
	/**
	 * 回退index数据
	 * @param persistSourceRecord
	 * @param ttl
	 * @return
	 * 参考PersistSourceRecordDaoImpl.batchSaveRecordWithTTL
	 */
	public boolean saveFallbackIndex(PersistSourceRecord persistSourceRecord, Long ttl);
	/**
	 * 保存sourceRecord的数据
	 * @param source
	 * @return
	 */
	public boolean saveSourceRecord(SourceRecord requestSourceRecord,PersistSourceRecord source);
	/**
	 * 修改index的值
	 * @param sourceIndex 待保存的数据
	 * @param daoCompareOp SCN号比较的依据
	 * @param ttl 数据修改时间
	 * @return
	 */
	public boolean updateSourceIndex(PersistSourceRecord sourceIndex,DaoCompareOp daoCompareOp,Long ttl);
	/**
	 * 保存index的值
	 * @param sourceIndex
	 * @param ttl
	 * @return
	 */
	public boolean insertSourceIndex(PersistSourceRecord sourceIndex,Long ttl);
	/**
	 * 根据关联关系查询SourceRecord的在库数据
	 * @param systemCode 系统号
	 * @param tableName  表名
	 * @param colNames   字段名
	 * @param colValues  字段值
	 * @return
	 */
	public PersistSourceRecord findSourceByRelationColInfo(String systemCode,String tableName,String[] colNames,String[] colValues);
	/**
	 * 查询索引表
	 * @param sourceSystem 系统号
	 * @param tableName 表名
	 * @param indexAlias 索引表别名
	 * @param rowkeyPri scan的rowkey前缀
	 * @param filterList 过滤条件 可以为空
	 * @return
	 */
	public List<PersistSourceRecord> findPersitSourceRecordByIndex(String sourceSystem, String tableName,
            String indexAlias, String rowkeyPri,FilterList filterList);
}
