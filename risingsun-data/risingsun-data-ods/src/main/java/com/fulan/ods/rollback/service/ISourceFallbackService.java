package com.fulan.ods.rollback.service;

import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fulan.ods.model.SourceRecord;

/**
 * source表的回退操作
 * @author Administrator
 *
 */
public interface ISourceFallbackService extends Serializable{
	/**
	 * 获取source表对应的关键字段
	 * @param sysCode 系统号
	 * @param tableName 表名
	 * @return
	 */
	public Set<String> getKeyFields(String sysCode, String tableName);
	/**
	 * 创建source层的回退对象
	 * @param sourceRecord
	 * @return
	 */
	public List<SourceRecord> createFallbackObject(SourceRecord sourceRecord,Set<String> keyfileds);
	/**
	 * 保存source层的回退对象
	 * @param sourceRecord
	 */
	public boolean saveFallbackObject(SourceRecord sourceRecord);
	/**
	 * 比较关键字段是否发生变化
	 * @param sysCode 系统号
	 * @param tableName 表名
	 * @param valueMap  比较值MAP
	 * @param valueMapInDB 比较值MAP
	 * @param keyFields 关键字段
	 * @return
	 */
	public boolean keyFieldComparison(String sysCode,String tableName,Map<String,String> valueMap, Map<String,String> valueMapInDB,Set<String> keyFields);
	/**
	 * 查询数据的回退标记
	 * @param sourceRecord
	 * @return
	 */
	public long getFallbackSign(SourceRecord sourceRecord);
	/**
	 * 设置fallback 标记
	 * @param requestRecord  发起fallback操作的对象-请求的数据
	 * @param fallbackRecord 用来回退的对象
	 * @return
	 */
	public boolean setFallbackSign(SourceRecord requestRecord,SourceRecord fallbackRecord);
}
