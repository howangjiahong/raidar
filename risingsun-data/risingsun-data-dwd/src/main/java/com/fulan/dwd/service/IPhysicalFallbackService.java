package com.fulan.dwd.service;

import java.io.Serializable;
import java.util.List;
import java.util.Set;

import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.ods.model.SourceRecord;

/**
 * 物理表的相关回退操作
 * @author Administrator
 *
 */
public interface IPhysicalFallbackService extends Serializable{
	/**
	 * 根据物理表的配置获取source表对应的关键字段
	 * 此方法主要用于回退流程，
	 * 主要从物理表配置中提取核心字段（主键组成，过滤条件，where条件）
	 * @param sysCode 系统号
	 * @param tableName 表名
	 * @return
	 */
	public Set<String> getKeyFields(String sysCode,String tableName);
	/**
	 * 物理表的回退对象
	 * @param sourceRecordList
	 * @return
	 */
	public List<PhysicalRecord> physicalFallbackPorcess(List<SourceRecord> sourceRecordList);
	
}
