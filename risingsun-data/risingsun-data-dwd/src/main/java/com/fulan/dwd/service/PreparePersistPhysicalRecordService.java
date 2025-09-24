package com.fulan.dwd.service;

import java.util.List;

import com.fulan.dwd.model.PhysicalRecord;

/**
 * 准备待保存的物理对象
 * 相关优先级覆盖逻辑实现此接口
 * @author Administrator
 *
 */
public interface PreparePersistPhysicalRecordService {
	/**
	 * 给物理对象生成待保存的PersistPhysicalRecord的对象，根据请求表来处理
	 * 目标字段由多个指段组成的如何处理(此问题未解决 TO_DO YHP)
	 * @param physicalRecord
	 */
	public void preparePersistPhysicalRecord(PhysicalRecord physicalRecord);
	/**
	 * 准备待保存的物理对象
	 * 1、设置每个物理对象的待保存的值，设置SCN号
	 * 2、生成整行数据，根据关联数据生成分行数据
	 * 3、设定对象的操作类型
	 * @param physicalRecordList
	 */
	public void preparePersistPhysicalRecord(List<PhysicalRecord> physicalRecordList);
}
