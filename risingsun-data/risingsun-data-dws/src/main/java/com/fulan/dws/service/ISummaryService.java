package com.fulan.dws.service;

import java.io.Serializable;
import java.util.List;

import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;

public interface ISummaryService extends Serializable{
	/**
	 * 处理保存物理表成功的数据
	 * @param physicalRecordList
	 */
	public void summaryProccessList(List<PhysicalRecord> physicalRecordList);
	/**
	 * 逆向回退操作
	 * @param physicalRecord
	 */
	public void summaryFallbackProcess(PhysicalRecord physicalRecord);
	
	/**
	 * 回退汇总层的数据
	 * @param physicalRecordList
	 */
	public void summaryFallbackProcess(List<PhysicalRecord> physicalRecordList);
	
	//public void summaryProccess(PhysicalRecord requestPhysicalRecord, PersistPhysicalRecord physicalRecordIndb,TargetTableInfo targetTableInfo);
	
	/**
	 * 根据在库的物理数据进行回退操作
	 * @param indbPhyscialRecord
	 * @param targetScnName
	 * @param targetScnValue
	 * @param requestPhysicalRecord 此对象可能与indbPhyscialRecord不是同一个物理数据
	 */
	public void summaryFallbackProcess(PersistPhysicalRecord indbPhyscialRecord,String targetScnName,String targetScnValue,PhysicalRecord requestPhysicalRecord);
	/**
	 * 
	 * @param physicalRecordInd
	 * @param requestPhysicalRecord 主要 此对象可能与在库的对象不是同一条数据,甚至不是同一张表
	 */
	public void summaryProccess(PersistPhysicalRecord physicalRecordIndb,PhysicalRecord requestPhysicalRecord);
}
