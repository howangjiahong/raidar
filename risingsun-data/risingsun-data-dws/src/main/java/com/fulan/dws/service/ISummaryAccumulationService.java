package com.fulan.dws.service;

import java.io.Serializable;

import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dws.model.SummaryDealVO;

public interface ISummaryAccumulationService extends Serializable{
	/**
	 * 执行汇总操作
	 * @param physicalRecord
	 */
	//public void accumulationProcess(SavePhysicalRecordVO record);
	/**
	 * 正向计算
	 * @param dealVo
	 * @param targetTableInfo
	 */
	//public void accumulationProcess(SummaryDealVO dealVo,TargetTableInfo targetTableInfo,SavePhysicalRecordVO record);
	public void summaryProcess(SavePhysicalRecordVO record);
	/**
	 * 本方法主要用于 dws反向写入DWD 再写入DWS的操作
	 * @param requestPhysicalRecord
	 * @param accumulationRecord
	 */
	//public void accumulationProcess_dws_dwd_dws(SavePhysicalRecordVO record);
}
