package com.fulan.dws.service;

import java.io.Serializable;
import java.util.List;

import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dws.model.SummaryDealVO;
import com.fulan.dws.model.SummaryRecord;

public interface ISummaryFollbackService extends Serializable{
	/**
	 * 进行汇总数据回退操作
	 * @param dealVo
	 */
//	public void summaryFallbackProcess(SavePhysicalRecordVO record);
//	public void summaryFallbackProcess(List<SavePhysicalRecordVO> recordList);
	/**
	 * 删除对象执行回退操作
	 * @param physicalList
	 */
	//public void summaryFallbackProcess_delete(List<PhysicalRecord> physicalList);
	/**
	 * 争对单个汇总表进行回退
	 * @param summaryRecord
	 * @param record
	 * @param targetTableInfo
	 */
	public void fallback_singleSummary(SummaryRecord summaryRecord,SavePhysicalRecordVO record,TargetTableInfo targetTableInfo);
}
