package com.fulan.dws.where;

import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dws.exception.SummaryErrorUtil;
import com.fulan.dws.model.SummaryRecord;
/**
 * Dws层的过滤处理
 * @author Administrator
 *
 */
public class SummaryWhere {
	public static boolean excute(SummaryRecord summaryRecord,TargetTableInfo dwsTargetInfo){
		try{
			String physicalOperationType=summaryRecord.getIndbPhysicalOperationType();
			if(!StringUtil.isEmpty(physicalOperationType)&&physicalOperationType.equals("D")){
				/**
				 * 如果物理表是删除状态表示不满足过滤条件
				 */
				return false;
			}
			DefaultSummaryConditionFilter filter=new DefaultSummaryConditionFilter(dwsTargetInfo.getWhere());
			return filter.executeFilter(summaryRecord);
		}catch (Exception ex){
			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "SummaryWhere", "SUMMARY-ERROR-1003", null, ex, "");
			return false;
		}
	}
}
