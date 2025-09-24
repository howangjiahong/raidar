package com.fulan.dwd.json.filter.service;


import com.fulan.dwd.model.PhysicalRecord;

/**
 * 对目标物理表级别的Condition过滤条件的处理
 * @author Administrator
 *
 */
public interface PhysicalConditionFilter {
	public boolean executeFilter(PhysicalRecord record);
	public boolean executeFilterNotExistCustId(PhysicalRecord record);
}
