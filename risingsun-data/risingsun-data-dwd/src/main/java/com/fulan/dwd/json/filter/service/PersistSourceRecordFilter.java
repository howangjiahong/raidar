package com.fulan.dwd.json.filter.service;


import com.fulan.ods.model.PersistSourceRecord;

public interface PersistSourceRecordFilter {
	
	/**
	 * 根据过滤条件，判断是否复合过滤条件
	 * @param record
	 * @return
	 */
	public boolean executeFilter(PersistSourceRecord record);

}
