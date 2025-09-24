package com.fulan.dwd.relation.filter.service;

import com.fulan.dwd.relation.filter.model.RelationFilter;

import java.util.List;

public interface PersistSourceRecordRelationFilter {

	/**
	 * 根据过滤条件，判断是否复合过滤条件
	 * @param sourceSystem
	 * @param tableName
	 * @return
	 */
	public List<RelationFilter> executeFilter(String sourceSystem, String tableName);
}
