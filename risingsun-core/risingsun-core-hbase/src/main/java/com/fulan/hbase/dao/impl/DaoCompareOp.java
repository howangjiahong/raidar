package com.fulan.hbase.dao.impl;

import org.apache.hadoop.hbase.CompareOperator;

import java.util.HashMap;
import java.util.Map;

/**
 * 入数据库的比较关键枚举值
 * 主要用于映射HBase的org.apache.hadoop.hbase.filter.CompareFilter.CompareOp
 * @author Administrator
 *
 */
public enum DaoCompareOp {
	EQUAL(CompareOperator.EQUAL),
	GREATER(CompareOperator.GREATER),
	GREATER_OR_EQUAL(CompareOperator.GREATER_OR_EQUAL),
	LESS(CompareOperator.LESS),
	LESS_OR_EQUAL(CompareOperator.LESS_OR_EQUAL),
	NO_OP(CompareOperator.NO_OP),
	NOT_EQUAL(CompareOperator.NOT_EQUAL);
	
	private CompareOperator value;

	
	private DaoCompareOp(CompareOperator compareOperator){
		this.value = compareOperator;
	}

	public CompareOperator getValue() {
		return value;
	}

	
}
