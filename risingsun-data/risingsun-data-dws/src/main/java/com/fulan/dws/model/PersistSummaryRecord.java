package com.fulan.dws.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
/**
 * 待保存的汇总层数据
 * @author Administrator
 *
 */
public class PersistSummaryRecord implements Serializable{
	private String tableName;
	private String rowkey;
	private Map<String,String> columnMap = new HashMap<String,String>();
	private Map<String,BigDecimal> accumlativeColMap=new HashMap<String,BigDecimal>(); 
	
	public PersistSummaryRecord(SummaryRecord summaryRecord){
		this.tableName=summaryRecord.getTableName();
		this.rowkey=summaryRecord.getRowkey();
		columnMap.putAll(summaryRecord.getBusinessColumnMap());
		columnMap.putAll(summaryRecord.getTechnicalColumnMap());
		accumlativeColMap.put(summaryRecord.getAccumulativeColName(), summaryRecord.getAccumulativeColValue());
	}

	public String getTableName() {
		return tableName;
	}

	public void setTableName(String tableName) {
		this.tableName = tableName;
	}

	public String getRowkey() {
		return rowkey;
	}

	public void setRowkey(String rowkey) {
		this.rowkey = rowkey;
	}

	public Map<String, String> getColumnMap() {
		return columnMap;
	}

	public void setColumnMap(Map<String, String> columnMap) {
		this.columnMap = columnMap;
	}

	public Map<String, BigDecimal> getAccumlativeColMap() {
		return accumlativeColMap;
	}

	public void setAccumlativeColMap(Map<String, BigDecimal> accumlativeColMap) {
		this.accumlativeColMap = accumlativeColMap;
	}
	
	
}
