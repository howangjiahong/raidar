package com.fulan.dws.model;

import com.fulan.core.base.model.BaseModel;
import com.fulan.dwd.util.PhysicalTableNameUtil;
import com.fulan.dws.util.SummaryTableNameUtil;

/**
 * 用于汇总计算的实体对象
 * @author Administrator
 *
 */
public class SummaryAccumulationVO extends BaseModel{

	private static final long serialVersionUID = 4525510013767456265L;
	/**
	 * 汇总表名
	 */
	private String summaryTableName;
	/**
	 * 汇总表主键
	 */
	private String summaryRowKey;
	/**
	 * 参与汇总的字段名
	 */
	private String summaryColName;
	/**
	 * 物理表名
	 */
	private String physicalTableName;
	/**
	 * 物理表主键
	 */
	private String physicalRowKey;
	
	public SummaryAccumulationVO(){
		
	}
	
	public SummaryAccumulationVO(String summaryTableName,String summaryRowKey,String summaryColName,String physicalTableName,String physicalRowKey){
		this.summaryTableName=summaryTableName;
		this.summaryRowKey=summaryRowKey;
		this.summaryColName=summaryColName;
		this.physicalTableName=physicalTableName;
		this.physicalRowKey=physicalRowKey;
	}
	public String getSummaryTableName() {
		return summaryTableName;
	}

	public void setSummaryTableName(String summaryTableName) {
		this.summaryTableName = summaryTableName;
	}

	public String getSummaryRowKey() {
		return summaryRowKey;
	}

	public void setSummaryRowKey(String summaryRowKey) {
		this.summaryRowKey = summaryRowKey;
	}

	public String getSummaryColName() {
		return summaryColName;
	}

	public void setSummaryColName(String summaryColName) {
		this.summaryColName = summaryColName;
	}

	public String getPhysicalTableName() {
		return physicalTableName;
	}

	public void setPhysicalTableName(String physicalTableName) {
		this.physicalTableName = physicalTableName;
	}

	public String getPhysicalRowKey() {
		return physicalRowKey;
	}

	public void setPhysicalRowKey(String physicalRowKey) {
		this.physicalRowKey = physicalRowKey;
	}
	
	public String getSummaryHBaseTableName(){
		return SummaryTableNameUtil.getSummaryHBaseTableName(this.summaryTableName);
	}
	
	public String getPhysicalHBaseTableName(){
		return PhysicalTableNameUtil.getPhysicalHBaseTableName(this.physicalTableName);
	}
}
