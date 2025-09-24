package com.fulan.dws.model;

import java.util.HashMap;
import java.util.Map;

import com.fulan.core.base.model.BaseModel;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.util.PhysicalTableNameUtil;

/**
 * 汇总处理层使用的VO
 * @author Administrator
 * 用户汇总操作进行流转
 */
public class SummaryDealVO extends BaseModel{

	private static final long serialVersionUID = -1563683489592983809L;
	/**
	 * 请求的物理对象
	 * 即触发汇总处理的物理对象
	 * 主要用来进行异常处理 不参与实际运算
	 */
	private PhysicalRecord requestPhysicalRecord;
	/**
	 * 实际参与汇总计算的物理表表名
	 * 此表名可能和requestPhysicalRecord不是一张表
	 */
	private String summaryPhysicalTableName;
	/**
	 * 实际出纳员汇总计算的物理表主键
	 * 此主键可能和requestPhysicalRecord不是一张表
	 */
	private String summaryPhysicalRowKey;
	
	private Map<String,String> additionInfo=new HashMap<String,String>();
	
	public SummaryDealVO(){
		
	}
	
	public SummaryDealVO(PhysicalRecord requestPhysicalRecord,String summaryPhysicalTableName,String summaryPhysicalRowKey){
		this.requestPhysicalRecord=requestPhysicalRecord;
		this.summaryPhysicalRowKey=summaryPhysicalRowKey;
		this.summaryPhysicalTableName=summaryPhysicalTableName;
	}
	public PhysicalRecord getRequestPhysicalRecord() {
		return requestPhysicalRecord;
	}
	public void setRequestPhysicalRecord(PhysicalRecord requestPhysicalRecord) {
		this.requestPhysicalRecord = requestPhysicalRecord;
	}
	public String getSummaryPhysicalTableName() {
		return summaryPhysicalTableName;
	}
	public void setSummaryPhysicalTableName(String summaryPhysicalTableName) {
		this.summaryPhysicalTableName = summaryPhysicalTableName;
	}
	public String getSummaryPhysicalRowKey() {
		return summaryPhysicalRowKey;
	}
	public void setSummaryPhysicalRowKey(String summaryPhysicalRowKey) {
		this.summaryPhysicalRowKey = summaryPhysicalRowKey;
	}
	
	/**
	 * 校验数据是否合法
	 * @return
	 */
	public boolean checkValidity(){
		if(this.requestPhysicalRecord==null){
			return false;
		}
		if(StringUtil.isEmpty(this.summaryPhysicalRowKey)){
			return false;
		}
		if(StringUtil.isEmpty(this.summaryPhysicalTableName)){
			return false;
		}
		return true;
	}
	
	public String getSummaryPhysicalHBaseTableName(){
		return PhysicalTableNameUtil.getPhysicalHBaseTableName(this.summaryPhysicalTableName);
	}

	public Map<String, String> getAdditionInfo() {
		return additionInfo;
	}

	public void setAdditionInfo(Map<String, String> additionInfo) {
		this.additionInfo = additionInfo;
	}
	
	public void addAdditionInfo(String colName,String colValue){
		this.additionInfo.put(colName, colValue);
	}
	
	public String getAdditionInfo(String colName){
		return this.additionInfo.get(colName);
	}
	
	public String getTableInfo(){
		return ":dwd tableInfo is "+this.summaryPhysicalTableName+":"+this.summaryPhysicalRowKey+" :";
	}
}
