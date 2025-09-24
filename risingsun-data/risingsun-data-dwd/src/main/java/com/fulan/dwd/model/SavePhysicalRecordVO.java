package com.fulan.dwd.model;

import com.fulan.core.base.model.BaseModel;
import com.fulan.ods.exception.ErrorMessageUtil;
import com.fulan.ods.model.OriginalMessage;

/**
 * 保存的物理对象
 * @author Administrator
 * 当物理数据保存后 记录 保存后的数据状态和请求的数据状态,用于后续的数据处理
 */
public class SavePhysicalRecordVO extends BaseModel{

	private static final long serialVersionUID = 3310779410764761301L;
	/**
	 * 请求的数据状态
	 */
	private PhysicalRecord reqeustRecord;
	/**
	 * 保存前的数据状态
	 */
	private PersistPhysicalRecord saveBeforeIndbRecord;
	/**
	 * 保存后的数据状态
	 */
	private PersistPhysicalRecord saveAfterIndbRecord;
	
	private boolean saveResult=false;
	
	private String operationType;
	
	public SavePhysicalRecordVO(){
		
	}
	public SavePhysicalRecordVO(PhysicalRecord reqeustRecord,PersistPhysicalRecord saveBeforeIndbRecord,PersistPhysicalRecord saveAfterIndbRecord){
		this.reqeustRecord=reqeustRecord;
		this.saveBeforeIndbRecord=saveBeforeIndbRecord;
		this.saveAfterIndbRecord=saveAfterIndbRecord;
	}
	public PhysicalRecord getReqeustRecord() {
		return reqeustRecord;
	}
	public void setReqeustRecord(PhysicalRecord reqeustRecord) {
		this.reqeustRecord = reqeustRecord;
	}
	public PersistPhysicalRecord getSaveBeforeIndbRecord() {
		return saveBeforeIndbRecord;
	}
	public void setSaveBeforeIndbRecord(PersistPhysicalRecord saveBeforeIndbRecord) {
		this.saveBeforeIndbRecord = saveBeforeIndbRecord;
	}
	public PersistPhysicalRecord getSaveAfterIndbRecord() {
		return saveAfterIndbRecord;
	}
	public void setSaveAfterIndbRecord(PersistPhysicalRecord saveAfterIndbRecord) {
		this.saveAfterIndbRecord = saveAfterIndbRecord;
	}
	public boolean isSaveResult() {
		return saveResult;
	}
	public void setSaveResult(boolean saveResult) {
		this.saveResult = saveResult;
	}
	
	public String getTableInfo(){
		return ":dwd tableInfo is "+this.getReqeustRecord().getTableName()+":"+this.getReqeustRecord().getRowkey()+" :";
	}
	
	public String getTableInfo_SCN(){
		StringBuffer sb=new StringBuffer(":dwd tableInfo is "+this.getReqeustRecord().getTableName()+":"+this.getReqeustRecord().getRowkey()+" :");
		String scnName=this.getReqeustRecord().getTargetScnName();
		String beforeScnValue="";
		String afterScnValue="";
		if(this.getSaveBeforeIndbRecord()!=null){
			beforeScnValue=this.getSaveBeforeIndbRecord().getColumnValue(scnName);
		}
		if(this.getSaveAfterIndbRecord()!=null){
			afterScnValue=this.getSaveAfterIndbRecord().getColumnValue(scnName);
		}
		sb.append(" :saveResult:"+this.isSaveResult()+" :scnName="+scnName+" :beforeScn:"+beforeScnValue+" :afterScn:"+afterScnValue);
		OriginalMessage message=this.getReqeustRecord().getRequestSourceRecord().getOriMessage();
		sb.append(" :messageException:"+ErrorMessageUtil.getMessageAllErrMessage(message));
		sb.append(" :sourceException:"+ErrorMessageUtil.getSourceAllErrMessage(message));
		sb.append(" :physicalException:"+ErrorMessageUtil.getPhysicalAllErrMessage(message));
		return sb.toString();
	}
	public String getOperationType() {
		return operationType;
	}
	public void setOperationType(String operationType) {
		this.operationType = operationType;
	}
	
}
