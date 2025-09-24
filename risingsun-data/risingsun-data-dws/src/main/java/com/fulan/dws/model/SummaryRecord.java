package com.fulan.dws.model;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.lang3.StringUtils;

import scala.Tuple2;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.model.BaseModel;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.json.enumeration.SpecialHandlerTypeEnum;
import com.fulan.dwd.json.model.Column;
import com.fulan.dwd.json.model.CombinationMap;
import com.fulan.dwd.json.model.SpecialHandleConfig;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.service.impl.PhysicalServiceImpl;
import com.fulan.dws.exception.SummaryErrorUtil;
import com.fulan.dws.handler.service.DwsSpecialHandler;
import com.fulan.dws.handler.service.DwsSpecialHandlerFactory;
import com.fulan.dws.parameter.service.DwsParameterService;
import com.fulan.dws.parameter.service.impl.DwsParameterServiceImpl;
import com.fulan.hbase.util.PrintLogUtil_V2;

/**
 * 轻度汇总的Record对象
 * @author Administrator
 *
 */
public class SummaryRecord extends BaseModel{
	/**
	 * 汇总表表名
	 */
	private String tableName;

	/**
	 * 主键
	 */
	private String rowkey;
	/**
	 * 汇总字段名
	 */
	private String accumulativeColName;
	/**
	 * 汇总计算值
	 */
	private BigDecimal accumulativeColValue;
	/**
	 * 汇总字段前缀拼接
	 */
	private String[] profixDwsColumn;
	/**
	 * 组合字段
	 */
	private Map<String, String> combinValueMap  = new HashMap<>();

	/**
	 * json中配置的非累加的业务字段
	 */
	private Map<String, String> businessColumnMap  = new HashMap<>();
	/**
	 * 技术字段
	 */
	private Map<String, String> technicalColumnMap = new HashMap<>();

	/**
	 * 轻度汇总层对应的物理表配置
	 */
	private TargetTableInfo dwsTableConfig;
	/**
	 * 来源的明细层数据 从数据库中提取的数据
	 */
	private PersistPhysicalRecord physicalRecordIndb;
	/**
	 * 请求的物理对象
	 */
	private PhysicalRecord requestPhysicalRecord;
	/**
	 * 待保存的汇总对象
	 */
	private PersistSummaryRecord persistSummaryRecord;
	/**
	 * 是否终止计算
	 */
	private boolean isStop = false;
	private boolean isValid=true;

	DwsParameterService parameterService = new DwsParameterServiceImpl();

//	public SummaryRecord(PersistPhysicalRecord sourcePhysicalRecord,TargetTableInfo dwsTableConfig){
//		this.physicalRecordIndb=sourcePhysicalRecord;
//		this.dwsTableConfig=dwsTableConfig;
//		this.tableName=dwsTableConfig.getTargetTableName();
//		/**
//		 * 计算组合字段
//		 */
//		initCombinationValue();
//		/**
//		 * 计算业务字段
//		 */
//		initBussinessColumns();
//		/**
//		 * 提取计算字段
//		 */
//		initAccumulativeColumns();
//		/**
//		 * 计算rowkey
//		 */
//		initRowkey();
//	}
	/**
	 * 构造函数
	 * @param sourcePhysicalRecord
	 * @param dwsTableConfig
	 */
	public SummaryRecord(PhysicalRecord physicalRecord,PersistPhysicalRecord sourcePhysicalRecord,TargetTableInfo dwsTableConfig){
		this.physicalRecordIndb=sourcePhysicalRecord;
		this.requestPhysicalRecord=physicalRecord;
		this.dwsTableConfig=dwsTableConfig;
		this.tableName=dwsTableConfig.getTargetTableName();
		/**
		 * 计算组合字段
		 */
		initCombinationValue();
		/**
		 * 计算业务字段
		 */
		initBussinessColumns();
		/**
		 * 提取计算字段
		 */
		initAccumulativeColumns();
		/**
		 * 计算rowkey
		 */
		initRowkey();

		PrintLogUtil_V2.println_monitor("DWS", "create SummaryRecord", this.getTableInfo());
	}
	/**
	 * 计算组合字段
	 */
	private void initCombinationValue(){
		/**
		 * 提取那些组合字段
		 */
		List<CombinationMap> combinationMapList = this.dwsTableConfig.getCombinationMap();
		for (CombinationMap combin : combinationMapList) {
			combinValueMap.put(combin.getAlias(), getSpecialColumnValue(combin.getSpecialHandle()));
		}
	}
	/**
	 * 计算业务字段(不包含计算字段)
	 */
	private void initBussinessColumns(){

		List<Column> columnList = this.dwsTableConfig.getColumnList();
		DwsParameterService parameterService = new DwsParameterServiceImpl();
		for (Column column : columnList) {
			if(!StringUtil.isEmpty(column.getAccumulativeTag())&&column.getAccumulativeTag().trim().toLowerCase().equals("true")){
				continue;
			}
			businessColumnMap.put(column.getDstColumnName(),parameterService.getParaValue(this, column.getSrcColumnName())[0]);
		}
	}
	/**
	 * 提取计算字段
	 */
	private void initAccumulativeColumns(){
		List<Column> columnList = this.dwsTableConfig.getColumnList();

		for (Column column : columnList) {
			if(!StringUtil.isEmpty(column.getAccumulativeTag())&&column.getAccumulativeTag().trim().toLowerCase().equals("true")){
				this.accumulativeColName=column.getDstColumnName();
				this.accumulativeColValue=new BigDecimal(parameterService.getParaValue(this, column.getSrcColumnName())[0]);
			}
			if(column.isProfixDwsColumn()){
				String value =  parameterService.getParaValue(this, column.getSrcColumnName())[0];
				if(StringUtils.isNotEmpty(value)){
					this.profixDwsColumn = value.split(",");
					this.businessColumnMap.remove(column.getDstColumnName());
				}
			}
		}
	}
	/**
	 * 计算组合字段
	 * @param handlerConfig
	 * @return
	 */
	private String getSpecialColumnValue(SpecialHandleConfig handlerConfig) {
		if(handlerConfig.getHandleType() == SpecialHandlerTypeEnum.GROUP){
			return Constants.EMPTY_STR;
		}
		DwsSpecialHandler handler = DwsSpecialHandlerFactory.getSpecialHandler(handlerConfig.getHandleName());

		if (handler == null) {
			return Constants.EMPTY_STR;
		}
		String result=handler.execute(this, handlerConfig.getParameters());
		return result;
	}
	protected void initRowkey(){
		String[] rowKeyColumnNames=null;
		String[] rowkeyColumnValues=null;
		try
		{
			rowKeyColumnNames = this.dwsTableConfig.getRowKey();
			rowkeyColumnValues = new String[rowKeyColumnNames.length];

			for (int i = 0; i < rowkeyColumnValues.length; i++) {
				rowkeyColumnValues[i] = parameterService.getParaValue(this, rowKeyColumnNames[i])[0];
				if (StringUtils.isEmpty(rowkeyColumnValues[i])) {
					this.rowkey="";
					this.isValid=false;
					return;
				}
			}
			if (StringUtils.isNotBlank(rowkeyColumnValues[0]) && rowkeyColumnValues[0].length() >= 6){
				rowkeyColumnValues[0] = rowkeyColumnValues[0].substring(0, 6);
			} else{
				this.rowkey="";
				this.isValid=false;
				return;
			}
			this.rowkey=StringUtils.join(rowkeyColumnValues, Constants.ROWKEY_DEMILITER);
		}
		catch(Exception e){
			SummaryErrorUtil.setSummaryErrorCode_Stop(this, "initSummary_createRowkey", "SUMMARY-ERROR-1001", null, e, "");
		}
		finally{
			if(StringUtil.isEmpty(this.rowkey)){
				PrintLogUtil_V2.println_monitor("DWS", "create SummaryRecord initRowkey", this.getTableInfo()+" :physicalInfo="+this.getPhysicalRecordIndb().getTableInfo_brief());
//				String addition="";
//				if(rowKeyColumnNames==null||rowKeyColumnNames.length<=0){
//					addition="rowKeyColumnNames IS null";
//				}
//				else if(rowkeyColumnValues==null||rowkeyColumnValues.length<=0){
//					addition="rowkeyColumnValues IS null";
//				}
//				else if(rowKeyColumnNames.length!=rowkeyColumnValues.length){
//					addition="rowKeyColumnNames--1:"+rowKeyColumnNames.length+"----rowkeyColumnValues--2:"+rowkeyColumnValues.length;
//				}
//				else{
//					StringBuffer sb=new StringBuffer("");
//					for (int i = 0; i < rowkeyColumnValues.length; i++){
//						rowkeyColumnValues[i] = parameterService.getParaValue(this, rowKeyColumnNames[i])[0];
//						sb.append(":rowKeyColumnNames:"+rowKeyColumnNames[i]+":value:"+rowkeyColumnValues[i]);
//					}
//					addition=sb.toString();
//				}
//
//				addition="summaryName:"+this.tableName+" : "+this.rowkey+" :physicalInfo:"+this.physicalRecordIndb.getTableInfo_brief()+"--"+addition;
//				//this.isStop=true;
//				//SummaryErrorUtil.setSummaryErrorCode_Stop(this, "initSummary_createRowkey", "SUMMARY-ERROR-1002", null, null,addition);
//				PrintLogUtil.println("-----------------------------");
//				PrintLogUtil.println(addition);
//				PrintLogUtil.println("-----------------------------");
			}
		}
	}
	/**
	 * 创建待保存的汇总对象
	 */
	protected void initPersistSummaryRecord(){
		this.persistSummaryRecord=new PersistSummaryRecord(this);
	}
	/**
	 * 提取组合字段的值
	 * @param colName
	 * @return
	 */
	public String getCombinationValue(String colName){
		if(this.combinValueMap==null||this.combinValueMap.isEmpty()){
			return "";
		}
		String value=this.combinValueMap.get(colName);
		if(StringUtil.isEmpty(value)){
			return "";
		}
		return value;

	}


	public PersistPhysicalRecord getPhysicalRecordIndb() {
		return physicalRecordIndb;
	}
	public void setPhysicalRecordIndb(PersistPhysicalRecord physicalRecordIndb) {
		this.physicalRecordIndb = physicalRecordIndb;
	}
	public PhysicalRecord getRequestPhysicalRecord() {
		return requestPhysicalRecord;
	}
	public void setRequestPhysicalRecord(PhysicalRecord requestPhysicalRecord) {
		this.requestPhysicalRecord = requestPhysicalRecord;
	}
	public boolean isStop() {
		return isStop;
	}
	public void setStop(boolean isStop) {
		this.isStop = isStop;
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
	public Map<String, String> getBusinessColumnMap() {
		return businessColumnMap;
	}
	public void setBusinessColumnMap(Map<String, String> businessColumnMap) {
		this.businessColumnMap = businessColumnMap;
	}
	public Map<String, String> getTechnicalColumnMap() {
		return technicalColumnMap;
	}
	public void setTechnicalColumnMap(Map<String, String> technicalColumnMap) {
		this.technicalColumnMap = technicalColumnMap;
	}
	public String getAccumulativeColName() {
		return accumulativeColName;
	}
	public void setAccumulativeColName(String accumulativeColName) {
		this.accumulativeColName = accumulativeColName;
	}
	public BigDecimal getAccumulativeColValue() {
		return accumulativeColValue;
	}
	public void setAccumulativeColValue(BigDecimal accumulativeColValue) {
		this.accumulativeColValue = accumulativeColValue;
	}

	public String[] getProfixDwsColumn() {
		return profixDwsColumn;
	}

	public void setProfixDwsColumn(String[] profixDwsColumn) {
		this.profixDwsColumn = profixDwsColumn;
	}

	public PersistSummaryRecord getPersistSummaryRecord() {
		return persistSummaryRecord;
	}
	public void setPersistSummaryRecord(PersistSummaryRecord persistSummaryRecord) {
		this.persistSummaryRecord = persistSummaryRecord;
	}
	public Map<String, String> getCombinValueMap() {
		return combinValueMap;
	}
	public void setCombinValueMap(Map<String, String> combinValueMap) {
		this.combinValueMap = combinValueMap;
	}
	public TargetTableInfo getDwsTableConfig() {
		return dwsTableConfig;
	}
	public void setDwsTableConfig(TargetTableInfo dwsTableConfig) {
		this.dwsTableConfig = dwsTableConfig;
	}
	/**
	 * 此表的汇总标记
	 * @return
	 */
	public String getPhysicalSummarySign(){
		//String sign=Constants.SUMMARY_PRI+Constants.SUMMARY_DEMILITER+this.tableName.toLowerCase()+Constants.SUMMARY_DEMILITER+this.getRowkey();
		String sign=Constants.SUMMARY_PRI+Constants.SUMMARY_DEMILITER+this.tableName.toLowerCase()+Constants.SUMMARY_DEMILITER+this.getRowkey()+Constants.SUMMARY_DEMILITER+this.accumulativeColName;
		return sign;
	}
	/**
	 * 定义一个汇总表记录成功后的回写字段
	 * @return
	 */
	public String getPhysicalSummarySign_bak(){
		String sign=this.getPhysicalSummarySign();
		String name=sign+Constants.SUMMARY_DEMILITER+Constants.SUMMARY_BAK_END;
		return name;
	}
	/**
	 * 参与此表计算的汇总值字段名 用于反向写入物理表
	 * @return
	 */
	public String getPhysicalSummarySign_colName(){
		String sign=this.getPhysicalSummarySign();
		String name=sign+Constants.SUMMARY_DEMILITER+Constants.SUMMARY_NAME_END;
		return name;
	}
	/**
	 * 反向写回物理表标记值的字段名
	 * @return
	 */
	public String getPhysicalSummarySign_valueName(){
		String sign=this.getPhysicalSummarySign();
		String name=sign+Constants.SUMMARY_DEMILITER+Constants.SUMMARY_VALUE_END;
		return name;
	}
	/**
	 * 从汇总标记中提取表名 主键
	 * @param signColName
	 */
	public static Tuple2<String, String> getSummaryRecordTableNameFromSignColName(String signColName){
		String[] arr=signColName.split(Constants.SUMMARY_DEMILITER);
		if(arr==null||arr.length<3){
			return new Tuple2<String, String>("", "");
		}
		String tableName=arr[1];
		String rowkey=arr[2];
		return new Tuple2<String, String>(tableName, rowkey);
	}
	/**
	 * 提取hbase表名
	 * @return
	 */
	public String getHBaseTableName(){
		String tableName=Constants.DWS_PARTION+this.tableName.toUpperCase();
		return tableName;
	}
	public void addColumeValue(String colName,String colValue){
		this.businessColumnMap.put(colName, colValue);
	}

	public void addTechnicalColumeValue(String colName,String colValue){
		this.technicalColumnMap.put(colName, colValue);
	}
	public boolean isValid() {
		return isValid;
	}
	public void setValid(boolean isValid) {
		this.isValid = isValid;
	}

	public String getTableInfo(){
		return ":dws tableInfo is "+this.getTableName()+":"+this.getRowkey()+" :";
	}

	public String getIndbPhysicalOperationType(){
		IPhysicalService physicalService=new PhysicalServiceImpl();
		return physicalService.getPhysicalOperationType(this.getRequestPhysicalRecord());
		//return this.getPhysicalRecordIndb().getColumnValue("operationType");
	}
}
