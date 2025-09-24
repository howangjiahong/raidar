package com.fulan.dws.model;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.model.BaseModel;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.util.PhysicalTableNameUtil;
import com.fulan.dws.util.SummaryTableNameUtil;
/**
 * 用于回退操作，不执行数据库存储，非实体对象
 * 记录 什么汇总表的什么字段需要回退什么值
 * @author Administrator
 *
 */
public class SummaryFallbackVO extends BaseModel{

	private static final long serialVersionUID = -4871655998545867042L;
	/**
	 * 汇总表表名
	 */
	private String summaryTableName;
	
	/**
	 * 汇总表主键
	 */
	private String summaryRowkey;
	/**
	 * 需要回退的字段名
	 */
	private String accumulationColName;
	/**
	 * 需要回退的字段值
	 */
	private String accumulationValue;
	/**
	 * 计算标记
	 */
	private String accumulationSign;
	/**
	 * 物理表表名
	 */
	private String physicalTableName;
	/**
	 * 物理表主键
	 */
	private String physicalRowkey;
	/**
	 * 物理表 汇总标记 字段名
	 */
	private String physicalSummarySignColName;
	/**
	 * 物理表 汇总值字段名
	 */
	private String physcialSummaryValueColName;
	/**
	 * 附件信息
	 */
	private Map<String,String> additionInfo=new HashMap<String,String>();
	public SummaryFallbackVO(){
		
	}
	public SummaryFallbackVO(String summaryTableName,String summaryRowKey,String colName,String colValue,String sign,
			String physicalTableName,String physicalRowkey,String physicalSummarySignColName,String physcialSummaryValueColName){
		this.summaryTableName=summaryTableName;
		this.summaryRowkey=summaryRowKey;
		this.accumulationColName=colName;
		if(this.accumulationColName==null||accumulationColName.equals("")){
			PrintLogUtil.printTrack();
		}
		this.accumulationValue=colValue;
		this.accumulationSign=sign;
		this.physicalTableName=physicalTableName;
		this.physicalRowkey=physicalRowkey;
		this.physicalSummarySignColName=physicalSummarySignColName;
		this.physcialSummaryValueColName=physcialSummaryValueColName;
		
	}
	
	/**
	 * 获取回退的属性
	 * @param indbPhyscialRecord
	 * @param signName
	 * @return
	 */
	public static SummaryFallbackVO getSummaryFallbackVO(PersistPhysicalRecord indbPhyscialRecord,String signName){
		List<SummaryFallbackVO> list=getSummaryFallbackVO(indbPhyscialRecord);
		for(SummaryFallbackVO fallback:list){
			if(fallback.getPhysicalSummarySignColName().equals(signName)){
				return fallback;
			}
		}
		return null;
	}
	/**
	 * 根据在库的数据触发
	 * @param indbPhyscialRecord
	 */
	public static List<SummaryFallbackVO> getSummaryFallbackVO(PersistPhysicalRecord indbPhyscialRecord){
		List<SummaryFallbackVO> list=new ArrayList<SummaryFallbackVO>();
		if(indbPhyscialRecord==null){
			return list;
		}
		Map<String, String> columnMap = indbPhyscialRecord.getColumnMap();
		if(columnMap==null||columnMap.isEmpty()){
			return list;
		}
		List<String> names=new ArrayList<String>();
		for (String key : columnMap.keySet()) {
			if (!key.contains(Constants.SUMMARY_DEMILITER)) {
				continue;
			}
			if(key.endsWith(Constants.SUMMARY_DEMILITER + Constants.SUMMARY_NAME_END)){
				continue;
			}
			if(key.endsWith(Constants.SUMMARY_DEMILITER + Constants.SUMMARY_VALUE_END)){
				continue;
			}
			String[] arr = key.split(Constants.SUMMARY_DEMILITER);
			if(arr==null||arr.length<3){
				continue;
			}
			names.add(key);
		}
		if(names.isEmpty()){
			return list;
		}
		for(String name:names){
			String sign_colName=name;
			String colName=sign_colName+Constants.SUMMARY_DEMILITER + Constants.SUMMARY_NAME_END;
			String value_colName=sign_colName+Constants.SUMMARY_DEMILITER + Constants.SUMMARY_VALUE_END;
			//PrintLogUtil.println("XXXXXXX="+name);
			String[] arr = name.split(Constants.SUMMARY_DEMILITER);
			
			String sumTableName = arr[1];
			String sumRowKey = arr[2];	
			String sumSign=columnMap.get(sign_colName);
			String sumColName=columnMap.get(colName);
			String sumValue=columnMap.get(value_colName);
			SummaryFallbackVO vo=new SummaryFallbackVO(sumTableName,sumRowKey,sumColName,sumValue,sumSign,
					indbPhyscialRecord.getTableName(),indbPhyscialRecord.getRowkey(),sign_colName,value_colName);
			list.add(vo);
		}
		return list;
	}
	public String getSummaryTableName() {
		return summaryTableName;
	}
	public void setSummaryTableName(String summaryTableName) {
		this.summaryTableName = summaryTableName;
	}
	public String getSummaryRowkey() {
		return summaryRowkey;
	}
	public void setSummaryRowkey(String summaryRowkey) {
		this.summaryRowkey = summaryRowkey;
	}
	public String getAccumulationColName() {
		return accumulationColName;
	}
	public void setAccumulationColName(String accumulationColName) {
		this.accumulationColName = accumulationColName;
	}
	public String getAccumulationValue() {
		return accumulationValue;
	}
	public void setAccumulationValue(String accumulationValue) {
		this.accumulationValue = accumulationValue;
	}
	public String getAccumulationSign() {
		return accumulationSign;
	}
	public void setAccumulationSign(String accumulationSign) {
		this.accumulationSign = accumulationSign;
	}
	
	
	public String getPhysicalTableName() {
		return physicalTableName;
	}
	public void setPhysicalTableName(String physicalTableName) {
		this.physicalTableName = physicalTableName;
	}
	public String getPhysicalRowkey() {
		return physicalRowkey;
	}
	public void setPhysicalRowkey(String physicalRowkey) {
		this.physicalRowkey = physicalRowkey;
	}
	public String getPhysicalSummarySignColName() {
		return physicalSummarySignColName;
	}
	public void setPhysicalSummarySignColName(String physicalSummarySignColName) {
		this.physicalSummarySignColName = physicalSummarySignColName;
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
	/**
	 * 返回hbase表名
	 * @return
	 */
	public String getSummaryHBaseTableName(){
		return SummaryTableNameUtil.getSummaryHBaseTableName(this.summaryTableName);
	}
	/**
	 * 返回物理表的hbase表名
	 * @return
	 */
	public String getPhysicalHBaseTableName(){
		return PhysicalTableNameUtil.getPhysicalHBaseTableName(this.getPhysicalTableName());
	}
	public String getPhyscialSummaryValueColName() {
		return physcialSummaryValueColName;
	}
	public void setPhyscialSummaryValueColName(String physcialSummaryValueColName) {
		this.physcialSummaryValueColName = physcialSummaryValueColName;
	}
	
	public String getTableInfo(){
		return ":dws tableInfo is "+this.summaryTableName+":"+this.summaryRowkey+" :";
	}
}
