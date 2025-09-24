package com.fulan.dwd.json.model;


import com.fulan.core.base.model.BaseModel;
import com.fulan.ods.enumeration.DataTypeEnum;

import java.util.*;

/**
 * 列信息
 * @author Kim
 */
public class Column extends BaseModel {

	/**
	 *
	 */
	private static final long serialVersionUID = 1L;


	private String srcColumnName;		//源列名

	private String dstColumnName;		//目标列名
	//是否为汇总表汇总字段拼接前缀
	boolean isProfixDwsColumn = false;

	private DataTypeEnum dataType = DataTypeEnum.NUMBER;

	private String formatter;

	private int pointNum = 0;

	private String validate;			//校验

	private String priority;			//优先级

	/**
	 * true表示累加 false或者为空表示不累加
	 */
	private String accumulativeTag;	//累加标记

	private SpecialHandleConfig specialHandle;//特殊处理

	//该字段使用到的源表集合
	private Set<String> relyTableAlias = new HashSet<>();

	private Map<String,Set<String>> relyTableCols = new HashMap<>();



	public Set<String> getRelyTableAlias() {
		return Collections.unmodifiableSet(relyTableAlias);
	}


	public void setRelyTableAlias(Set<String> relyTableAlias) {
		this.relyTableAlias = relyTableAlias;
	}

	public Set<String> getRelyTableCols(String tableAlias) {
		if(relyTableCols.containsKey(tableAlias))
			return Collections.unmodifiableSet(relyTableCols.get(tableAlias));
		else
			return null;
	}

	public void setRelyTableCols(Map<String, Set<String>> relyTableCols) {
		this.relyTableCols = relyTableCols;
	}

	public String getSrcColumnName() {
		return srcColumnName;
	}

	public void addColRely(String tableAlias,String colName){
		this.relyTableAlias.add(tableAlias);
		Set<String> set = this.relyTableCols.get(tableAlias);
		if(set == null){
			set = new HashSet<>();
			this.relyTableCols.put(tableAlias, set);
		}
		set.add(colName);
	}
	public void setSrcColumnName(String srcColumnName) {
		this.srcColumnName = srcColumnName;
	}

	public String getDstColumnName() {
		return dstColumnName;
	}

	public boolean isProfixDwsColumn() {
		return isProfixDwsColumn;
	}

	public void setProfixDwsColumn(boolean profixDwsColumn) {
		isProfixDwsColumn = profixDwsColumn;
	}

	public DataTypeEnum getDataType() {
		return dataType;
	}

	public void setDataType(String dataType) {
		this.dataType = DataTypeEnum.getDataTypeEnum(dataType);
	}

	public String getFormatter() {
		return formatter;
	}

	public void setFormatter(String formatter) {
		this.formatter = formatter;
	}

	public int getPointNum() {
		return pointNum;
	}

	public void setPointNum(int pointNum) {
		this.pointNum = pointNum;
	}

	public void setDstColumnName(String dstColumnName) {
		this.dstColumnName = dstColumnName;
	}

	public String getValidate() {
		return validate;
	}

	public void setValidate(String validate) {
		this.validate = validate;
	}

	public String getPriority() {
		return priority;
	}

	public void setPriority(String priority) {
		this.priority = priority;
	}

	public SpecialHandleConfig getSpecialHandle() {
		return specialHandle;
	}

	public void setSpecialHandle(SpecialHandleConfig specialHandle) {
		this.specialHandle = specialHandle;
	}


	public String getAccumulativeTag() {
		return accumulativeTag;
	}


	public void setAccumulativeTag(String accumulativeTag) {
		this.accumulativeTag = accumulativeTag;
	}

}
