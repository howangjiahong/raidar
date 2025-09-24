package com.fulan.ods.source.config.model;


import com.fulan.core.base.model.BaseModel;

/**
 * 源系统客户号配置
 * @author dave
 *
 */
public final class PersonSrcCustIdConfig extends BaseModel {
	
	private static final long serialVersionUID = -988250381332208339L;
	private String type;
	private String [] idCols = new String[0];
	public String getType() {
		return type;
	}
	public void setType(String type) {
		this.type = type;
	}
	public String [] getIdCols() {
		return idCols;
	}
	public void setIdCols(String [] idCols) {
		this.idCols = idCols;
	}
	
	
}
