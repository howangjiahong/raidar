package com.fulan.dwd.json.model;


import com.fulan.core.base.model.BaseModel;
import com.fulan.ods.enumeration.ParamTypeEnum;

/**
 * 参数对象
 * @author Kim
 *
 */
public class Parameter extends BaseModel {

	/**
	 * 
	 */
	private static final long serialVersionUID = 1L;
	
	private ParamTypeEnum type;		//参数类型
	private Object value;		//参数值
	public ParamTypeEnum getType() {
		return type;
	}
	public void setType(ParamTypeEnum type) {
		this.type = type;
	}
	public Object getValue() {
		return value;
	}
	public void setValue(Object value) {
		this.value = value;
	}
	
}
