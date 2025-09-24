package com.fulan.dwd.json.model;


import com.fulan.core.base.model.BaseModel;
import com.fulan.dwd.json.enumeration.SpecialHandlerTypeEnum;
import com.fulan.ods.enumeration.DataTypeEnum;

import java.util.List;

/**
 * 特殊处理对象
 * @author Kim
 */
public class SpecialHandleConfig extends BaseModel {

    /**
	 * 
	 */
	private static final long serialVersionUID = 1L;

	/**
     * Default constructor
     */

    /**
     * 
     */
    private String handleName;		//特殊处理handle类名称
    
    private SpecialHandlerTypeEnum handleType = SpecialHandlerTypeEnum.DEFAULT;

    private List<Object> parameters;		//参数列表(有可能参数也是一个方法的结果)
    
	private DataTypeEnum dataType = DataTypeEnum.NUMBER;
	
	private String formatter;
	
	private int pointNum = 0;
	
	public DataTypeEnum getDataType() {
		return dataType;
	}

	public void setDataType(String dataType) {
		this.dataType =  DataTypeEnum.getDataTypeEnum(dataType);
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

	public String getHandleName() {
		return handleName;
	}
	
	public SpecialHandlerTypeEnum getHandleType() {
		return handleType;
	}

	public void setHandleType(String handleType) {
		SpecialHandlerTypeEnum type = SpecialHandlerTypeEnum.getHalderTypeByValue(handleType);
		if(type != null)
			this.handleType = type;
	}



	public void setHandleName(String handleName) {
		this.handleName = handleName;
	}

	public List<Object> getParameters() {
		return parameters;
	}

	public void setParameters(List<Object> parameters) {
		this.parameters = parameters;
	}


}