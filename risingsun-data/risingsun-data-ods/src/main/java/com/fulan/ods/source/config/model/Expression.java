package com.fulan.ods.source.config.model;


import com.fulan.core.base.model.BaseModel;
import com.fulan.ods.enumeration.DataTypeEnum;
import com.fulan.ods.enumeration.ExpressionTypeEnum;


/**
 * 操作付对象
 * @author Administrator
 *
 */
public class Expression extends BaseModel {
	/**
	 * 
	 */
	private static final long serialVersionUID = 1L;
	private ExpressionTypeEnum expressionType;			//表达式, 枚举类型
	private DataTypeEnum dataType;
	private String formatter; //数据格式 只用于DataTypeEnum为date的
	
	public Expression(){
		super();
	}
	public Expression(ExpressionTypeEnum expressionType, DataTypeEnum dataType, String formatter){
		this.expressionType=expressionType;
		this.dataType=dataType;
		this.formatter=formatter;
	}
	public ExpressionTypeEnum getExpressionType() {
		return expressionType;
	}

	public void setExpressionType(String expressionType) {
		this.expressionType = ExpressionTypeEnum.getexpressionEnum(expressionType);
	}
	
	public DataTypeEnum getDataType() {
		if(dataType==null){
			return DataTypeEnum.STRING;
		}
		return dataType;
	}

	public void setDataType(String dataType) {
		this.dataType = DataTypeEnum.getDataTypeEnum(dataType);
	}

	public String getFormatter() {
		if(formatter==null){
			formatter="";
		}
		return formatter;
	}

	public void setFormatter(String formatter) {
		this.formatter = formatter;
	}
	
}
