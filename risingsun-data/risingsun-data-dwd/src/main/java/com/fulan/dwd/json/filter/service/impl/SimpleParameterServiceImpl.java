package com.fulan.dwd.json.filter.service.impl;


import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.constants.SysConstants;
import com.fulan.dwd.json.filter.service.SimpleParameterService;
import com.fulan.dwd.json.model.Parameter;
import com.fulan.dwd.json.utils.ParamAnalysis;
import com.fulan.ods.enumeration.ParamTypeEnum;
import com.fulan.ods.model.PersistSourceRecord;
import org.apache.commons.lang.StringUtils;

public class SimpleParameterServiceImpl implements SimpleParameterService {

	@Override
	public String[] getParamValue(PersistSourceRecord sourceRecord, String param) {
		Parameter parameter = ParamAnalysis.paramAnalysis(param);
		if(ParamTypeEnum.CONSTANT.equals(parameter.getType())){
			return new String[]{(String)parameter.getValue()};
		}else if(ParamTypeEnum.ARR.equals(parameter.getType())){
			String [] paramValue = (String [])parameter.getValue();
			return paramValue;
		}else if(ParamTypeEnum.VARIABLE.equals(parameter.getType())){
			String [] paramValue = ((String)parameter.getValue()).split(Constants.ALIAS_TABLE_SEG_SYMBOL);
			if(sourceRecord != null){
				String value = StringUtils.defaultIfEmpty(sourceRecord.getColVal(paramValue[1]),Constants.SPACE);
				return new String [] {value};
			}else{
				return paramValue;
			}
		}else if(ParamTypeEnum.SYS_CONSTANT.equals(parameter.getType())){
			//常变量处理
			return new String []{SysConstants.getProperty((String)parameter.getValue())};
		}else if(ParamTypeEnum.HANDLE.equals(parameter.getType())){
			throw new RuntimeException("非法参数");//TODO
		}else{
			throw new RuntimeException("非法参数");//TODO
		}
	}

	
}
