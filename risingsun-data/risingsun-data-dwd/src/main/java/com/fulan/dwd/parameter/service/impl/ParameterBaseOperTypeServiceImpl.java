package com.fulan.dwd.parameter.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.constants.SysConstants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.handler.service.SpecialHandler;
import com.fulan.dwd.handler.service.SpecialHandlerFactory;
import com.fulan.dwd.json.enumeration.SpecialHandlerTypeEnum;
import com.fulan.dwd.json.model.Parameter;
import com.fulan.dwd.json.model.SpecialHandleConfig;
import com.fulan.dwd.json.utils.ParamAnalysis;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.parameter.service.ParameterService;
import com.fulan.ods.enumeration.ParamTypeEnum;

/**
 * 基于操作类型进行数据提取
 * 如果是主表返回source的源字段
 * 如果是从表并且是D操作返回空，如果非空返回原字段
 * @author Administrator
 *
 */
public class ParameterBaseOperTypeServiceImpl implements ParameterService{
	@Override
	public String[] getParaValue(PhysicalRecord physicalRecord, Object param) {
		Parameter parameter = ParamAnalysis.paramAnalysis(param);
		if(ParamTypeEnum.CONSTANT.equals(parameter.getType())){
			//常量直接返回
			return new String[]{(String)parameter.getValue()};
		}else if(ParamTypeEnum.ARR.equals(parameter.getType())){
			//数组直接返回数组
			String [] paramValue = (String [])parameter.getValue();
			return paramValue;
		}else if(ParamTypeEnum.VARIABLE.equals(parameter.getType())){
			//变量通过getColumnValue解析
			String [] paramValue = ((String)parameter.getValue()).split(Constants.SPLIT_PERIOD);
			if(paramValue.length == 2){
				return new String [] {physicalRecord.getColumnValueBaseOperType(paramValue[0], paramValue[1])};
			}else{
				return new String [] {physicalRecord.getColumnValueBaseOperType("", paramValue[0])};
			}
		}else if(ParamTypeEnum.SYS_CONSTANT.equals(parameter.getType())){
			//常变量处理
			return new String []{SysConstants.getProperty((String)parameter.getValue())};
		} else if (ParamTypeEnum.ARR_VARIABLE.equals(parameter.getType())){
			Parameter [] array = (Parameter[])parameter.getValue();
			String [] result = new String[array.length];
			for(int i=0;i<array.length;i++){
				result[i] = getParaValue(physicalRecord,array[i])[0];
			}
			return result;
		}
		
		else if(ParamTypeEnum.HANDLE.equals(parameter.getType())){
			SpecialHandleConfig config = (SpecialHandleConfig)parameter.getValue();
			if(config == null){
				throw new BusinessException("JSONCONFIG-1002", new Object[]{parameter});
			}
			if(config.getHandleType() == SpecialHandlerTypeEnum.GROUP){
				return getParaValue(physicalRecord,config.getParameters().get(0));
			}
			SpecialHandler handler = SpecialHandlerFactory.getSpecialHandler(config.getHandleName());
			if(handler == null){
				throw new BusinessException("JSONCONFIG-1003",new Object[]{config.getHandleName()});
			}
			try{
				String value = handler.execute(physicalRecord, config.getParameters());
				return new String[]{value};
			}catch(Exception ex){
				//PrintLogUtil.println("ParameterServiceImpl----getParaValue--handler----handerName:"+config.getHandleName());
				//PrintLogUtil.println("ParameterServiceImpl----getParaValue--handler----exception:"+BusinessException.getStackTrace(ex));
				throw new BusinessException("PHYSICAL-1020", new Object[]{config.getHandleName(),BusinessException.getErrorMessage(ex)});
			}
		}else{
			throw new BusinessException("JSONCONFIG-1004", new Object[]{param.toString()});
		}
	}
}
