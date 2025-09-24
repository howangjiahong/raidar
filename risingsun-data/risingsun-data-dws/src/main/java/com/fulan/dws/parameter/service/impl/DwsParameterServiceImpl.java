package com.fulan.dws.parameter.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.constants.SysConstants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.dwd.json.enumeration.SpecialHandlerTypeEnum;
import com.fulan.dwd.json.model.Parameter;
import com.fulan.dwd.json.model.SpecialHandleConfig;
import com.fulan.dwd.json.utils.ParamAnalysis;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dws.handler.service.DwsSpecialHandler;
import com.fulan.dws.handler.service.DwsSpecialHandlerFactory;
import com.fulan.dws.model.SummaryRecord;
import com.fulan.dws.parameter.service.DwsParameterService;
import com.fulan.ods.enumeration.ParamTypeEnum;
/**
 * dws层计算组合字段的相关操作
 * 此类原则上应该放在dws层，但是无法解决与dwd层handler复用的问题，因此妥协，将类迁移到dwd层 yhp
 * 此类与dwd层的ParameterServiceImpl差异就是直接从物理表提取字段进行组合字段赋值
 * @author Administrator
 *
 */
public class DwsParameterServiceImpl implements DwsParameterService{
	@Override
	public String[] getParaValue(SummaryRecord summaryRecord, Object param) {
		PersistPhysicalRecord sourcePhysicalRecord=summaryRecord.getPhysicalRecordIndb();
		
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
				return new String [] {sourcePhysicalRecord.getColumnValue(paramValue[1])};
			}else{
				return new String [] {summaryRecord.getCombinationValue(paramValue[0])};
			}
		}else if(ParamTypeEnum.SYS_CONSTANT.equals(parameter.getType())){
			//常变量处理
			return new String []{SysConstants.getProperty((String)parameter.getValue())};
		} else if (ParamTypeEnum.ARR_VARIABLE.equals(parameter.getType())){
			Parameter [] array = (Parameter[])parameter.getValue();
			String [] result = new String[array.length];
			for(int i=0;i<array.length;i++){
				result[i] = getParaValue(summaryRecord,array[i])[0];
			}
			return result;
		}
		
		else if(ParamTypeEnum.HANDLE.equals(parameter.getType())){
			SpecialHandleConfig config = (SpecialHandleConfig)parameter.getValue();
			if(config == null){
				throw new BusinessException("JSONCONFIG-1002", new Object[]{parameter});
			}
			if(config.getHandleType() == SpecialHandlerTypeEnum.GROUP){
				return getParaValue(summaryRecord,config.getParameters().get(0));
			}
			DwsSpecialHandler handler = DwsSpecialHandlerFactory.getSpecialHandler(config.getHandleName());
			if(handler == null){
				throw new BusinessException("JSONCONFIG-1003",new Object[]{config.getHandleName()});
			}
			try{
				String value = handler.execute(summaryRecord, config.getParameters());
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
