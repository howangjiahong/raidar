package com.fulan.dwd.handler.service;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.parameter.service.ParameterService;
import com.fulan.dwd.parameter.service.impl.ParameterServiceImpl;
import com.fulan.ods.exception.SourceErrorUtil;

import java.util.List;



/**
 *
 */
public abstract class AbstractSpecialHandler implements SpecialHandler {
	
	private ParameterService parameterService;
	 
	public void setParameterService(ParameterService parameterService) {
		this.parameterService = parameterService;
	}
	@Override
	public String getHandlerName() {
		return this.getClass().getSimpleName();
	}
	
	@Override
	public final String execute(PhysicalRecord physicalRecord, List<Object> params) {
		
		if(this.parameterService == null){
			parameterService = new ParameterServiceImpl();
		}
		String [][] paramValues = new String[params.size()][];
		int i=0;
		try 
		{
			for(Object param:params){
				paramValues[i++] = this.parameterService.getParaValue(physicalRecord,param);
			}
			
			return this.executeHandlerMethod(physicalRecord,paramValues);
		}catch (BusinessException e) {
			//PrintLogUtil.println("AbstractSpecialHandler---exception----handlerName"+this.getHandlerName());
			SourceErrorUtil.setSourceErrorCode_Stop(physicalRecord.getRequestSourceRecord(), "AbstractSpecialHandler_execute_"+this.getHandlerName(), e.getErrorCode(), null, e, "");
		}
		return null;
	}
	
	public abstract String executeHandlerMethod(PhysicalRecord physicalRecord,String [] ... params);
	
	
}
