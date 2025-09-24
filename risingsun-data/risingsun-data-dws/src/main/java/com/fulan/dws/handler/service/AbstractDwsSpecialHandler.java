package com.fulan.dws.handler.service;

import java.util.List;

import com.fulan.dws.exception.SummaryErrorUtil;
import com.fulan.dws.model.SummaryRecord;
import com.fulan.dws.parameter.service.DwsParameterService;
import com.fulan.dws.parameter.service.impl.DwsParameterServiceImpl;

public abstract class AbstractDwsSpecialHandler implements DwsSpecialHandler{

	private DwsParameterService parameterService;
	
	public void setParameterService(DwsParameterService parameterService){
		this.parameterService = parameterService;
	}
	@Override
	public String execute(SummaryRecord summaryRecord, List<Object> params) {
		if(this.parameterService == null){
			parameterService=new DwsParameterServiceImpl();
		}
		String [][] paramValues = new String[params.size()][];
		int i=0;
		try
		{
			for(Object param:params){
				paramValues[i++] = this.parameterService.getParaValue(summaryRecord,param);
			}
			return this.executeHandlerMethod(summaryRecord,paramValues);
		}catch(Exception ex){
			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "AbstractDwsSpecialHandler_execute", "SUMMARY-ERROR-1007", null, ex, "");
		}
		return null;
	}

	@Override
	public String getHandlerName() {
		return this.getClass().getSimpleName();
	}
	public abstract String executeHandlerMethod(SummaryRecord summaryRecord,String [] ... params);
}
