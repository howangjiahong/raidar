package com.fulan.dwd.parameter.service;


import com.fulan.dwd.model.PhysicalRecord;

public interface ParameterService {
	public String [] getParaValue(PhysicalRecord physicalRecord, Object param);
}
