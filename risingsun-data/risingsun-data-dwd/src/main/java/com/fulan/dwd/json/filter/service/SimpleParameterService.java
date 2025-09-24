package com.fulan.dwd.json.filter.service;


import com.fulan.ods.model.PersistSourceRecord;

public interface SimpleParameterService {
	
	public String [] getParamValue(PersistSourceRecord sourceRecord, String param);

}
