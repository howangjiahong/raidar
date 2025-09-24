package com.fulan.ods.handler.service;



import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.config.model.SourceTableSpecialHandlerConfig;

import java.util.Map;

public interface ISourceSpecialHandler {
	void execute(SourceTableSpecialHandlerConfig config, Map<String, String> columnMap);
	
	String getHandlerName();
}
