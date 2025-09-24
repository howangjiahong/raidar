package com.fulan.ods.source.config.model;


import com.fulan.core.base.model.BaseModel;

import java.util.HashMap;
import java.util.Map;

public class SourceTableSpecialConfig extends BaseModel {

	private static final long serialVersionUID = -431864053244297315L;
	private String tableName;
	private String sourceSystem;
	private SourceTableSpecialHandlerConfig [] specialConfigs = new SourceTableSpecialHandlerConfig[0];
	private Map<String,SourceTableSpecialHandlerConfig> handlerConfigMap = new HashMap<>();
	
	public SourceTableSpecialHandlerConfig getSpecialHandlerConfig(String handlerName){
		return this.handlerConfigMap.get(handlerName);
	}
	
	public String getTableName() {
		return tableName;
	}
	public void setTableName(String tableName) {
		this.tableName = tableName;
	}
	public String getSourceSystem() {
		return sourceSystem;
	}
	public void setSourceSystem(String sourceSystem) {
		this.sourceSystem = sourceSystem;
	}
	public SourceTableSpecialHandlerConfig[] getSpecialConfigs() {
		return specialConfigs;
	}
	public void setSpecialConfigs(SourceTableSpecialHandlerConfig[] specialConfigs) {
		this.specialConfigs = specialConfigs;
		if(this.specialConfigs != null && this.specialConfigs.length >0){
			for(SourceTableSpecialHandlerConfig config:specialConfigs){
				this.handlerConfigMap.put(config.getHandlerName(), config);
			}
		}
	}
	
}
