package com.fulan.ods.source.config.model;


import com.fulan.core.base.model.BaseModel;

import java.util.HashSet;
import java.util.Set;

/**
 *sourceSpecial配置中的handler对应的模型
 * wz
 */
public class SourceTableSpecialHandlerConfig extends BaseModel {

	private static final long serialVersionUID = 2323582668819595623L;
	private String handlerName; //handler的名字
	private String [] cols; //handler的参数

	public String getHandlerName() {
		return handlerName;
	}

	public void setHandlerName(String handlerName) {
		this.handlerName = handlerName;
	}

	public String[] getCols() {
		return cols;
	}

	public void setCols(String[] cols) {
		this.cols = cols;
	}
}

