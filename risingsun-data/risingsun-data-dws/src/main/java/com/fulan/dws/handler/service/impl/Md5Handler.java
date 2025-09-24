package com.fulan.dws.handler.service.impl;

import org.apache.commons.lang3.StringUtils;

import com.fulan.core.base.util.Md5Utils;
import com.fulan.dws.handler.service.AbstractDwsSpecialHandler;
import com.fulan.dws.model.SummaryRecord;

public class Md5Handler extends AbstractDwsSpecialHandler{
	@Override
	public String executeHandlerMethod(SummaryRecord summaryRecord, String[]... params) {
		String str = params[0][0];
		if(StringUtils.isNotEmpty(str)){
			return Md5Utils.md5(str);
		}
		return "";
	}
}
