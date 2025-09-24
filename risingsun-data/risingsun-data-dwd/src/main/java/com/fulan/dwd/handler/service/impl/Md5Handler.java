package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.Md5Utils;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

public class Md5Handler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		String str = params[0][0];
		if(StringUtils.isNotEmpty(str)){
			return Md5Utils.md5(str);
		}
		return "";
	}
}
