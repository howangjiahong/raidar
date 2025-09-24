package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

public class MaxStringHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		String string1 = params[0][0];
		String string2 = params[1][0];
		if (StringUtils.isEmpty(string1)) {
			string1= Constants.EMPTY_STR;
		}
		if (StringUtils.isEmpty(string2)) {
			string2= Constants.EMPTY_STR;
		}
		if (string1.compareTo(string2)>=0) {
			return string1;
		}else {
			return string2;
		}
	}
}
