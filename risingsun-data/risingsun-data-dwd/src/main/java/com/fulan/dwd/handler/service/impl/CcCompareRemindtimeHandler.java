package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.Md5Utils;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;

public class CcCompareRemindtimeHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		String str = params[0][0];
		if(StringUtils.isNotEmpty(str)){
			int result = new BigDecimal(str).compareTo(new BigDecimal("3"));
			if (result>=0){
				return "1";
			}
		}
		return "0";
	}
}
