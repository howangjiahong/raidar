package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.Md5Utils;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

/**
 * 比较数字是否在某个区间
 * true --> 该数字在该区间
 * false --> 该数字不在该区间
 */
public class CompareNumberHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		String numberStr = params[0][0];
		String minimumNumberStr = params[1][0];
		String maximumNumberStr = params[2][0];
		if (StringUtils.isEmpty(numberStr)
				||StringUtils.isEmpty(minimumNumberStr)
				||StringUtils.isEmpty(maximumNumberStr)) {
			return "false";
		}
		double numberLong = Double.valueOf(numberStr);
		double minimumNumberLong = Double.valueOf(minimumNumberStr);
		double  maximumNumberLong= Double.valueOf(maximumNumberStr);
		if (numberLong>=minimumNumberLong&&numberLong<=maximumNumberLong) {
			return "true";
		}
		return "false";
	}
}
