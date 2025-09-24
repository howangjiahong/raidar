package com.fulan.dwd.handler.service.impl;

import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;
import java.math.BigDecimal;

/**
 * 减法
 * 实现2个字符串的乘法操作
 * wz
 */
public class MultiplicationHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		String str1 = params[0][0];
		if(StringUtils.isEmpty(str1)){
			return "0";
		}
		String str2 = params[1][0];
		if(StringUtils.isEmpty(str2)) {
			return str1;
		}
		BigDecimal multiply =  new BigDecimal(str1).multiply(new BigDecimal(str2));
		return String.valueOf(multiply);
	}
}
