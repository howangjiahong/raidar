package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;

/**
 * 减法
 * 实现2个字符串的减法操作
 * wz
 */
public class SubtractionHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		String str1 = params[0][0];
		String str2 = params[1][0];
		if (StringUtils.isBlank(str1)) {
			return "0";
		}
		if (StringUtils.isBlank(str2)) {
			str2="0";
		}
		BigDecimal bigDecimal1 = new BigDecimal(str1);
		BigDecimal bigDecimal2 = new BigDecimal(str2);
		BigDecimal subtract = bigDecimal1.subtract(bigDecimal2);
		return String.valueOf(subtract);
	}

	public static void main(String[] args) {
		String str1 ="122.12";
		String str2 ="111.08";
		if (StringUtils.isBlank(str2)) {
			str2="0";
		}
		BigDecimal bigDecimal1 = new BigDecimal(str1);
		BigDecimal bigDecimal2 = new BigDecimal(str2);
		BigDecimal subtract = bigDecimal1.subtract(bigDecimal2);
		PrintLogUtil.printLog(String.valueOf(subtract));
	}
}
