package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.CustDataRules;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.handler.service.SpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.handler.service.SpecialHandlerFactory;
import org.apache.commons.lang.StringUtils;

import java.util.ArrayList;
import java.util.List;

/**
 * PTY_INDV 生日 处理器
 * @author hubo
 * @version 1.0.0
 * @date 2018年1月16日 下午2:01:11
 *
 */
public class BirthDayHandler extends AbstractSpecialHandler {
	
	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		// 生日
		String oldBirthDay = params[0][0];
		// 现在数据增加时间日期类型增加了 时分秒 如：2017-02-23 00:00:00
		oldBirthDay = StringUtils.isNotBlank(oldBirthDay) ? oldBirthDay.replaceAll("\\-", "").replaceAll("\\/", "") : "";
		oldBirthDay = oldBirthDay.length() < 8 ? oldBirthDay : oldBirthDay.substring(0, 8);
		// 证件类型
		String certtype = params[1][0];
		// 证件号码
		String certno = params[2][0];
		return CustDataRules.validBirthDay(oldBirthDay,certtype,certno);
	}

	public static void main(String[] args) {
		SpecialHandler handler = SpecialHandlerFactory.getSpecialHandler("checkBirthDay");
		List<Object> list = new ArrayList<Object>();
		list.add("");
		list.add("645");
		list.add("810000199601040035");
		String value = handler.execute(null, list);
		PrintLogUtil.println("birthday:"+value);
	}
}
