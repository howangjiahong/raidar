package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.handler.service.SpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.handler.service.SpecialHandlerFactory;
import org.apache.commons.lang.StringUtils;
import java.util.ArrayList;
import java.util.List;

public class DecodeHandler extends AbstractSpecialHandler {

	
	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
//		// 原值
		String str = params[0][0];
		
		String defaultValue = params[params.length - 1][0];
		for (int i = 1; i < params.length; i += 2) {
			if (i == params.length - 1){
				break;
			}
			String value = StringUtils.defaultIfEmpty(params[i][0],"");
			if (str.equals(value)){
				return StringUtils.defaultIfEmpty(params[i + 1][0],"");
			}
		}
		return defaultValue;
	}

	public static void main(String[] args) {
		DecodeHandler handler = new DecodeHandler();
		String[][] params = {{""},{"no1"},{"2"},{"no2"}};
		String value = handler.executeHandlerMethod(null, params);
		PrintLogUtil.println(value);
	}
}
