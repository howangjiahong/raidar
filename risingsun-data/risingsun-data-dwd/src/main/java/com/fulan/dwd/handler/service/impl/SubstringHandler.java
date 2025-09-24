package com.fulan.dwd.handler.service.impl;

import com.alibaba.fastjson.JSONObject;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.handler.service.SpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.handler.service.SpecialHandlerFactory;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;

public class SubstringHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		String str = params[0][0];
		String begin = params[1][0];
		String end = params[2][0];
		
		if(StringUtils.isNotBlank(str) && StringUtils.isNotBlank(begin)
				&& StringUtils.isNotBlank(end))
			 return str.substring(Integer.parseInt(begin), Integer.parseInt(end));
		return "";
	}

	
	public static void main(String[] args) {
		SpecialHandler handler = SpecialHandlerFactory.getSpecialHandler("agmtId");
		List<Object> list = new ArrayList<Object>();
		list.add("常量");
		list.add("a,b,c,d");
		JSONObject json = new JSONObject();
		json.put("handleName", "agmtId");
		List<Object> childParams = new ArrayList<Object>();
		childParams.add("2");
		childParams.add("1,2,3,4");
		json.put("parameters", childParams);
		list.add(json);
		PrintLogUtil.println(json.toJSONString());
		String value = handler.execute(null, list);
	}
}
