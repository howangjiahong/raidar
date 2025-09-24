package com.fulan.dwd.handler.service.impl;

import com.alibaba.fastjson.JSONObject;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.handler.service.SpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.handler.service.SpecialHandlerFactory;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;

public class AgmtIdHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		String policyNo = params[0][0];
		String classcodeOrBranchCode = params[1][0];

		if (StringUtils.isNotBlank(policyNo) && StringUtils.isNotBlank(classcodeOrBranchCode))
			return Md5Utils.md5(policyNo.trim() + classcodeOrBranchCode.trim());
		return "";
	}

	public static void main(String[] args) {
		SpecialHandler handler = SpecialHandlerFactory.getSpecialHandler("agmtId");
		PrintLogUtil.println(handler.getClass().getSimpleName());
		List<Object> list = new ArrayList<>();
		list.add("常量");
		list.add("a,b,c,d");
		JSONObject json = new JSONObject();
		json.put("handleName", "agmtId");
		List<Object> childParams = new ArrayList<>();
		childParams.add("2");
		childParams.add("1,2,3,4");
		json.put("parameters", childParams);
		list.add(json);
		PrintLogUtil.println(json.toJSONString());
		String value = handler.execute(null, list);
		PrintLogUtil.printLog(value);
	}
}
