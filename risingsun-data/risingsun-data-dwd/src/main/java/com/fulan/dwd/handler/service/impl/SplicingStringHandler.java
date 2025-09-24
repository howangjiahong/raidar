package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

/**
 * @Author JiangDexiang
 * @Version  1.0
 * @Date 2020/9/16 9:02
 * @Description 字符串拼接，当拼接字符串存在为空的值时，直接返回 ""
 */
public class SplicingStringHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		StringBuilder sb = new StringBuilder();
		for (String[] param : params) {
			if (StringUtils.isBlank(param[0])){
				return Constants.EMPTY_STR;
			}
			sb.append(param[0]);
		}
		return sb.toString();

	}
}
