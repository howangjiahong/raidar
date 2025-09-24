package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.CustDataRules;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.handler.service.SpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.handler.service.SpecialHandlerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * PTY_TEL 电话 有效标识 处理器
 * @author hubo
 * @version 1.0.0
 * @date 2018年1月16日 下午2:02:57
 *
 */
public class TelFlgHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		// 电话
		String tel = params[0][0];
		return CustDataRules.validTel(tel) ? "1" : "0";
	}

    public static void main(String[] args) {
        SpecialHandler handler = SpecialHandlerFactory.getSpecialHandler("telFlg");
        List<Object> list = new ArrayList<Object>();
        list.add("86-21-54071136");
        String value = handler.execute(null, list);
        PrintLogUtil.println(value);
    }

}
