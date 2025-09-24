package com.fulan.dws.handler.service;

import java.util.List;

import com.fulan.dws.model.SummaryRecord;

public interface DwsSpecialHandler {
	/**
	 * DWS层的特殊处理
	 * @param summaryRecord
	 * @param param
	 * @return
	 */
	public String execute(SummaryRecord summaryRecord, List<Object> param);
	/**
	 * 获取handler名字
	 * @return handler名字
	 */
	public String getHandlerName();
}
