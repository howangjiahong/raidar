package com.fulan.ads.addition.chain;

import java.util.List;
import java.util.Map;

import com.fulan.dwd.exception.service.impl.PhysicalExceptionServiceImpl;
import com.fulan.dws.service.impl.SummaryExceptionServiceImpl;
import com.fulan.ods.addition.chain.AbstractChainHandler;
import com.fulan.ods.exception.service.IExceptionService;
import com.fulan.ods.exception.service.IGrimReaperExceptionService;
import com.fulan.ods.exception.service.impl.GrimReaperExceptionServiceImpl;
import com.fulan.ods.exception.service.impl.MessageExceptionServiceImpl;
import com.fulan.ods.exception.service.impl.SourceExceptionServiceImpl;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;

/**
 * 主程序执行后 执行相关异常处理，
 * 对于有异常的保存异常
 * 没有异常的删除异常表的数据
 * @author Administrator
 *
 */
public class MainAfterExceptionHandler extends AbstractChainHandler{
	private static final long serialVersionUID = -2649519277280678695L;
	protected IExceptionService messageExceptionServiceImpl;
	protected IExceptionService sourceExceptionServiceImpl;
	protected IExceptionService physicalExceptionServiceImpl;
	protected IExceptionService summaryExceptionServiceImpl;
	protected IGrimReaperExceptionService grimReaperExceptionServiceImpl;
	public MainAfterExceptionHandler(){
		messageExceptionServiceImpl=new MessageExceptionServiceImpl();
		sourceExceptionServiceImpl=new SourceExceptionServiceImpl();
		physicalExceptionServiceImpl=new PhysicalExceptionServiceImpl();
		summaryExceptionServiceImpl=new SummaryExceptionServiceImpl();
		grimReaperExceptionServiceImpl=new GrimReaperExceptionServiceImpl();
	}
	@Override
	protected void handler(Map<String, Object> context,
			Map<String, Object> result) {
		List<OriginalMessage> messageList=(List<OriginalMessage>) context.get("messageList");
		/**
		 * 保存异常信息
		 */
		messageExceptionServiceImpl.saveExceptionInfo(messageList);
		sourceExceptionServiceImpl.saveExceptionInfo(messageList);
		physicalExceptionServiceImpl.saveExceptionInfo(messageList);
		summaryExceptionServiceImpl.saveExceptionInfo(messageList);
		/**
		 * 删除异常信息
		 */
		messageExceptionServiceImpl.deleteException(messageList);
		sourceExceptionServiceImpl.deleteException(messageList);
		physicalExceptionServiceImpl.deleteException(messageList);
		summaryExceptionServiceImpl.deleteException(messageList);
		grimReaperExceptionServiceImpl.deleteException(messageList);
	}

}
