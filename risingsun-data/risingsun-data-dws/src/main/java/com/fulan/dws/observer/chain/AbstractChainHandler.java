package com.fulan.dws.observer.chain;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dws.model.SummaryRecord;
import java.io.Serializable;

/**
 * @INTERFACE AbstractChainHandler
 * @DESCRIPTION 抽象链路方法
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/16 16:49
 * @VSERSION 1.0
 **/
public abstract class AbstractChainHandler implements Serializable {
    public AbstractChainHandler next;
    /**
     * 指定下一个执行什么handler
     * 构建一个handler的链
     * @param next
     */
    public AbstractChainHandler linkWith(AbstractChainHandler next){
        this.next = next;
        return next;
    }

    /**
     * 执行下一个handler
     */
    public void executeNextHandler(SummaryRecord summaryRecord){
        if(next==null){
            return;
        }
        next.execute(summaryRecord);
    }
    /**
     * 执行当前handler的处理逻辑,在此方法中判断当前的数据是否执行该方法，如果不执行调用executeNextHandler
     * 执行链的下一个handler
     *
     * @param summaryRecord 待处理的上下文内容
     */
    public  void execute(SummaryRecord summaryRecord){
        try
        {
            this.handler(summaryRecord);
        }
        catch(Exception ex){
            PrintLogUtil.println(BusinessException.getErrorMessage(ex));
        }
        executeNextHandler(summaryRecord);
    }
    protected abstract void handler(SummaryRecord summaryRecord);

}
