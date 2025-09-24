package com.fulan.dws.observer.chain;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;

import java.io.Serializable;

/**
 * @INTERFACE AbstractChainHandler
 * @DESCRIPTION 抽象链路方法
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/16 16:49
 * @VSERSION 1.0
 **/
public abstract class AbstractChainHandler2 implements Serializable {
    public AbstractChainHandler2 next;
    /**
     * 指定下一个执行什么handler
     * 构建一个handler的链
     * @param next
     */
    public AbstractChainHandler2 linkWith(AbstractChainHandler2 next){
        this.next = next;
        return next;
    }

    /**
     * 执行下一个handler
     */
    public void executeNextHandler(SavePhysicalRecordVO record){
        if(next==null){
            return;
        }
        next.execute(record);
    }
    /**
     * 执行当前handler的处理逻辑,在此方法中判断当前的数据是否执行该方法，如果不执行调用executeNextHandler
     * 执行链的下一个handler
     *
     * @param physicalRecord 待处理的上下文内容
     */
    public  void execute(SavePhysicalRecordVO record){
        try
        {
            this.handler(record);
        }
        catch(Exception ex){
            PrintLogUtil.println(BusinessException.getErrorMessage(ex));
        }
        executeNextHandler(record);
    }
    protected abstract void handler(SavePhysicalRecordVO record);

}
