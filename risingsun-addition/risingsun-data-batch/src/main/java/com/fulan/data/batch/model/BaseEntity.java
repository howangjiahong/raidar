package com.fulan.data.batch.model;

import org.apache.commons.lang3.builder.ToStringBuilder;
import org.apache.commons.lang3.builder.ToStringStyle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;

/**
 * @Author: JiangDexiang
 * @Date: 2020/9/19 20:47
 * @Description:
 * @Version: 1.0
 */
public class BaseEntity implements Serializable {

    /**
     *
     */
    private static final long serialVersionUID = 8059881642465034275L;
    protected Logger logger;

    public BaseEntity() {
        logger = LoggerFactory.getLogger(this.getClass());
        if (logger.isDebugEnabled()) {
            logger.debug("create instance of class:" + getClass().getName());
        }
    }

    @Override
    public String toString() {
        return ToStringBuilder.reflectionToString(this, ToStringStyle.MULTI_LINE_STYLE);
    }

    public void log(String message){
        logger.info(message);
    }


}
