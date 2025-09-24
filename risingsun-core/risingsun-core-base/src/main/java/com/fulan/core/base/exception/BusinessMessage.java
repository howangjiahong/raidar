package com.fulan.core.base.exception;

import java.io.Serializable;
import java.util.MissingResourceException;

import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.context.support.ReloadableResourceBundleMessageSource;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.StringHelper;



public class BusinessMessage implements Serializable {
    private static final long serialVersionUID = 1L;

	/**
     * 错误代码,默认为未知错误
     */
    private String messageCode = "UNKNOW_ERROR";

    /**
     * 错误信息中的参数
     */
    protected transient Object[] messageArgs = null;

    /**
     * 错误信息的i18n ResourceBundle.
     * 默认Properties文件名定义于
     */
    static private ReloadableResourceBundleMessageSource messageResource;
    static{
    		messageResource = new ReloadableResourceBundleMessageSource();
    		messageResource.setBasenames(Constants.I18N_EXCEPTION_ADDR);
    }

    public BusinessMessage(String messageCode, Object[] messageArgs) {
	    if(StringHelper.isNotEmpty(messageCode)){
	    	this.messageCode = messageCode;
	    }
        this.messageArgs = messageArgs;
    }


    
    /*
     * 获得出错信息.
     * 读取i18N properties文件中Error Code对应的message,并组合参数获得i18n的出错信息
     * @see java.lang.Throwable#getMessage()
     */
    public String getMessage() {
        String message;
        try {
            message = messageResource.getMessage(messageCode, messageArgs, LocaleContextHolder.getLocale());
        }
        catch (MissingResourceException mse) {
        		//logger.error(mse.getMessage(), mse);;
            message = "ErrorCode is: " + messageCode + ", but can't get the message of the Error Code";
        }catch(Throwable t){
        		// logger.error(t.getMessage(), t);;
        		message = "ErrorCode is: " + messageCode + ", but can't get the message of the Error Code";
        }

        return message+", Error Code is: " + messageCode;

    }
    
    public String getMessageCode() {
        return messageCode;
    }
    public String getErrorArgsInfo(){
    	if(this.messageArgs!=null){
    		StringBuffer sb=new StringBuffer("");
    		for(Object o:messageArgs){
    			sb.append(o.toString());
    			sb.append("-");
    		}
    		return sb.toString();
    	}
    	return "";
    }
}
