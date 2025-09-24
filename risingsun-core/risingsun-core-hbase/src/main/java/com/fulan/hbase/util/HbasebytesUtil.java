package com.fulan.hbase.util;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import org.apache.hadoop.hbase.util.Bytes;

/**
 * @Author Yunxuan.Fan
 * @Description //hbase字节操作
 * @Date 9:54 2020/8/18
 **/
public class HbasebytesUtil {
	 /**
     * 利用 {@link java.nio.ByteBuffer}实现byte[]转long
     * @param input
     * @param offset 
     * @param littleEndian 输入数组是否小端模式
     * @return
     */
    public static long bytesToLong(byte[] input, int offset, boolean littleEndian) { 
    	try
    	{
	        if(offset <0 || offset+8>input.length){
	        	return Long.valueOf(Bytes.toString(input));
	        }
	        ByteBuffer buffer = ByteBuffer.wrap(input,offset,8);
	        if(littleEndian){
	            // ByteBuffer.order(ByteOrder) 方法指定字节序,即大小端模式(BIG_ENDIAN/LITTLE_ENDIAN)
	            // ByteBuffer 默认为大端(BIG_ENDIAN)模式 
	            buffer.order(ByteOrder.LITTLE_ENDIAN);
	        }
	        return buffer.getLong();  
    	}
    	catch(Exception ex){
    		return 0;
    	}
    }

}
